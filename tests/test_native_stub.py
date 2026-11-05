"""Checks python/luna/_native.pyi against the compiled module.

The stub is written by hand, so basedpyright trusts whatever it says. These tests read the stub
with ``ast`` and compare it with ``luna._native`` at runtime, so a binding added, removed or
renamed in crates/luna-native fails here instead of type-checking against a fiction.
"""

from __future__ import annotations

import ast
import importlib
import inspect
import types
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal, cast

import pytest

STUB = Path(__file__).parent.parent / "python" / "luna" / "_native.pyi"

type Kind = Literal["method", "staticmethod", "property", "attribute"]


@dataclass(frozen=True, slots=True)
class Param:
    name: str
    keyword_only: bool
    has_default: bool


@dataclass(slots=True)
class StubClass:
    members: dict[str, Kind] = field(default_factory=dict[str, "Kind"])
    signatures: dict[str, list[Param]] = field(default_factory=dict[str, list[Param]])


@dataclass(slots=True)
class Stub:
    classes: dict[str, StubClass] = field(default_factory=dict[str, StubClass])
    functions: dict[str, list[Param]] = field(default_factory=dict[str, list[Param]])
    attributes: set[str] = field(default_factory=set[str])


def _is_dunder(name: str) -> bool:
    return name.startswith("__") and name.endswith("__")


def _decorators(node: ast.FunctionDef) -> set[str]:
    return {d.id for d in node.decorator_list if isinstance(d, ast.Name)}


def _stub_params(node: ast.FunctionDef, *, bound: bool) -> list[Param]:
    args = node.args
    positional = [*args.posonlyargs, *args.args]
    if bound:
        positional = positional[1:]
    # Defaults align with the tail of the positional list, including the dropped self.
    first_default = len([*args.posonlyargs, *args.args]) - len(args.defaults) - (1 if bound else 0)
    params = [Param(a.arg, keyword_only=False, has_default=i >= first_default) for i, a in enumerate(positional)]
    params += [
        Param(a.arg, keyword_only=True, has_default=d is not None)
        for a, d in zip(args.kwonlyargs, args.kw_defaults, strict=True)
    ]
    return params


def _read_class(node: ast.ClassDef) -> StubClass:
    cls = StubClass()
    for item in node.body:
        if isinstance(item, ast.AnnAssign) and isinstance(item.target, ast.Name):
            cls.members[item.target.id] = "attribute"
        if not isinstance(item, ast.FunctionDef):
            continue
        decorators = _decorators(item)
        if "property" in decorators:
            cls.members[item.name] = "property"
            continue
        static = "staticmethod" in decorators
        params = _stub_params(item, bound=not static)
        if item.name == "__init__":
            cls.signatures["__init__"] = params
        elif not _is_dunder(item.name):
            cls.members[item.name] = "staticmethod" if static else "method"
            cls.signatures[item.name] = params
    return cls


def _read_stub() -> Stub:
    stub = Stub()
    for node in ast.parse(STUB.read_text(encoding="utf-8")).body:
        if isinstance(node, ast.ClassDef):
            stub.classes[node.name] = _read_class(node)
        elif isinstance(node, ast.FunctionDef):
            stub.functions[node.name] = _stub_params(node, bound=False)
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            stub.attributes.add(node.target.id)
    return stub


NATIVE = importlib.import_module("luna._native")
STUB_MODEL = _read_stub()


def _runtime_names() -> set[str]:
    return {name for name in vars(NATIVE) if not _is_dunder(name)}


def _runtime_kind(cls: type, name: str) -> Kind:
    raw = cast("object", inspect.getattr_static(cls, name))
    if isinstance(raw, (types.GetSetDescriptorType, types.MemberDescriptorType, property)):
        return "property"
    if isinstance(raw, staticmethod):
        return "staticmethod"
    if isinstance(raw, (types.MethodDescriptorType, types.FunctionType)):
        return "method"
    # PyO3 stores #[staticmethod] as a builtin bound to the class rather than a staticmethod wrapper.
    if isinstance(raw, types.BuiltinFunctionType):
        return "staticmethod"
    return "attribute"


def _runtime_params(obj: object) -> list[Param] | None:
    """Parameters from PyO3's ``__text_signature__``, or None when it exposes none."""
    text: object = getattr(obj, "__text_signature__", None)
    if not isinstance(text, str):
        return None
    try:
        signature = inspect.signature(obj)  # pyright: ignore[reportArgumentType]
    except (TypeError, ValueError):
        return None
    params: list[Param] = []
    for param in signature.parameters.values():
        if param.kind in {param.VAR_POSITIONAL, param.VAR_KEYWORD}:
            continue
        # "$self" in the text signature becomes a positional-only "self" on unbound descriptors.
        if param.name == "self" and param.kind is param.POSITIONAL_ONLY:
            continue
        params.append(
            Param(
                param.name,
                keyword_only=param.kind is param.KEYWORD_ONLY,
                has_default=cast("object", param.default) is not param.empty,
            )
        )
    return params


def _describe(params: list[Param]) -> str:
    parts = [f"{'*' if p.keyword_only else ''}{p.name}{'=' if p.has_default else ''}" for p in params]
    return f"({', '.join(parts)})"


def test_stub_and_runtime_export_the_same_names() -> None:
    stub_names = {n for n in (*STUB_MODEL.classes, *STUB_MODEL.functions, *STUB_MODEL.attributes) if not _is_dunder(n)}
    runtime = _runtime_names()

    assert sorted(runtime - stub_names) == [], "exported by luna._native but missing from _native.pyi"
    assert sorted(stub_names - runtime) == [], "declared in _native.pyi but not exported by luna._native"


def test_version_is_declared() -> None:
    assert "__version__" in STUB_MODEL.attributes
    version: object = getattr(NATIVE, "__version__", None)
    assert isinstance(version, str)


def test_stub_classes_are_classes_and_functions_are_callables() -> None:
    wrong: list[str] = []
    for name in STUB_MODEL.classes:
        value: object = getattr(NATIVE, name, None)
        if value is not None and not isinstance(value, type):
            wrong.append(f"{name} is a class in the stub but {type(value).__name__} at runtime")
    for name in STUB_MODEL.functions:
        value = getattr(NATIVE, name, None)
        if value is not None and not isinstance(value, types.BuiltinFunctionType):
            wrong.append(f"{name} is a function in the stub but {type(value).__name__} at runtime")
    assert wrong == []


@pytest.mark.parametrize("name", sorted(STUB_MODEL.classes))
def test_class_members_match(name: str) -> None:
    cls: object = getattr(NATIVE, name, None)
    if not isinstance(cls, type):
        pytest.skip(f"{name} is reported by test_stub_and_runtime_export_the_same_names")
    stub = STUB_MODEL.classes[name]
    # Only what the class itself defines: exceptions inherit everything from Exception.
    runtime = {member for member in vars(cls) if not _is_dunder(member)}

    assert sorted(runtime - set(stub.members)) == [], f"{name}: members missing from the stub"
    assert sorted(set(stub.members) - runtime) == [], f"{name}: stub members not defined at runtime"

    kinds = {member: (kind, _runtime_kind(cls, member)) for member, kind in stub.members.items()}
    mismatched = {member: pair for member, pair in kinds.items() if pair[0] != pair[1]}
    assert mismatched == {}, f"{name}: (stub kind, runtime kind) differ"


def _signature_targets() -> list[tuple[str, list[Param], object]]:
    targets: list[tuple[str, list[Param], object]] = [
        (name, params, getattr(NATIVE, name, None)) for name, params in STUB_MODEL.functions.items()
    ]
    for class_name, stub_cls in STUB_MODEL.classes.items():
        cls: object = getattr(NATIVE, class_name, None)
        if not isinstance(cls, type):
            continue
        for member, params in stub_cls.signatures.items():
            # A pyclass carries its #[new] signature on the class itself.
            target: object = cls if member == "__init__" else getattr(cls, member, None)
            targets.append((f"{class_name}.{member}", params, target))
    return targets


def test_signatures_match_text_signatures() -> None:
    drift: list[str] = []
    checked = 0
    for label, stub, target in _signature_targets():
        runtime = _runtime_params(target)
        if runtime is None:
            continue
        checked += 1
        if stub != runtime:
            drift.append(f"{label}: stub {_describe(stub)} != runtime {_describe(runtime)}")

    assert drift == []
    # Guards against a PyO3 upgrade silently dropping text signatures, which would make this test vacuous.
    assert checked > 50
