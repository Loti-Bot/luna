"""Runs ``jsk py`` code as the body of an async function.

The code may ``await``, ``return``, and ``yield`` intermediate results; a trailing expression
is the result. Names assigned at the top level are declared ``global``, so they land in the
scope dict and survive into the next run when retention is on.
"""

from __future__ import annotations

import ast
import builtins
import inspect
import linecache
import re
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import cast, override

__all__ = ("FILENAME", "Scope", "compile_repl", "run", "strip_codeblock")

FILENAME = "<jsk>"
_FUNCTION = "__luna_jsk__"
_CODEBLOCK = re.compile(r"^```(?:[\w+-]*\n)?(.*?)```$", re.DOTALL)

type Scope = dict[str, object]


def strip_codeblock(text: str) -> str:
    text = text.strip()
    match = _CODEBLOCK.fullmatch(text)
    if match is not None:
        return match.group(1).strip("\n")
    return text.strip("`")


class _TopLevel(ast.NodeVisitor):
    """Collects names bound and yields used in the code's own scope, not in nested functions or classes."""

    def __init__(self) -> None:
        self.names: set[str] = set()
        self.yields: bool = False

    def _skip_body(self, node: ast.FunctionDef | ast.AsyncFunctionDef | ast.ClassDef) -> None:
        self.names.add(node.name)
        for decorator in node.decorator_list:
            self.visit(decorator)

    @override
    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        self._skip_body(node)

    @override
    def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
        self._skip_body(node)

    @override
    def visit_ClassDef(self, node: ast.ClassDef) -> None:
        self._skip_body(node)

    @override
    def visit_Lambda(self, node: ast.Lambda) -> None:
        del node

    @override
    def visit_Name(self, node: ast.Name) -> None:
        if isinstance(node.ctx, ast.Store | ast.Del):
            self.names.add(node.id)

    @override
    def visit_alias(self, node: ast.alias) -> None:
        if node.name != "*":
            self.names.add(node.asname or node.name.split(".")[0])

    @override
    def visit_ExceptHandler(self, node: ast.ExceptHandler) -> None:
        if node.name is not None:
            self.names.add(node.name)
        self.generic_visit(node)

    @override
    def visit_Yield(self, node: ast.Yield) -> None:
        self.yields = True
        self.generic_visit(node)

    @override
    def visit_YieldFrom(self, node: ast.YieldFrom) -> None:
        self.yields = True
        self.generic_visit(node)


def compile_repl(code: str) -> ast.Module:
    """Wraps ``code`` in ``async def __luna_jsk__()``. Raises :class:`SyntaxError` like :func:`compile`."""
    body = ast.parse(code, FILENAME, "exec").body
    scan = _TopLevel()
    for stmt in body:
        scan.visit(stmt)
    if body and isinstance(last := body[-1], ast.Expr) and not isinstance(last.value, ast.Yield | ast.YieldFrom):
        replacement = ast.Expr(ast.Yield(last.value)) if scan.yields else ast.Return(last.value)
        body[-1] = ast.copy_location(replacement, last)
    prologue: list[ast.stmt] = [ast.Global(names=sorted(scan.names))] if scan.names else []
    function = ast.AsyncFunctionDef(
        name=_FUNCTION,
        args=ast.arguments(posonlyargs=[], args=[], kwonlyargs=[], kw_defaults=[], defaults=[]),
        body=[*prologue, *body] or [ast.Pass()],
        decorator_list=[],
        type_params=[],
    )
    module = ast.Module(body=[function], type_ignores=[])
    return ast.fix_missing_locations(module)


async def run(code: str, scope: Scope) -> AsyncIterator[object]:
    """Yields each result of ``code``: every ``yield``, or the one returned value."""
    compiled = compile(compile_repl(code), FILENAME, "exec")
    # Tracebacks read source lines through linecache; without this they show only line numbers.
    linecache.cache[FILENAME] = (len(code), None, code.splitlines(keepends=True), FILENAME)
    _ = scope.setdefault("__builtins__", builtins)
    _ = scope.setdefault("__name__", "__jsk__")
    exec(compiled, scope)  # noqa: S102 - jsk py exists to run owner-supplied code
    function = scope.pop(_FUNCTION)
    if inspect.isasyncgenfunction(function):
        async for value in cast("Callable[[], AsyncIterator[object]]", function)():
            yield value
    else:
        yield await cast("Callable[[], Awaitable[object]]", function)()
