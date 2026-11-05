import importlib.metadata
import re
from pathlib import Path

import msgspec

import luna
from luna import _native

ROOT = Path(__file__).resolve().parent.parent

_PRERELEASE = {"alpha": "a", "beta": "b", "rc": "rc"}


class _WorkspacePackage(msgspec.Struct):
    version: str


class _Workspace(msgspec.Struct):
    package: _WorkspacePackage


class _CargoWorkspace(msgspec.Struct):
    workspace: _Workspace


class _CratePackage(msgspec.Struct):
    # "version.workspace = true" decodes to {"workspace": True}.
    version: dict[str, bool]


class _CargoCrate(msgspec.Struct):
    package: _CratePackage


class _Project(msgspec.Struct):
    dynamic: list[str] = msgspec.field(default_factory=list)
    version: str | None = None


class _PyProject(msgspec.Struct):
    project: _Project


def _cargo_version() -> str:
    return msgspec.toml.decode((ROOT / "Cargo.toml").read_bytes(), type=_CargoWorkspace).workspace.package.version


def _pep440(semver: str) -> str:
    # maturin converts the Cargo prerelease forms ("1.0.0-rc.1") to PEP 440 ("1.0.0rc1").
    match = re.fullmatch(r"(\d+\.\d+\.\d+)(?:-(alpha|beta|rc)\.?(\d+))?", semver)
    assert match is not None, f"unsupported Cargo version {semver!r}"
    release, label, number = match.groups()
    return release if label is None else f"{release}{_PRERELEASE[label]}{number}"


def test_pyproject_reads_version_from_cargo() -> None:
    project = msgspec.toml.decode((ROOT / "pyproject.toml").read_bytes(), type=_PyProject).project
    assert project.version is None
    assert project.dynamic == ["version"]


def test_native_crate_inherits_workspace_version() -> None:
    manifest = (ROOT / "crates" / "luna-native" / "Cargo.toml").read_bytes()
    assert msgspec.toml.decode(manifest, type=_CargoCrate).package.version == {"workspace": True}


def test_python_and_native_versions_agree_with_cargo() -> None:
    cargo = _cargo_version()
    assert _native.__version__ == cargo
    assert luna.native_version == cargo
    assert luna.__version__ == _pep440(cargo)
    assert importlib.metadata.version("luna") == luna.__version__


def test_pep440_conversion() -> None:
    assert _pep440("0.1.0") == "0.1.0"
    assert _pep440("1.2.3-rc.1") == "1.2.3rc1"
    assert _pep440("1.2.3-alpha.2") == "1.2.3a2"
    assert _pep440("1.2.3-beta.10") == "1.2.3b10"
