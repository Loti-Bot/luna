"""The fleet's secrets and certificate authority, kept in the workspace."""

from __future__ import annotations

import secrets

from .fleet import Fleet, Workspace
from .providers import Runner


def workspace_secret(workspace: Workspace, name: str) -> str:
    """A random secret made on the first ``up`` and kept in the workspace."""
    path = workspace.root / name
    if path.exists():
        return path.read_text().strip()
    secret = secrets.token_urlsafe(32)
    _ = workspace.private(name, secret.encode())
    return secret


def certificate_authority(workspace: Workspace, fleet: Fleet, runner: Runner) -> tuple[bytes, bytes]:
    pem = workspace.root / "ca.pem"
    key = workspace.root / "ca.key"
    if not pem.exists():
        curve = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes"]
        # Python verifies strictly: a CA must say it is one and that it may sign certificates.
        extensions = [
            "-addext",
            "basicConstraints=critical,CA:TRUE",
            "-addext",
            "keyUsage=critical,keyCertSign,cRLSign",
        ]
        subject = ["-subj", f"/CN={fleet.tag}-ca"]
        files = ["-keyout", str(key), "-out", str(pem), "-days", "825"]
        _ = runner.run(["openssl", "req", "-x509", *curve, *files, *subject, *extensions])

    if runner.dry_run and not pem.exists():
        return b"(CA certificate)", b"(CA key)"
    return pem.read_bytes(), key.read_bytes()
