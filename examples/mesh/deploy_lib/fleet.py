"""The fleet file and the ``.luna-fleet/<fleet>/`` workspace that records what ``up`` created."""

from __future__ import annotations

import re
import threading
import tomllib
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

import msgspec

type ProviderName = Literal["aws", "digitalocean", "gcp"]
type Role = Literal["coordinator", "node"]

FLEET_NAME = re.compile(r"^[a-z][a-z0-9-]{0,30}$")
SHARED_DATABASES = ("postgres://", "postgresql://", "scylla://", "cassandra://")


class DeployError(RuntimeError):
    pass


class Machine(msgspec.Struct, forbid_unknown_fields=True, frozen=True):
    provider: ProviderName
    region: str
    """AWS region, DigitalOcean region slug, or Google Cloud zone."""
    size: str
    """Instance type, droplet size slug, or machine type."""
    count: int = 1
    capacity: int = 1
    """Clusters each of these servers runs."""
    project: str | None = None
    """Google Cloud project; required for ``gcp``."""
    ssh_key: str | None = None
    """AWS key pair name or DigitalOcean key fingerprint, to allow SSH with ``ssh_cidr``."""


class Fleet(msgspec.Struct, forbid_unknown_fields=True, frozen=True):
    name: str
    clusters: int
    coordinator: Machine
    nodes: list[Machine]
    luna: str = "git+https://github.com/Loti-Bot/luna.git"
    """What ``uv pip install`` installs. A git source is built on each server (installs Rust,
    takes several minutes); a prebuilt wheel URL boots in seconds."""
    control_port: int = 7400
    mesh_ports: str = "7500-7599"
    ssh_cidr: str | None = None
    """Open port 22 to this range, e.g. your own address as ``203.0.113.7/32``."""
    database: str = "coordinator"
    """``coordinator`` runs Postgres on the coordinator, with TLS from the fleet CA. Otherwise a
    ``postgres://`` or ``scylla://`` URL every node can reach, e.g. a managed database."""

    @property
    def tag(self) -> str:
        return f"luna-{self.name}"

    def validate(self) -> None:
        if not FLEET_NAME.match(self.name):
            msg = "name must be lowercase letters, digits and dashes, starting with a letter"
            raise DeployError(msg)
        capacity = sum(machine.count * machine.capacity for machine in self.nodes)
        if capacity < self.clusters:
            msg = f"nodes hold {capacity} clusters but the fleet asks for {self.clusters}"
            raise DeployError(msg)
        for machine in (self.coordinator, *self.nodes):
            if machine.provider == "gcp" and machine.project is None:
                msg = f"gcp machine in {machine.region} needs a project"
                raise DeployError(msg)
        low, _, high = self.mesh_ports.partition("-")
        if not (low.isdigit() and (not high or high.isdigit())):
            msg = "mesh_ports must be a port or LOW-HIGH"
            raise DeployError(msg)
        if self.database != "coordinator" and not self.database.startswith(SHARED_DATABASES):
            msg = (
                "database must be `coordinator` or a postgres:// or scylla:// URL. sqlite, json and memory "
                "live on one server, so clusters on other servers would each see a different database"
            )
            raise DeployError(msg)


class Server(msgspec.Struct):
    name: str
    role: Role
    provider: ProviderName
    region: str
    id: str
    ip: str
    project: str | None = None


class State(msgspec.Struct):
    servers: list[Server] = msgspec.field(default_factory=list[Server])
    firewalls: dict[str, str] = msgspec.field(default_factory=dict[str, str])
    """``provider:scope`` to the firewall's id or name."""


@dataclass
class Workspace:
    """``.luna-fleet/<fleet>/`` next to the fleet file: state, secret and CA. Keep it private."""

    root: Path
    state: State
    lock: threading.Lock

    @classmethod
    def open(cls, config: Path, fleet: Fleet) -> Workspace:
        root = config.resolve().parent / ".luna-fleet" / fleet.name
        root.mkdir(parents=True, exist_ok=True, mode=0o700)
        path = root / "state.json"
        state = msgspec.json.decode(path.read_bytes(), type=State) if path.exists() else State()
        return cls(root, state, threading.Lock())

    def save(self) -> None:
        with self.lock:
            path = self.root / "state.json"
            _ = path.write_bytes(msgspec.json.format(msgspec.json.encode(self.state)))

    def add(self, server: Server) -> None:
        with self.lock:
            self.state.servers.append(server)
        self.save()

    def private(self, name: str, data: bytes) -> Path:
        path = self.root / name
        path.touch(mode=0o600, exist_ok=True)
        _ = path.write_bytes(data)
        return path


def load(config: Path) -> Fleet:
    fleet = msgspec.convert(tomllib.loads(config.read_text()), type=Fleet)
    fleet.validate()
    return fleet
