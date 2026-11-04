"""Creates a Luna fleet across AWS, DigitalOcean and Google Cloud, and tears it down again.

    export DISCORD_TOKEN=...
    python examples/mesh/deploy.py up examples/mesh/fleet.toml --dry-run   # print every command first
    python examples/mesh/deploy.py up examples/mesh/fleet.toml
    python examples/mesh/deploy.py status examples/mesh/fleet.toml
    python examples/mesh/deploy.py down examples/mesh/fleet.toml

One small coordinator runs ``luna-supervisor``; every other server runs ``luna-node`` with
``examples/mesh/bot.py``. Clusters land on nodes by capacity and talk to each other directly over
the mesh, across clouds, with TLS and the shared cluster secret.

It drives the providers' own CLIs (``aws``, ``doctl``, ``gcloud``), already logged in, so no SDK
is needed and every command is printed before it runs. Only the CLIs of providers named in the
fleet file are needed, plus ``openssl`` for the fleet's certificate authority.

What it creates, per provider: a firewall (security group on AWS) opening the control port and
the mesh port range to the internet, and the servers. Both ports only talk to peers holding the
cluster secret, over TLS. Unless the fleet file names another ``database``, the coordinator also
runs Postgres for every cluster to share: port 5432 opens where the coordinator is, and accepts
only TLS logins with the password generated into the workspace. Everything is tagged ``luna-<fleet>`` and recorded in
``.luna-fleet/<fleet>/state.json`` so ``down`` removes exactly what ``up`` made, even after a
partial failure.

Secrets: the Discord token, cluster secret and CA key travel in each server's user data, which
anyone with read access to the cloud account (and processes on the server) can read. Each server
signs its own certificate at boot and shreds its copy of the CA key, but for production keep the
token and secret in a secrets manager and issue certificates out of band.
"""

from __future__ import annotations

import argparse
import base64
import gzip
import os
import re
import secrets
import shlex
import shutil
import socket
import subprocess
import sys
import threading
import tomllib
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Literal, Protocol

import msgspec

type ProviderName = Literal["aws", "digitalocean", "gcp"]
type Role = Literal["coordinator", "node"]

HERE = Path(__file__).resolve().parent
BOT = HERE / "bot.py"
AWS_UBUNTU = "resolve:ssm:/aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id"
AWS_USER_DATA_LIMIT = 16 * 1024
FLEET_NAME = re.compile(r"^[a-z][a-z0-9-]{0,30}$")
POSTGRES_PORT = 5432
SHARED_DATABASES = ("postgres://", "postgresql://", "scylla://", "cassandra://")


class DeployError(RuntimeError):
    pass


# Fleet file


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
        capacity = sum(m.count * m.capacity for m in self.nodes)
        if capacity < self.clusters:
            msg = f"nodes hold {capacity} clusters but the fleet asks for {self.clusters}"
            raise DeployError(msg)
        for m in (self.coordinator, *self.nodes):
            if m.provider == "gcp" and m.project is None:
                msg = f"gcp machine in {m.region} needs a project"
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


# State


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


# Running CLIs


class Runner:
    dry_run: bool
    _lock: threading.Lock

    def __init__(self, *, dry_run: bool) -> None:
        self.dry_run = dry_run
        self._lock = threading.Lock()

    def require(self, tools: Sequence[str]) -> None:
        missing = [t for t in tools if shutil.which(t) is None]
        if missing and not self.dry_run:
            msg = f"install and log in to: {', '.join(missing)}"
            raise DeployError(msg)

    def run(self, args: Sequence[str], *, check: bool = True) -> str:
        with self._lock:
            print("$", shlex.join(args))
        if self.dry_run:
            return ""
        exe = shutil.which(args[0]) or args[0]
        result = subprocess.run([exe, *args[1:]], capture_output=True, text=True, check=False)  # noqa: S603
        if check and result.returncode != 0:
            msg = (
                f"{args[0]} {args[1] if len(args) > 1 else ''} failed: {result.stderr.strip() or result.stdout.strip()}"
            )
            raise DeployError(msg)
        return result.stdout


# Providers


class Provider(Protocol):
    def firewall(self, fleet: Fleet, machine: Machine, extra: Sequence[int]) -> tuple[str, str]:
        """Creates the firewall for ``machine``'s scope, also opening ``extra`` ports. Returns ``(state key, id)``."""
        ...

    def firewall_key(self, machine: Machine) -> str: ...

    def create(self, fleet: Fleet, machine: Machine, name: str, user_data: Path, firewall: str) -> tuple[str, str]:
        """Creates a server and waits for its public IP. Returns ``(id, ip)``."""
        ...

    def destroy(self, server: Server) -> None: ...

    def delete_firewall(self, fleet: Fleet, key: str, value: str) -> None: ...


def _ports(fleet: Fleet) -> tuple[int, int]:
    low, _, high = fleet.mesh_ports.partition("-")
    return int(low), int(high or low)


def _dry_ip(name: str) -> str:
    return f"203.0.113.{sum(name.encode()) % 250 + 1}"


class _AwsGroup(msgspec.Struct, rename="pascal"):
    group_id: str


class _AwsInstance(msgspec.Struct, rename="pascal"):
    instance_id: str


class _AwsRun(msgspec.Struct, rename="pascal"):
    instances: list[_AwsInstance]


class Aws:
    runner: Runner

    def __init__(self, runner: Runner) -> None:
        self.runner = runner

    def firewall_key(self, machine: Machine) -> str:
        return f"aws:{machine.region}"

    def firewall(self, fleet: Fleet, machine: Machine, extra: Sequence[int]) -> tuple[str, str]:
        r = machine.region
        out = self.runner.run(
            [
                "aws",
                "ec2",
                "create-security-group",
                "--region",
                r,
                "--group-name",
                fleet.tag,
                "--description",
                f"Luna fleet {fleet.name}",
                "--output",
                "json",
            ]
        )
        group = "sg-dry-run" if self.runner.dry_run else msgspec.json.decode(out, type=_AwsGroup).group_id
        low, high = _ports(fleet)
        everyone = "IpRanges=[{CidrIp=0.0.0.0/0}]"
        rules = [
            f"IpProtocol=tcp,FromPort={fleet.control_port},ToPort={fleet.control_port},{everyone}",
            f"IpProtocol=tcp,FromPort={low},ToPort={high},{everyone}",
            *(f"IpProtocol=tcp,FromPort={p},ToPort={p},{everyone}" for p in extra),
        ]
        if fleet.ssh_cidr:
            rules.append(f"IpProtocol=tcp,FromPort=22,ToPort=22,IpRanges=[{{CidrIp={fleet.ssh_cidr}}}]")
        _ = self.runner.run(
            [
                "aws",
                "ec2",
                "authorize-security-group-ingress",
                "--region",
                r,
                "--group-id",
                group,
                "--ip-permissions",
                *rules,
                "--output",
                "json",
            ]
        )
        return self.firewall_key(machine), group

    def create(self, fleet: Fleet, machine: Machine, name: str, user_data: Path, firewall: str) -> tuple[str, str]:
        r = machine.region
        tags = f"ResourceType=instance,Tags=[{{Key=Name,Value={name}}},{{Key=luna-fleet,Value={fleet.name}}}]"
        args = ["aws", "ec2", "run-instances", "--region", r, "--image-id", AWS_UBUNTU, "--instance-type", machine.size]
        args += ["--count", "1", "--security-group-ids", firewall, "--user-data", f"file://{user_data}"]
        args += ["--tag-specifications", tags, "--output", "json"]
        if machine.ssh_key:
            args += ["--key-name", machine.ssh_key]
        out = self.runner.run(args)
        if self.runner.dry_run:
            return "i-dry-run", _dry_ip(name)
        instance = msgspec.json.decode(out, type=_AwsRun).instances[0].instance_id
        _ = self.runner.run(["aws", "ec2", "wait", "instance-running", "--region", r, "--instance-ids", instance])
        query = "Reservations[0].Instances[0].PublicIpAddress"
        ip = self.runner.run(
            [
                "aws",
                "ec2",
                "describe-instances",
                "--region",
                r,
                "--instance-ids",
                instance,
                "--query",
                query,
                "--output",
                "text",
            ]
        ).strip()
        if not ip or ip == "None":
            msg = f"{name} has no public IP; the default VPC subnet must assign one"
            raise DeployError(msg)
        return instance, ip

    def destroy(self, server: Server) -> None:
        r = server.region
        _ = self.runner.run(["aws", "ec2", "terminate-instances", "--region", r, "--instance-ids", server.id])
        _ = self.runner.run(["aws", "ec2", "wait", "instance-terminated", "--region", r, "--instance-ids", server.id])

    def delete_firewall(self, fleet: Fleet, key: str, value: str) -> None:
        del fleet
        region = key.split(":", 1)[1]
        _ = self.runner.run(["aws", "ec2", "delete-security-group", "--region", region, "--group-id", value])


class _DoNetwork(msgspec.Struct):
    ip_address: str
    type: str


class _DoNetworks(msgspec.Struct):
    v4: list[_DoNetwork]


class _DoDroplet(msgspec.Struct):
    id: int
    networks: _DoNetworks


class _DoFirewall(msgspec.Struct):
    id: str


class DigitalOcean:
    runner: Runner

    def __init__(self, runner: Runner) -> None:
        self.runner = runner

    def firewall_key(self, machine: Machine) -> str:
        del machine
        return "digitalocean"

    def firewall(self, fleet: Fleet, machine: Machine, extra: Sequence[int]) -> tuple[str, str]:
        _ = self.runner.run(["doctl", "compute", "tag", "create", fleet.tag, "--output", "json"])
        anywhere = "address:0.0.0.0/0,address:::/0"
        inbound = [
            f"protocol:tcp,ports:{fleet.control_port},{anywhere}",
            f"protocol:tcp,ports:{fleet.mesh_ports},{anywhere}",
            *(f"protocol:tcp,ports:{p},{anywhere}" for p in extra),
        ]
        if fleet.ssh_cidr:
            inbound.append(f"protocol:tcp,ports:22,address:{fleet.ssh_cidr}")
        # A DigitalOcean firewall blocks all outbound traffic it does not list.
        outbound = [
            f"protocol:tcp,ports:all,{anywhere}",
            f"protocol:udp,ports:all,{anywhere}",
            f"protocol:icmp,{anywhere}",
        ]
        out = self.runner.run(
            [
                "doctl",
                "compute",
                "firewall",
                "create",
                "--name",
                fleet.tag,
                "--tag-names",
                fleet.tag,
                "--inbound-rules",
                " ".join(inbound),
                "--outbound-rules",
                " ".join(outbound),
                "--output",
                "json",
            ]
        )
        firewall = "fw-dry-run" if self.runner.dry_run else msgspec.json.decode(out, type=list[_DoFirewall])[0].id
        return self.firewall_key(machine), firewall

    def create(self, fleet: Fleet, machine: Machine, name: str, user_data: Path, firewall: str) -> tuple[str, str]:
        del firewall  # applied through the tag
        args = ["doctl", "compute", "droplet", "create", name, "--region", machine.region, "--size", machine.size]
        args += ["--image", "ubuntu-24-04-x64", "--user-data-file", str(user_data), "--tag-names", fleet.tag]
        args += ["--wait", "--output", "json"]
        if machine.ssh_key:
            args += ["--ssh-keys", machine.ssh_key]
        out = self.runner.run(args)
        if self.runner.dry_run:
            return "0", _dry_ip(name)
        droplet = msgspec.json.decode(out, type=list[_DoDroplet])[0]
        ip = next((n.ip_address for n in droplet.networks.v4 if n.type == "public"), None)
        if ip is None:
            msg = f"{name} has no public IPv4 address"
            raise DeployError(msg)
        return str(droplet.id), ip

    def destroy(self, server: Server) -> None:
        _ = self.runner.run(["doctl", "compute", "droplet", "delete", server.id, "--force"])

    def delete_firewall(self, fleet: Fleet, key: str, value: str) -> None:
        del key
        _ = self.runner.run(["doctl", "compute", "firewall", "delete", value, "--force"])
        _ = self.runner.run(["doctl", "compute", "tag", "delete", fleet.tag, "--force"], check=False)


class _GcpAccess(msgspec.Struct):
    nat_ip: str = msgspec.field(name="natIP")


class _GcpInterface(msgspec.Struct, rename="camel"):
    access_configs: list[_GcpAccess]


class _GcpInstance(msgspec.Struct, rename="camel"):
    network_interfaces: list[_GcpInterface]


class Gcp:
    runner: Runner

    def __init__(self, runner: Runner) -> None:
        self.runner = runner

    @staticmethod
    def _project(m: Machine | Server) -> str:
        if m.project is None:
            msg = "gcp needs a project"
            raise DeployError(msg)
        return m.project

    def firewall_key(self, machine: Machine) -> str:
        return f"gcp:{self._project(machine)}"

    def firewall(self, fleet: Fleet, machine: Machine, extra: Sequence[int]) -> tuple[str, str]:
        project = self._project(machine)
        rules = [fleet.tag]
        _ = self.runner.run(
            [
                "gcloud",
                "compute",
                "firewall-rules",
                "create",
                fleet.tag,
                "--project",
                project,
                "--allow",
                ",".join(f"tcp:{p}" for p in (fleet.control_port, fleet.mesh_ports, *extra)),
                "--target-tags",
                fleet.tag,
                "--source-ranges",
                "0.0.0.0/0",
                "--format",
                "json",
            ]
        )
        if fleet.ssh_cidr:
            rules.append(f"{fleet.tag}-ssh")
            _ = self.runner.run(
                [
                    "gcloud",
                    "compute",
                    "firewall-rules",
                    "create",
                    f"{fleet.tag}-ssh",
                    "--project",
                    project,
                    "--allow",
                    "tcp:22",
                    "--target-tags",
                    fleet.tag,
                    "--source-ranges",
                    fleet.ssh_cidr,
                ]
            )
        return self.firewall_key(machine), ",".join(rules)

    def create(self, fleet: Fleet, machine: Machine, name: str, user_data: Path, firewall: str) -> tuple[str, str]:
        del firewall  # applied through the network tag
        args = ["gcloud", "compute", "instances", "create", name, "--project", self._project(machine)]
        args += ["--zone", machine.region, "--machine-type", machine.size, "--image-family", "ubuntu-2404-lts-amd64"]
        args += ["--image-project", "ubuntu-os-cloud", "--tags", fleet.tag, "--labels", f"luna-fleet={fleet.name}"]
        args += ["--metadata-from-file", f"user-data={user_data}", "--format", "json"]
        out = self.runner.run(args)
        if self.runner.dry_run:
            return name, _dry_ip(name)
        instance = msgspec.json.decode(out, type=list[_GcpInstance])[0]
        return name, instance.network_interfaces[0].access_configs[0].nat_ip

    def destroy(self, server: Server) -> None:
        _ = self.runner.run(
            [
                "gcloud",
                "compute",
                "instances",
                "delete",
                server.id,
                "--project",
                self._project(server),
                "--zone",
                server.region,
                "--quiet",
            ]
        )

    def delete_firewall(self, fleet: Fleet, key: str, value: str) -> None:
        del fleet
        project = key.split(":", 1)[1]
        for rule in value.split(","):
            _ = self.runner.run(
                ["gcloud", "compute", "firewall-rules", "delete", rule, "--project", project, "--quiet"]
            )


TOOLS: dict[ProviderName, str] = {"aws": "aws", "digitalocean": "doctl", "gcp": "gcloud"}


def providers(runner: Runner) -> dict[ProviderName, Provider]:
    return {"aws": Aws(runner), "digitalocean": DigitalOcean(runner), "gcp": Gcp(runner)}


# Secrets and the certificate authority


def workspace_secret(ws: Workspace, name: str) -> str:
    """A random secret made on the first ``up`` and kept in the workspace."""
    path = ws.root / name
    if path.exists():
        return path.read_text().strip()
    secret = secrets.token_urlsafe(32)
    _ = ws.private(name, secret.encode())
    return secret


def certificate_authority(ws: Workspace, fleet: Fleet, runner: Runner) -> tuple[bytes, bytes]:
    pem, key = ws.root / "ca.pem", ws.root / "ca.key"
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


# Server bootstrap


BOOTSTRAP = r"""
exec >>/var/log/luna-setup.log 2>&1
echo "luna setup started $(date -Is)"

public_ip() {
  case "$PROVIDER" in
    aws)
      local token
      token=$(curl -fsS -X PUT http://169.254.169.254/latest/api/token -H 'X-aws-ec2-metadata-token-ttl-seconds: 300')
      curl -fsS -H "X-aws-ec2-metadata-token: $token" http://169.254.169.254/latest/meta-data/public-ipv4 ;;
    gcp)
      curl -fsS -H 'Metadata-Flavor: Google' \
        http://metadata.google.internal/computeMetadata/v1/instance/network-interfaces/0/access-configs/0/external-ip ;;
    digitalocean)
      curl -fsS http://169.254.169.254/metadata/v1/interfaces/public/0/ipv4/address ;;
  esac
}

export DEBIAN_FRONTEND=noninteractive
apt-get update -q
apt-get install -y -q curl ca-certificates openssl git build-essential pkg-config
id luna >/dev/null 2>&1 || useradd --system --create-home --home-dir /opt/luna --shell /usr/sbin/nologin luna

umask 077
install -d -m 0750 -o root -g luna /etc/luna
echo "$CA_PEM" | base64 -d > /etc/luna/ca.pem
echo "$CA_KEY" | base64 -d > /etc/luna/ca.key
echo "$ENV_FILE" | base64 -d > /etc/luna/env
echo "$BOT_PY" | base64 -d | gunzip > /opt/luna/bot.py

# This server's certificate, for the address its peers dial, signed by the fleet CA.
PUBLIC_IP=$(public_ip)
openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
  -keyout /etc/luna/host.key -out /etc/luna/host.csr -subj "/CN=$PUBLIC_IP"
cat > /etc/luna/host.ext <<EXT
subjectAltName=IP:$PUBLIC_IP
basicConstraints=critical,CA:FALSE
keyUsage=critical,digitalSignature
extendedKeyUsage=serverAuth,clientAuth
subjectKeyIdentifier=hash
authorityKeyIdentifier=keyid
EXT
openssl x509 -req -in /etc/luna/host.csr -CA /etc/luna/ca.pem -CAkey /etc/luna/ca.key -CAcreateserial \
  -out /etc/luna/host.pem -days 825 -extfile /etc/luna/host.ext
shred -u /etc/luna/ca.key /etc/luna/host.csr /etc/luna/host.ext
chown root:luna /etc/luna/host.key /etc/luna/host.pem /etc/luna/ca.pem
chmod 0640 /etc/luna/host.key
chmod 0644 /etc/luna/host.pem /etc/luna/ca.pem /opt/luna/bot.py
chmod 0600 /etc/luna/env
[ -z "${DB_PASSWORD:-}" ] || setup_postgres

curl -LsSf https://astral.sh/uv/install.sh | env UV_INSTALL_DIR=/usr/local/bin UV_NO_MODIFY_PATH=1 sh
sudo -u luna -H env LUNA_SPEC="$LUNA_SPEC" bash -euo pipefail -c '
  if [[ "$LUNA_SPEC" == git+* ]]; then
    curl -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal
    export PATH="$HOME/.cargo/bin:$PATH"
  fi
  uv venv /opt/luna/venv --python 3.13
  uv pip install --python /opt/luna/venv/bin/python "$LUNA_SPEC"
'

TLS="--tls-ca /etc/luna/ca.pem --tls-cert /etc/luna/host.pem --tls-key /etc/luna/host.key"
WORKER="/opt/luna/venv/bin/python /opt/luna/bot.py"
if [ "$ROLE" = coordinator ]; then
  EXEC="/opt/luna/venv/bin/luna-supervisor --clusters $CLUSTERS --listen 0.0.0.0:$CONTROL_PORT \
--control /run/luna/control $TLS -- $WORKER"
else
  EXEC="/opt/luna/venv/bin/luna-node --connect $COORDINATOR:$CONTROL_PORT --name $NAME --capacity $CAPACITY \
--advertise $PUBLIC_IP --mesh-ports $MESH_PORTS $TLS -- $WORKER"
fi

cat > /etc/systemd/system/luna.service <<UNIT
[Unit]
Description=Luna $ROLE $NAME
After=network-online.target
Wants=network-online.target

[Service]
User=luna
EnvironmentFile=/etc/luna/env
Environment=LUNA_REGION=$REGION
RuntimeDirectory=luna
ExecStart=$EXEC
Restart=always
RestartSec=5
TimeoutStopSec=90
NoNewPrivileges=yes
ProtectSystem=strict
ProtectHome=yes
PrivateTmp=yes
ReadWritePaths=/opt/luna

[Install]
WantedBy=multi-user.target
UNIT

systemctl daemon-reload
systemctl enable --now luna.service
echo "luna setup finished $(date -Is)"
"""


POSTGRES = r"""
# The fleet's shared database, on the coordinator. Clients must use TLS (this server's fleet
# certificate) and the generated password; nothing else may log in over the network.
setup_postgres() {
  apt-get install -y -q postgresql
  local ver conf
  ver=$(ls /etc/postgresql | sort -V | tail -1)
  conf=/etc/postgresql/$ver/main
  install -m 0644 -o postgres -g postgres /etc/luna/host.pem "$conf/luna.pem"
  install -m 0600 -o postgres -g postgres /etc/luna/host.key "$conf/luna.key"
  cat > "$conf/conf.d/luna.conf" <<CONF
listen_addresses = '*'
ssl = on
ssl_cert_file = '$conf/luna.pem'
ssl_key_file = '$conf/luna.key'
ssl_min_protocol_version = 'TLSv1.2'
password_encryption = 'scram-sha-256'
CONF
  chown postgres:postgres "$conf/conf.d/luna.conf"
  chmod 0644 "$conf/conf.d/luna.conf"
  if ! grep -q '^hostssl luna luna' "$conf/pg_hba.conf"; then
    printf 'hostssl luna luna 0.0.0.0/0 scram-sha-256\nhostssl luna luna ::/0 scram-sha-256\n' >> "$conf/pg_hba.conf"
  fi
  pg_ctlcluster "$ver" main stop || true
  pg_ctlcluster "$ver" main start
  (cd / && runuser -u postgres -- psql -q -v ON_ERROR_STOP=1 -v pw="$DB_PASSWORD") <<'SQL'
SELECT 'CREATE ROLE luna LOGIN' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'luna') \gexec
ALTER ROLE luna PASSWORD :'pw';
SELECT 'CREATE DATABASE luna OWNER luna' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'luna') \gexec
SQL
}
"""


def database_url(fleet: Fleet, coordinator: str, password: str) -> str:
    """What every worker gets as ``DATABASE_URL``."""
    if fleet.database != "coordinator":
        return fleet.database
    # verify-full: the coordinator's certificate must be signed by the fleet CA and name its IP.
    tls = "sslmode=verify-full&sslrootcert=/etc/luna/ca.pem"
    return f"postgres://luna:{password}@{coordinator}:{POSTGRES_PORT}/luna?{tls}"


def _b64(data: bytes) -> str:
    return base64.b64encode(data).decode()


def user_data(
    fleet: Fleet,
    machine: Machine,
    *,
    role: Role,
    name: str,
    coordinator: str,
    secret: str,
    ca: tuple[bytes, bytes],
    token: str,
    database: str,
    db_password: str | None,
) -> bytes:
    """``database`` is the node's ``DATABASE_URL``. ``db_password`` makes the server run Postgres."""
    env = f"DISCORD_TOKEN={token}\nLUNA_CLUSTER_SECRET={secret}\n"
    if database:
        env += f"DATABASE_URL={database}\n"
    variables = {
        "ROLE": role,
        "NAME": name,
        "PROVIDER": machine.provider,
        "REGION": f"{machine.provider}/{machine.region}",
        "CLUSTERS": str(fleet.clusters),
        "CAPACITY": str(machine.capacity),
        "COORDINATOR": coordinator,
        "CONTROL_PORT": str(fleet.control_port),
        "MESH_PORTS": fleet.mesh_ports,
        "LUNA_SPEC": fleet.luna,
        "CA_PEM": _b64(ca[0]),
        "CA_KEY": _b64(ca[1]),
        "ENV_FILE": _b64(env.encode()),
        "BOT_PY": _b64(gzip.compress(BOT.read_bytes(), mtime=0)),
    }
    if db_password is not None:
        variables["DB_PASSWORD"] = db_password
    header = "\n".join(f"{k}={shlex.quote(v)}" for k, v in variables.items())
    postgres = POSTGRES if db_password is not None else ""
    preamble = f"#!/bin/bash\n# Luna fleet {fleet.name}: {role} {name}\nset -euo pipefail\n{header}\n"
    script = preamble + postgres + BOOTSTRAP
    data = script.encode()
    if machine.provider == "aws" and len(data) > AWS_USER_DATA_LIMIT:
        msg = f"user data is {len(data)} bytes; AWS allows {AWS_USER_DATA_LIMIT}. Shrink bot.py or host it elsewhere."
        raise DeployError(msg)
    return data


# Commands


def load(config: Path) -> Fleet:
    fleet = msgspec.convert(tomllib.loads(config.read_text()), type=Fleet)
    fleet.validate()
    return fleet


@dataclass
class Deploy:
    fleet: Fleet
    ws: Workspace
    runner: Runner
    token: str
    secret: str
    ca: tuple[bytes, bytes]
    db_password: str

    @property
    def impl(self) -> dict[ProviderName, Provider]:
        return providers(self.runner)

    @property
    def hosts_database(self) -> bool:
        return self.fleet.database == "coordinator"

    def firewalls(self) -> None:
        coordinator = self.fleet.coordinator
        db_scope = self.impl[coordinator.provider].firewall_key(coordinator) if self.hosts_database else None
        for m in [coordinator, *self.fleet.nodes]:
            p = self.impl[m.provider]
            key = p.firewall_key(m)
            if key not in self.ws.state.firewalls:
                # Postgres is open only where the coordinator is, and takes TLS + password only.
                key, value = p.firewall(self.fleet, m, [POSTGRES_PORT] if key == db_scope else [])
                self.ws.state.firewalls[key] = value
                self.ws.save()

    def create(self, machine: Machine, name: str, role: Role, coordinator: str) -> Server:
        node = role == "node"
        script = user_data(
            self.fleet,
            machine,
            role=role,
            name=name,
            coordinator=coordinator,
            secret=self.secret,
            ca=self.ca,
            token=self.token,
            database=database_url(self.fleet, coordinator, self.db_password) if node else "",
            db_password=self.db_password if not node and self.hosts_database else None,
        )
        path = self.ws.private(f"{name}.user-data.sh", script)
        provider = self.impl[machine.provider]
        try:
            firewall = self.ws.state.firewalls[provider.firewall_key(machine)]
            server_id, ip = provider.create(self.fleet, machine, name, path, firewall)
        finally:
            # It holds the token and secret; dry runs keep it to inspect.
            if not self.runner.dry_run:
                path.unlink(missing_ok=True)
        server = Server(name, role, machine.provider, machine.region, server_id, ip, machine.project)
        self.ws.add(server)
        print(f"  {role} {name} is up at {ip}")
        return server

    def coordinator(self) -> Server:
        name = f"{self.fleet.tag}-coordinator"
        existing = next((s for s in self.ws.state.servers if s.name == name), None)
        if existing is not None:
            return existing
        print(f"creating the coordinator on {self.fleet.coordinator.provider}")
        return self.create(self.fleet.coordinator, name, "coordinator", "")

    def nodes(self, coordinator: str) -> list[BaseException]:
        """Creates every node not created yet, in parallel. Returns the failures."""
        existing = {s.name for s in self.ws.state.servers}
        jobs = [
            (m, name)
            for m in self.fleet.nodes
            for i in range(m.count)
            if (name := f"{self.fleet.tag}-{m.provider}-{m.region}-{i}".lower().replace("_", "-")) not in existing
        ]
        print(f"creating {len(jobs)} nodes")
        with ThreadPoolExecutor(max_workers=8) as pool:
            futures = [pool.submit(self.create, m, name, "node", coordinator) for m, name in jobs]
        return [e for f in futures if (e := f.exception()) is not None]


def up(config: Path, runner: Runner) -> None:
    fleet = load(config)
    token = os.environ.get("DISCORD_TOKEN", "")
    if not token and not runner.dry_run:
        msg = "set DISCORD_TOKEN"
        raise DeployError(msg)
    runner.require(["openssl", *sorted({TOOLS[m.provider] for m in [fleet.coordinator, *fleet.nodes]})])
    ws = Workspace.open(config, fleet)
    ca = certificate_authority(ws, fleet, runner)
    deploy = Deploy(fleet, ws, runner, token, workspace_secret(ws, "secret"), ca, workspace_secret(ws, "db-password"))
    deploy.firewalls()
    coordinator = deploy.coordinator()
    errors = deploy.nodes(coordinator.ip)
    for e in errors:
        print(f"  failed: {e}", file=sys.stderr)
    print()
    print(f"coordinator: {coordinator.ip}:{fleet.control_port}")
    if deploy.hosts_database:
        password = ws.root / "db-password"
        print(f"database: Postgres on {coordinator.ip}:{POSTGRES_PORT}, user luna, password in {password}")
    else:
        print("database: the URL from the fleet file")
    print("servers install Luna and start on their own; follow along with `journalctl -u luna -f`")
    print("or /var/log/luna-setup.log on each. Operator commands on the coordinator:")
    print("  echo status | sudo tee /run/luna/control   # output lands in `journalctl -u luna`")
    if errors:
        msg = f"{len(errors)} servers failed; fix the cause and run `up` again to create only those"
        raise DeployError(msg)


def status(config: Path) -> None:
    fleet = load(config)
    ws = Workspace.open(config, fleet)
    if not ws.state.servers:
        print("no servers recorded")
        return
    for s in sorted(ws.state.servers, key=lambda s: (s.role != "coordinator", s.name)):
        print(f"{s.role:<12} {s.name:<48} {s.provider + '/' + s.region:<28} {s.ip}")
    coordinator = next((s for s in ws.state.servers if s.role == "coordinator"), None)
    if coordinator is not None:
        try:
            with socket.create_connection((coordinator.ip, fleet.control_port), timeout=3):
                print(f"\nthe coordinator accepts nodes on {coordinator.ip}:{fleet.control_port}")
        except OSError as e:
            print(f"\nthe coordinator is not listening yet ({e}); setup can take several minutes")


def down(config: Path, runner: Runner) -> None:
    fleet = load(config)
    ws = Workspace.open(config, fleet)
    runner.require(sorted({TOOLS[s.provider] for s in ws.state.servers}))
    impl = providers(runner)

    def destroy(server: Server) -> Server:
        impl[server.provider].destroy(server)
        print(f"  removed {server.name}")
        return server

    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(destroy, s) for s in ws.state.servers]
    gone = {id(f.result()) for f in futures if f.exception() is None}
    failed = [f.exception() for f in futures if f.exception() is not None]
    ws.state.servers = [s for s in ws.state.servers if id(s) not in gone]
    ws.save()
    if failed:
        msg = f"{len(failed)} servers could not be removed: {failed}; run `down` again"
        raise DeployError(msg)
    for key, value in list(ws.state.firewalls.items()):
        provider: ProviderName = "digitalocean" if key == "digitalocean" else "aws" if key.startswith("aws:") else "gcp"
        impl[provider].delete_firewall(fleet, key, value)
        del ws.state.firewalls[key]
        ws.save()
    print("fleet removed; .luna-fleet keeps the secret and CA for the next `up`")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0] if __doc__ else None)
    _ = parser.add_argument("command", choices=["up", "status", "down"])
    _ = parser.add_argument("config", type=Path, help="fleet TOML file")
    _ = parser.add_argument("--dry-run", action="store_true", help="print the commands without running them")
    args = parser.parse_args()
    command: str = args.command  # pyright: ignore[reportAny]
    config: Path = args.config  # pyright: ignore[reportAny]
    runner = Runner(dry_run=bool(args.dry_run))  # pyright: ignore[reportAny]
    try:
        match command:
            case "up":
                up(config, runner)
            case "status":
                status(config)
            case _:
                down(config, runner)
    except (DeployError, msgspec.ValidationError) as e:
        raise SystemExit(f"error: {e}") from None


if __name__ == "__main__":
    main()
