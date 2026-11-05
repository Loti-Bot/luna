# pyright: reportImplicitRelativeImport=false
# Run as a script: its own directory is sys.path[0], which is how deploy_lib is found.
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
import os
import socket
import sys
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

import msgspec
from deploy_lib.cloudinit import POSTGRES_PORT, database_url, user_data
from deploy_lib.fleet import DeployError, Fleet, Machine, ProviderName, Role, Server, Workspace, load
from deploy_lib.pki import certificate_authority, workspace_secret
from deploy_lib.providers import TOOLS, Provider, Runner, providers

# Commands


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
