# pyright: reportImplicitRelativeImport=false
# Run as a script: its own directory is sys.path[0], which is how deploy_lib is found.
"""Creates a Luna fleet across AWS, DigitalOcean and Google Cloud, and tears it down again.

README.md covers usage and what it creates. Unless the fleet file names another ``database``, the
coordinator also runs Postgres for every cluster to share.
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


@dataclass
class Deploy:
    fleet: Fleet
    workspace: Workspace
    runner: Runner
    token: str
    secret: str
    ca: tuple[bytes, bytes]
    db_password: str

    @property
    def clouds(self) -> dict[ProviderName, Provider]:
        return providers(self.runner)

    @property
    def hosts_database(self) -> bool:
        return self.fleet.database == "coordinator"

    def firewalls(self) -> None:
        coordinator = self.fleet.coordinator
        db_scope = self.clouds[coordinator.provider].firewall_key(coordinator) if self.hosts_database else None
        for machine in [coordinator, *self.fleet.nodes]:
            provider = self.clouds[machine.provider]
            key = provider.firewall_key(machine)
            if key in self.workspace.state.firewalls:
                continue

            # Postgres is open only where the coordinator is, and takes TLS + password only.
            key, value = provider.firewall(self.fleet, machine, [POSTGRES_PORT] if key == db_scope else [])
            self.workspace.state.firewalls[key] = value
            self.workspace.save()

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

        path = self.workspace.private(f"{name}.user-data.sh", script)
        provider = self.clouds[machine.provider]
        try:
            firewall = self.workspace.state.firewalls[provider.firewall_key(machine)]
            server_id, ip = provider.create(self.fleet, machine, name, path, firewall)
        finally:
            # It holds the token and secret; dry runs keep it to inspect.
            if not self.runner.dry_run:
                path.unlink(missing_ok=True)

        server = Server(name, role, machine.provider, machine.region, server_id, ip, machine.project)
        self.workspace.add(server)
        print(f"  {role} {name} is up at {ip}")
        return server

    def coordinator(self) -> Server:
        name = f"{self.fleet.tag}-coordinator"
        existing = next((server for server in self.workspace.state.servers if server.name == name), None)
        if existing is not None:
            return existing
        print(f"creating the coordinator on {self.fleet.coordinator.provider}")
        return self.create(self.fleet.coordinator, name, "coordinator", "")

    def nodes(self, coordinator: str) -> list[BaseException]:
        """Creates every node not created yet, in parallel. Returns the failures."""
        existing = {server.name for server in self.workspace.state.servers}
        jobs = [
            (machine, name)
            for machine in self.fleet.nodes
            for index in range(machine.count)
            if (name := f"{self.fleet.tag}-{machine.provider}-{machine.region}-{index}".lower().replace("_", "-"))
            not in existing
        ]
        print(f"creating {len(jobs)} nodes")
        with ThreadPoolExecutor(max_workers=8) as pool:
            futures = [pool.submit(self.create, machine, name, "node", coordinator) for machine, name in jobs]
        return [error for future in futures if (error := future.exception()) is not None]


def up(config: Path, runner: Runner) -> None:
    fleet = load(config)
    token = os.environ.get("DISCORD_TOKEN", "")
    if not token and not runner.dry_run:
        msg = "set DISCORD_TOKEN"
        raise DeployError(msg)
    runner.require(["openssl", *sorted({TOOLS[machine.provider] for machine in [fleet.coordinator, *fleet.nodes]})])

    workspace = Workspace.open(config, fleet)
    ca = certificate_authority(workspace, fleet, runner)
    deploy = Deploy(
        fleet,
        workspace,
        runner,
        token,
        workspace_secret(workspace, "secret"),
        ca,
        workspace_secret(workspace, "db-password"),
    )

    deploy.firewalls()
    coordinator = deploy.coordinator()
    errors = deploy.nodes(coordinator.ip)
    for error in errors:
        print(f"  failed: {error}", file=sys.stderr)

    print()
    print(f"coordinator: {coordinator.ip}:{fleet.control_port}")
    if deploy.hosts_database:
        password = workspace.root / "db-password"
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
    workspace = Workspace.open(config, fleet)
    if not workspace.state.servers:
        print("no servers recorded")
        return
    for server in sorted(workspace.state.servers, key=lambda server: (server.role != "coordinator", server.name)):
        print(f"{server.role:<12} {server.name:<48} {server.provider + '/' + server.region:<28} {server.ip}")

    coordinator = next((server for server in workspace.state.servers if server.role == "coordinator"), None)
    if coordinator is None:
        return
    try:
        with socket.create_connection((coordinator.ip, fleet.control_port), timeout=3):
            print(f"\nthe coordinator accepts nodes on {coordinator.ip}:{fleet.control_port}")
    except OSError as error:
        print(f"\nthe coordinator is not listening yet ({error}); setup can take several minutes")


def _provider_of(firewall_key: str) -> ProviderName:
    if firewall_key == "digitalocean":
        return "digitalocean"
    if firewall_key.startswith("aws:"):
        return "aws"
    return "gcp"


def down(config: Path, runner: Runner) -> None:
    fleet = load(config)
    workspace = Workspace.open(config, fleet)
    runner.require(sorted({TOOLS[server.provider] for server in workspace.state.servers}))
    clouds = providers(runner)

    def destroy(server: Server) -> Server:
        clouds[server.provider].destroy(server)
        print(f"  removed {server.name}")
        return server

    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = [pool.submit(destroy, server) for server in workspace.state.servers]

    gone = {id(future.result()) for future in futures if future.exception() is None}
    failed = [future.exception() for future in futures if future.exception() is not None]
    workspace.state.servers = [server for server in workspace.state.servers if id(server) not in gone]
    workspace.save()
    if failed:
        msg = f"{len(failed)} servers could not be removed: {failed}; run `down` again"
        raise DeployError(msg)

    for key, value in list(workspace.state.firewalls.items()):
        clouds[_provider_of(key)].delete_firewall(fleet, key, value)
        del workspace.state.firewalls[key]
        workspace.save()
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
    except (DeployError, msgspec.ValidationError) as error:
        raise SystemExit(f"error: {error}") from None


if __name__ == "__main__":
    main()
