"""Runs the providers' own CLIs (``aws``, ``doctl``, ``gcloud``) to create firewalls and servers."""

from __future__ import annotations

import shlex
import shutil
import subprocess
import threading
from collections.abc import Sequence
from pathlib import Path
from typing import Protocol

import msgspec

from .fleet import DeployError, Fleet, Machine, ProviderName, Server

AWS_UBUNTU = "resolve:ssm:/aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id"


class Runner:
    dry_run: bool
    _lock: threading.Lock

    def __init__(self, *, dry_run: bool) -> None:
        self.dry_run = dry_run
        self._lock = threading.Lock()

    def require(self, tools: Sequence[str]) -> None:
        missing = [tool for tool in tools if shutil.which(tool) is None]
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
        region = machine.region
        output = self.runner.run(
            [
                "aws",
                "ec2",
                "create-security-group",
                "--region",
                region,
                "--group-name",
                fleet.tag,
                "--description",
                f"Luna fleet {fleet.name}",
                "--output",
                "json",
            ]
        )
        group = "sg-dry-run" if self.runner.dry_run else msgspec.json.decode(output, type=_AwsGroup).group_id

        low, high = _ports(fleet)
        everyone = "IpRanges=[{CidrIp=0.0.0.0/0}]"
        rules = [
            f"IpProtocol=tcp,FromPort={fleet.control_port},ToPort={fleet.control_port},{everyone}",
            f"IpProtocol=tcp,FromPort={low},ToPort={high},{everyone}",
            *(f"IpProtocol=tcp,FromPort={port},ToPort={port},{everyone}" for port in extra),
        ]
        if fleet.ssh_cidr:
            rules.append(f"IpProtocol=tcp,FromPort=22,ToPort=22,IpRanges=[{{CidrIp={fleet.ssh_cidr}}}]")
        _ = self.runner.run(
            [
                "aws",
                "ec2",
                "authorize-security-group-ingress",
                "--region",
                region,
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
        region = machine.region
        tags = f"ResourceType=instance,Tags=[{{Key=Name,Value={name}}},{{Key=luna-fleet,Value={fleet.name}}}]"
        args = [
            "aws",
            "ec2",
            "run-instances",
            "--region",
            region,
            "--image-id",
            AWS_UBUNTU,
            "--instance-type",
            machine.size,
        ]
        args += ["--count", "1", "--security-group-ids", firewall, "--user-data", f"file://{user_data}"]
        args += ["--tag-specifications", tags, "--output", "json"]
        if machine.ssh_key:
            args += ["--key-name", machine.ssh_key]

        output = self.runner.run(args)
        if self.runner.dry_run:
            return "i-dry-run", _dry_ip(name)

        instance = msgspec.json.decode(output, type=_AwsRun).instances[0].instance_id
        _ = self.runner.run(["aws", "ec2", "wait", "instance-running", "--region", region, "--instance-ids", instance])
        query = "Reservations[0].Instances[0].PublicIpAddress"
        ip = self.runner.run(
            [
                "aws",
                "ec2",
                "describe-instances",
                "--region",
                region,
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
        region = server.region
        _ = self.runner.run(["aws", "ec2", "terminate-instances", "--region", region, "--instance-ids", server.id])
        _ = self.runner.run(
            ["aws", "ec2", "wait", "instance-terminated", "--region", region, "--instance-ids", server.id]
        )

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
            *(f"protocol:tcp,ports:{port},{anywhere}" for port in extra),
        ]
        if fleet.ssh_cidr:
            inbound.append(f"protocol:tcp,ports:22,address:{fleet.ssh_cidr}")
        # A DigitalOcean firewall blocks all outbound traffic it does not list.
        outbound = [
            f"protocol:tcp,ports:all,{anywhere}",
            f"protocol:udp,ports:all,{anywhere}",
            f"protocol:icmp,{anywhere}",
        ]
        output = self.runner.run(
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
        firewall = "fw-dry-run" if self.runner.dry_run else msgspec.json.decode(output, type=list[_DoFirewall])[0].id
        return self.firewall_key(machine), firewall

    def create(self, fleet: Fleet, machine: Machine, name: str, user_data: Path, firewall: str) -> tuple[str, str]:
        del firewall  # applied through the tag
        args = ["doctl", "compute", "droplet", "create", name, "--region", machine.region, "--size", machine.size]
        args += ["--image", "ubuntu-24-04-x64", "--user-data-file", str(user_data), "--tag-names", fleet.tag]
        args += ["--wait", "--output", "json"]
        if machine.ssh_key:
            args += ["--ssh-keys", machine.ssh_key]
        output = self.runner.run(args)
        if self.runner.dry_run:
            return "0", _dry_ip(name)

        droplet = msgspec.json.decode(output, type=list[_DoDroplet])[0]
        ip = next((network.ip_address for network in droplet.networks.v4 if network.type == "public"), None)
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
    def _project(resource: Machine | Server) -> str:
        if resource.project is None:
            msg = "gcp needs a project"
            raise DeployError(msg)
        return resource.project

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
                ",".join(f"tcp:{port}" for port in (fleet.control_port, fleet.mesh_ports, *extra)),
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
        output = self.runner.run(args)
        if self.runner.dry_run:
            return name, _dry_ip(name)
        instance = msgspec.json.decode(output, type=list[_GcpInstance])[0]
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
