"""Failure injection against real worker processes, using the faults in ``tests/cluster_worker.py``.

Workers log an overlap when another live one is dispatching their shards; tests assert none did.
"""

from __future__ import annotations

import asyncio
import contextlib
import os
import signal
import subprocess
import sys
import time
from collections.abc import AsyncGenerator, Awaitable, Callable
from pathlib import Path

import msgspec
import pytest

from luna.cluster import MeshSettings, NodeAgent, Supervisor, Worker
from luna.cluster import link as link_module
from luna.cluster import node as node_module
from luna.cluster import supervisor as supervisor_module
from luna.cluster.protocol import Reply
from tests.cluster_worker import alive

WORKER = Path(__file__).with_name("cluster_worker.py")
SECRET = b"a shared secret for the tests"


class Lab:
    def __init__(self, root: Path) -> None:
        self.root: Path = root
        self.faults: Path = root / "faults"
        self.faults.mkdir()
        self.events: Path = root / "events.log"
        self.handoff: Path = root / "handoff"
        self.env: dict[str, str] = {
            **os.environ,
            "LUNA_TEST_FAULTS": str(self.faults),
            "LUNA_TEST_EVENTS": str(self.events),
        }

    def fault(self, *names: str) -> None:
        for name in names:
            (self.faults / name).touch()

    def lines(self) -> list[list[str]]:
        if not self.events.exists():
            return []
        return [line.split() for line in self.events.read_text(encoding="utf-8").splitlines()]

    def overlaps(self) -> list[str]:
        return [" ".join(line) for line in self.lines() if line[0] == "overlap"]

    def supervisor(
        self,
        clusters: int,
        shard_count: int,
        *,
        ready_timeout: float = 600.0,
        handoff_timeout: float = 600.0,
        restart_delay: float = 1.0,
        max_restart_delay: float = 60.0,
    ) -> Supervisor:
        return Supervisor(
            [sys.executable, str(WORKER)],
            clusters=clusters,
            shard_count=shard_count,
            env=self.env,
            handoff_dir=self.handoff,
            ready_timeout=ready_timeout,
            handoff_timeout=handoff_timeout,
            restart_delay=restart_delay,
            max_restart_delay=max_restart_delay,
        )


@pytest.fixture
def lab(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Lab:
    monkeypatch.setattr(supervisor_module, "_IDENTIFY_GAP", 0)
    monkeypatch.setattr(supervisor_module, "_WATCH_EVERY", 0.1)
    return Lab(tmp_path)


def run[T](coro: Awaitable[T], within: float = 120) -> T:
    async def main() -> T:
        async with asyncio.timeout(within):
            return await coro

    return asyncio.run(main())


async def until[T](check: Callable[[], T | None], within: float = 30) -> T:
    async with asyncio.timeout(within):
        while (value := check()) is None:  # noqa: ASYNC110 - polls state owned by other tasks and processes
            await asyncio.sleep(0.05)
        return value


@contextlib.asynccontextmanager
async def watching(supervisor: Supervisor) -> AsyncGenerator[Supervisor]:
    watcher = asyncio.create_task(supervisor.watch())
    try:
        yield supervisor
    finally:
        _ = watcher.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await watcher
        await supervisor.stop()


def replaced(supervisor: Supervisor, cluster: int, old: Worker) -> Worker | None:
    """The worker running ``cluster`` once it replaced ``old`` and is ready."""
    new = supervisor.workers.get(cluster)
    return new if new is not None and new is not old and new.phase == "ready" else None


def test_crash_after_ready_restarts_with_doubling_backoff(lab: Lab) -> None:
    async def main() -> None:
        supervisor = lab.supervisor(2, 4, restart_delay=0.4, max_restart_delay=30)
        await supervisor.start()
        async with watching(supervisor):
            first, other = supervisor.workers[0], supervisor.workers[1]
            reply = (await supervisor.forward("crash", cluster=0, within=5))[0]
            assert not reply.ok
            down = await until(
                lambda: supervisor.health().workers[0] if supervisor.workers[0].returncode is not None else None
            )
            assert down.phase == "exited"
            assert down.restart_in is not None

            second = await until(lambda: replaced(supervisor, 0, first))
            assert first.exited_at is not None
            assert second.spawned_at - first.exited_at >= 0.4 * 0.95

            # A second crash right away waits twice as long.
            assert not (await supervisor.forward("crash", cluster=0, within=5))[0].ok
            third = await until(lambda: replaced(supervisor, 0, second))
            assert second.exited_at is not None
            assert third.spawned_at - second.exited_at >= 0.8 * 0.95

            health = supervisor.health()
            assert health.ready
            assert (health.workers[0].restarts, health.workers[0].last_exit) == (2, 6)
            assert supervisor.workers[1] is other
            assert health.workers[1].restarts == 0
            assert "restarted 2x, last exit 6" in supervisor.status()[-2]
            assert b'"ready":true' in msgspec.json.encode(supervisor.health())
        assert lab.overlaps() == []

    run(main())


def test_crashes_and_hangs_while_starting_are_restarted(lab: Lab) -> None:
    lab.fault("boot-0", "identify-1", "hang-identify-2")

    async def main() -> None:
        supervisor = lab.supervisor(4, 4, restart_delay=0.2, ready_timeout=3)
        await supervisor.start()
        assert [worker.phase for _, worker in sorted(supervisor.workers.items())][3] == "ready"
        async with watching(supervisor):
            _ = await until(lambda: True if supervisor.health().ready else None, within=60)
            health = supervisor.health()
            assert [worker.restarts for worker in health.workers] == [1, 1, 1, 0]
            assert health.workers[0].last_exit == 3
            assert health.workers[1].last_exit == 4
            assert health.workers[2].last_exit not in {None, 0}  # killed for hanging
        assert lab.overlaps() == []

    run(main())


def test_start_fails_only_when_nothing_comes_up(lab: Lab) -> None:
    lab.fault("boot-0", "identify-1")

    async def main() -> None:
        supervisor = lab.supervisor(2, 2)
        with pytest.raises(supervisor_module.WorkerError, match="no cluster started"):
            await supervisor.start()
        await supervisor.stop()

    run(main())


def test_rolling_restart_survives_old_workers_crashing_or_hanging_mid_handoff(lab: Lab) -> None:
    lab.fault("freeze-0", "hang-freeze-1")

    async def main() -> None:
        supervisor = lab.supervisor(3, 3, handoff_timeout=2)
        await supervisor.start()
        old = dict(supervisor.workers)
        try:
            assert await supervisor.rolling_restart()
            assert {worker.generation for worker in supervisor.workers.values()} == {2}
            assert supervisor.health().ready
            assert old[0].returncode == 5
            assert old[1].returncode not in {None, 0}  # killed when it never froze
            assert old[2].returncode == 0
            # Neither failed handover leaves a snapshot behind; the good one was consumed.
            assert list(lab.handoff.iterdir()) == []
        finally:
            await supervisor.stop()
        assert lab.overlaps() == []

    run(main())


def test_new_worker_dying_mid_handoff_stops_the_rollout_and_is_restarted(lab: Lab) -> None:
    lab.fault("identify-0-2")

    async def main() -> None:
        supervisor = lab.supervisor(2, 2, restart_delay=0.2)
        await supervisor.start()
        async with watching(supervisor):
            assert not await supervisor.rolling_restart()
            # Cluster 1 was never reached and keeps the old code.
            assert supervisor.workers[1].generation == 1
            dead = supervisor.workers[0]
            new = await until(lambda: replaced(supervisor, 0, dead))
            assert new.generation == 2
            assert supervisor.health().workers[0].restarts == 1
        assert lab.overlaps() == []

    run(main())


def test_reshard_never_dispatches_both_generations_at_once(lab: Lab) -> None:
    async def main() -> None:
        supervisor = lab.supervisor(2, 2)
        await supervisor.start()
        try:
            assert await supervisor.reshard(4, 2)
            assert supervisor.shard_count == 4
            assert supervisor.health().ready
        finally:
            await supervisor.stop()
        lines = lab.lines()
        assert lab.overlaps() == []
        last_old_off = max(index for index, line in enumerate(lines) if line[0] == "off" and line[4] == "2")
        first_new_on = min(index for index, line in enumerate(lines) if line[0] == "on" and line[4] == "4")
        assert last_old_off < first_new_on

    run(main())


def test_stop_drains_every_worker_even_mid_reshard(lab: Lab) -> None:
    lab.fault("hang-identify-0-2")

    async def main() -> None:
        supervisor = lab.supervisor(2, 2)
        await supervisor.start()
        resharding = asyncio.create_task(supervisor.reshard(4, 2))
        _ = await until(
            lambda: True if [worker.phase for worker in supervisor.health().resharding][:1] == ["connecting"] else None
        )
        started = time.monotonic()
        await supervisor.stop()
        assert time.monotonic() - started < 20
        assert not await resharding
        assert not supervisor.workers

    run(main())
    lines = lab.lines()
    pids = {line[3] for line in lines}
    assert len(pids) == 3
    for pid in pids:
        mine = [line[0] for line in lines if line[3] == pid]
        assert "close" in mine
        assert mine[-1] == "exit", mine
    assert all(line[-1] == "drop" for line in lines if line[0] == "close")


class Proxy:
    """Imitates a network partition while closed: both sockets stay up but no byte gets through."""

    def __init__(self, port: int) -> None:
        self.port: int = port
        self.open: asyncio.Event = asyncio.Event()
        self.open.set()
        self.server: asyncio.Server | None = None

    async def start(self) -> int:
        self.server = await asyncio.start_server(self._connect, "127.0.0.1", 0)
        port: int = self.server.sockets[0].getsockname()[1]  # pyright: ignore[reportAny]
        return port

    async def _connect(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        up_reader, up_writer = await asyncio.open_connection("127.0.0.1", self.port)
        _ = await asyncio.gather(self._pump(reader, up_writer), self._pump(up_reader, writer))

    async def _pump(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        with contextlib.suppress(ConnectionError):
            while True:
                _ = await self.open.wait()
                data = await reader.read(65536)
                if not data:
                    break
                _ = await self.open.wait()
                writer.write(data)
                await writer.drain()
        writer.close()


def test_partition_from_a_node_moves_its_cluster_once_and_heals(
    lab: Lab, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(supervisor_module, "_LINK_TIMEOUT", 1.5)
    monkeypatch.setattr(supervisor_module, "_HEARTBEAT", 0.3)
    monkeypatch.setattr(node_module, "_LINK_TIMEOUT", 1.5)
    monkeypatch.setattr(link_module, "_HANDSHAKE_TIMEOUT", 1.0)
    command = [sys.executable, str(WORKER)]

    async def main() -> None:
        supervisor = Supervisor(
            command,
            clusters=2,
            shard_count=2,
            env=lab.env,
            handoff_dir=lab.handoff,
            secret=SECRET,
            local_capacity=0,
            node_grace=3.0,
            restart_delay=0.1,
        )
        _, port = await supervisor.listen("127.0.0.1", 0)
        proxy = Proxy(port)
        proxied = await proxy.start()

        def agent(name: str, capacity: int, via: int) -> NodeAgent:
            return NodeAgent(
                "127.0.0.1",
                via,
                SECRET,
                command,
                name=name,
                capacity=capacity,
                mesh=MeshSettings(secret=b"", host="127.0.0.1"),
                handoff_dir=tmp_path / name,
                env=lab.env,
                close_grace=1.0,
            )

        agents = {"east": agent("east", 2, port), "west": agent("west", 1, proxied)}
        runs = {name: asyncio.create_task(node_agent.run()) for name, node_agent in agents.items()}
        try:
            await supervisor.start()
            lost = next(cluster_id for cluster_id, worker in supervisor.workers.items() if worker.node == "west")
            old = supervisor.workers[lost]
            async with watching(supervisor):
                proxy.open.clear()
                moved = await until(lambda: replaced(supervisor, lost, old), within=30)
                assert moved.node == "east"
                assert old.lost_at is not None
                # The replacement waited out the grace period after the node was lost.
                assert moved.spawned_at - old.lost_at >= 3.0 * 0.95

                async def answered() -> Reply | None:
                    reply = (await supervisor.forward("ask", [str(lost)], cluster=1 - lost, within=5))[1 - lost]
                    return reply if reply.ok else None

                async with asyncio.timeout(20):
                    while await answered() is None:  # noqa: ASYNC110 - polls another cluster over the mesh
                        await asyncio.sleep(0.2)

                proxy.open.set()
                _ = await until(
                    lambda: True if (west := supervisor.nodes.get("west")) is not None and west.alive else None
                )
                assert any(line.startswith("node west: capacity 1, up") for line in supervisor.status())
        finally:
            await supervisor.stop()
            for name, node_agent in agents.items():
                node_agent.stop()
                _ = runs[name].cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await runs[name]
                await node_agent.release_workers()
            if proxy.server is not None:
                proxy.server.close()
        assert lab.overlaps() == []

    run(main())


STOP_SIGNALS = ["ctrl-break"] if sys.platform == "win32" else ["sigterm", "sigint-to-group"]


def _send_stop(process: subprocess.Popen[bytes], how: str) -> None:
    if sys.platform == "win32":
        os.kill(process.pid, signal.CTRL_BREAK_EVENT)
    elif how == "sigterm":
        process.send_signal(signal.SIGTERM)
    else:
        # What a terminal's Ctrl+C does: the whole foreground group gets SIGINT.
        os.killpg(process.pid, signal.SIGINT)


@pytest.mark.parametrize("how", STOP_SIGNALS)
def test_signal_drains_workers_and_leaves_no_orphans(how: str, tmp_path: Path) -> None:
    lab = Lab(tmp_path)
    command = [
        sys.executable, "-m", "luna.cluster", "--clusters", "2", "--shards", "2", "--max-concurrency", "1",
        "--", sys.executable, str(WORKER),
    ]  # fmt: skip
    env = {name: value for name, value in lab.env.items() if name != "DISCORD_TOKEN"}
    with (tmp_path / "supervisor.log").open("wb") as log:
        if sys.platform == "win32":
            process = subprocess.Popen(  # noqa: S603 - our own interpreter and module
                command,
                stdin=subprocess.PIPE,
                stdout=subprocess.DEVNULL,
                stderr=log,
                env=env,
                creationflags=subprocess.CREATE_NEW_PROCESS_GROUP,
            )
        else:
            process = subprocess.Popen(  # noqa: S603 - our own interpreter and module
                command, stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, stderr=log, env=env, start_new_session=True
            )
        try:
            # Stops while the second cluster is still starting, which covers a stop that lands mid-start.
            deadline = time.monotonic() + 60
            while sum(line[0] == "on" for line in lab.lines()) < 1:
                assert process.poll() is None, (tmp_path / "supervisor.log").read_text()
                assert time.monotonic() < deadline
                time.sleep(0.1)
            _send_stop(process, how)
            code = process.wait(60)
        finally:
            if process.poll() is None:
                process.kill()
            assert process.stdin is not None
            process.stdin.close()

    assert code == 0, (tmp_path / "supervisor.log").read_text()
    lines = lab.lines()
    pids = {int(line[3]) for line in lines}
    assert pids

    for pid in pids:
        mine = [line for line in lines if int(line[3]) == pid]
        assert ["close", "drop"] in [line[:1] + line[-1:] for line in mine], mine
        assert mine[-1][0] == "exit", mine
        assert not alive(pid)


def test_rest_budget_covers_one_extra_worker_during_a_rolling_restart(lab: Lab) -> None:
    supervisor = lab.supervisor(clusters=6, shard_count=12)
    spec = supervisor_module.ClusterSpec(cluster_id=0, shard_ids=(0, 1), shard_count=12)
    node = next(iter(supervisor.nodes.values()))

    assert supervisor._env(spec, 1, node, None)["LUNA_CLUSTER_COUNT"] == "7"  # pyright: ignore[reportPrivateUsage]
    assert supervisor._env(spec, 1, node, 18)["LUNA_CLUSTER_COUNT"] == "18"  # pyright: ignore[reportPrivateUsage]
