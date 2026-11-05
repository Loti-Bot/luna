from __future__ import annotations

import asyncio
import contextlib
import shutil
import ssl
import subprocess
import sys
from collections.abc import AsyncGenerator, Awaitable, Callable
from dataclasses import replace
from pathlib import Path

import msgspec
import pytest

from luna._native import shard_for_guild
from luna.cluster import ClusterClient, ClusterMessage, MeshSettings, NodeAgent, Supervisor, peers_from
from luna.cluster import supervisor as supervisor_module
from luna.cluster.link import LinkError, NodeHello, accept_link, mesh_secret, open_link
from luna.cluster.node import client_tls
from luna.cluster.protocol import Booted, Peer, Peers, decode_supervisor, decode_worker, encode
from luna.errors import ClusterRequestError, ClusterTimeout

SECRET = b"a shared secret for the tests"
WORKER = Path(__file__).with_name("cluster_worker.py")


class Info(msgspec.Struct):
    cluster: int
    guilds: list[int]


def run[T](coro: Awaitable[T]) -> T:
    async def main() -> T:
        return await coro

    return asyncio.run(main())


def client(cluster_id: int, shards: tuple[list[int], int], *, mesh: bool = True) -> ClusterClient:
    settings = MeshSettings(secret=mesh_secret(SECRET)) if mesh else None
    return ClusterClient(lambda: shards, cluster_id=cluster_id, settings=settings)


@contextlib.asynccontextmanager
async def mesh_pair() -> AsyncGenerator[tuple[ClusterClient, ClusterClient]]:
    a, b = client(0, ([0, 1], 4)), client(1, ([2, 3], 4))
    await a.start()
    await b.start()
    assert a.address is not None
    assert b.address is not None
    table = peers_from([(0, a.address, [0, 1]), (1, b.address, [2, 3])], 4)
    a.set_peers(table)
    b.set_peers(table)
    try:
        yield a, b
    finally:
        await a.close()
        await b.close()


def serve_info(c: ClusterClient) -> None:
    @c.handler("info")
    async def info(message: ClusterMessage) -> Info:
        return Info(c.id, message.decode(list[int]))

    @c.handler("boom")
    async def boom(message: ClusterMessage) -> None:
        del message
        msg = "handler exploded"
        raise RuntimeError(msg)

    @c.handler("slow")
    async def slow(message: ClusterMessage) -> None:
        del message
        await asyncio.sleep(5)


def test_standalone_bot_is_a_single_cluster() -> None:
    async def main() -> None:
        c = client(0, ([0, 1], 2), mesh=False)
        serve_info(c)
        got = await c.request(0, "info", [7], type=Info)
        assert got == Info(0, [7])
        assert c.clusters == [0]
        assert c.cluster_for_guild(123 << 22) == 0
        assert await c.broadcast("info", [1], type=Info) == {0: Info(0, [1])}
        with pytest.raises(ClusterRequestError, match="handler exploded"):
            _ = await c.request(0, "boom")
        with pytest.raises(ClusterRequestError, match="no handler"):
            _ = await c.request(0, "missing")
        with pytest.raises(ClusterRequestError, match="no mesh"):
            _ = await c.request(3, "info")
        with pytest.raises(ClusterTimeout):
            _ = await c.request(0, "slow", within=0.05)
        await c.close()

    run(main())


def test_requests_broadcasts_and_routing_over_the_mesh() -> None:
    async def main() -> None:
        async with mesh_pair() as (a, b):
            serve_info(a)
            serve_info(b)
            assert await a.request(1, "info", [1, 2], type=Info) == Info(1, [1, 2])
            assert await b.request(0, "info", [], type=Info) == Info(0, [])
            assert await a.request(0, "info", [5], type=Info) == Info(0, [5])

            # Pipelined: many requests in flight on one link at once.
            replies = await asyncio.gather(*(a.request(1, "info", [i], type=Info) for i in range(300)))
            assert [r.guilds for r in replies] == [[i] for i in range(300)]

            everyone = await a.broadcast("info", [9], type=Info)
            assert everyone == {0: Info(0, [9]), 1: Info(1, [9])}
            others = await a.broadcast("info", [9], type=Info, include_self=False)
            assert list(others) == [1]

            failed = await a.broadcast("boom")
            assert all(isinstance(v, ClusterRequestError) and "exploded" in v.text for v in failed.values())

            with pytest.raises(ClusterTimeout):
                _ = await a.request(1, "slow", within=0.1)

            guild = next(g << 22 for g in range(100) if shard_for_guild(g << 22, 4) == 3)
            assert a.cluster_for_guild(guild) == 1
            assert await a.request_guild(guild, "info", [], type=Info) == Info(1, [])

    run(main())


def test_messages_and_publish() -> None:
    async def main() -> None:
        async with mesh_pair() as (a, b):
            seen: list[tuple[int, int]] = []
            done = asyncio.Event()
            for c in (a, b):

                async def note(message: ClusterMessage, c: ClusterClient = c) -> None:
                    seen.append((c.id, message.decode(int)))
                    if len(seen) == 3:
                        done.set()

                c.add_handler("note", note)
            await a.send(1, "note", 1)
            assert await a.publish("note", 2) == []
            async with asyncio.timeout(5):
                _ = await done.wait()
            assert sorted(seen) == [(0, 2), (1, 1), (1, 2)]

    run(main())


def test_unreachable_peer_and_wrong_secret() -> None:
    async def main() -> None:
        a = client(0, ([0], 2))
        await a.start()
        intruder = ClusterClient(lambda: ([1], 2), cluster_id=1, settings=MeshSettings(secret=b"x" * 32))
        await intruder.start()
        assert a.address is not None
        assert intruder.address is not None
        table = peers_from([(0, a.address, [0]), (1, intruder.address, [1])], 2)
        a.set_peers(table)
        intruder.set_peers(table)
        with pytest.raises(ClusterRequestError, match="unreachable"):
            _ = await intruder.request(0, "info", within=5)
        a.set_peers(peers_from([(0, a.address, [0]), (1, "127.0.0.1:9", [1])], 2))
        with pytest.raises(ClusterRequestError) as caught:
            _ = await a.request(1, "info", within=5)
        assert caught.value.cluster == 1
        await a.close()
        await intruder.close()

    run(main())


def test_protocol_carries_mesh_fields() -> None:
    assert decode_worker(encode(Booted(1, mesh="10.0.0.5:7500"))) == Booted(1, mesh="10.0.0.5:7500")
    assert decode_worker(b'{"type": "booted", "pid": 3}') == Booted(3)
    table = Peers(4, [Peer(0, "a:1", [0, 1]), Peer(1, "b:2", [2, 3])])
    assert decode_supervisor(encode(table)) == table


def test_control_link_authenticates_both_ways() -> None:
    async def main() -> None:
        accepted: list[str] = []

        async def on_connect(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            try:
                link = await accept_link(reader, writer, SECRET)
            except LinkError as e:
                accepted.append(f"refused: {e}")
                writer.close()
                return
            hello = await link.recv(5)
            accepted.append(repr(hello))
            await link.close()

        server = await asyncio.start_server(on_connect, "127.0.0.1", 0)
        port: int = server.sockets[0].getsockname()[1]  # pyright: ignore[reportAny]
        link = await open_link("127.0.0.1", port, SECRET)
        link.send(NodeHello("n1", 2))
        await link.drain()
        assert await link.recv(5) is None
        with pytest.raises(LinkError, match="cluster secret"):
            _ = await open_link("127.0.0.1", port, b"the wrong secret, also long")
        await asyncio.sleep(0.1)
        server.close()
        assert accepted[0] == repr(NodeHello("n1", 2))
        assert accepted[1].startswith("refused")

    run(main())


async def _until[T](check: Callable[[], Awaitable[T | None]], within: float = 30) -> T:
    async with asyncio.timeout(within):
        while (value := await check()) is None:  # noqa: ASYNC110 - polls the supervisor's state from outside
            await asyncio.sleep(0.2)
        return value


def test_clusters_across_nodes_talk_and_fail_over(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(supervisor_module, "_IDENTIFY_GAP", 0)
    command = [sys.executable, str(WORKER)]

    async def main() -> None:
        sup = Supervisor(
            command, clusters=2, shard_count=4, secret=SECRET, local_capacity=0, node_grace=0.2, handoff_dir=tmp_path
        )
        _, port = await sup.listen("127.0.0.1", 0)
        agents = {
            name: NodeAgent(
                "127.0.0.1",
                port,
                SECRET,
                command,
                name=name,
                capacity=1,
                mesh=MeshSettings(secret=b"", host="127.0.0.1"),
                handoff_dir=tmp_path / name,
            )
            for name in ("east", "west")
        }
        runs = {name: asyncio.create_task(agent.run()) for name, agent in agents.items()}
        watcher: asyncio.Task[None] | None = None
        try:
            async with asyncio.timeout(60):
                await sup.start()
            # One cluster per host, as capacity dictates.
            assert sorted(w.node for w in sup.workers.values()) == ["east", "west"]

            # Cluster 0 reaches cluster 1 directly over the mesh, on the other "host".
            reply = (await sup.forward("ask", ["1"], cluster=0))[0]
            assert reply.ok, reply.text
            assert reply.text.startswith("[1, '1',"), reply.text
            census = (await sup.forward("census", cluster=1))[1]
            assert census.ok, census.text
            assert census.text == "[0, 1]"

            # Rolling restart keeps each cluster on its host and the mesh follows the new ports.
            assert await sup.rolling_restart()
            assert sorted(w.node for w in sup.workers.values()) == ["east", "west"]
            reply = (await sup.forward("ask", ["0"], cluster=1))[1]
            assert reply.ok, reply.text
            assert reply.text.startswith("[0, '2',"), reply.text

            # Lose a host: its cluster moves to the remaining one and the mesh is rewired.
            watcher = asyncio.create_task(sup.watch())
            lost = next(cid for cid, w in sup.workers.items() if w.node == "west")
            agents["west"].stop()
            _ = runs["west"].cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await runs["west"]
            await agents["west"].release_workers()

            async def moved() -> bool | None:
                w = sup.workers[lost]
                return True if w.node == "east" and w.returncode is None and w.mesh is not None else None

            _ = await _until(moved)
            survivor = 1 - lost

            async def answered() -> str | None:
                r = (await sup.forward("ask", [str(lost)], cluster=survivor, within=10))[survivor]
                return r.text if r.ok else None

            text = await _until(answered)
            assert text.startswith(f"[{lost},"), text
            assert any("node east" in line for line in sup.status())
        finally:
            if watcher is not None:
                _ = watcher.cancel()
            await sup.stop()
            for name, agent in agents.items():
                agent.stop()
                _ = runs[name].cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await runs[name]
                await agent.release_workers()

    run(main())


def _openssl(*args: str) -> None:
    exe = shutil.which("openssl")
    assert exe is not None
    _ = subprocess.run([exe, *args], check=True, capture_output=True)  # noqa: S603


def _issue(directory: Path, name: str) -> tuple[Path, Path, Path]:
    """A CA and a certificate for 127.0.0.1, made the way examples/mesh/deploy.py's servers do."""
    directory.mkdir()
    ca, ca_key = directory / "ca.pem", directory / "ca.key"
    host, host_key, csr, ext = directory / "host.pem", directory / "host.key", directory / "host.csr", directory / "ext"
    curve = ["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1", "-nodes"]
    ca_ext = ["-addext", "basicConstraints=critical,CA:TRUE", "-addext", "keyUsage=critical,keyCertSign,cRLSign"]
    subject = ["-subj", f"/CN={name}"]
    _openssl("req", "-x509", *curve, "-keyout", str(ca_key), "-out", str(ca), "-days", "1", *subject, *ca_ext)
    _openssl("req", "-new", *curve, "-keyout", str(host_key), "-out", str(csr), "-subj", "/CN=127.0.0.1")
    # The same extensions deploy.py's bootstrap writes to /etc/luna/host.ext.
    _ = ext.write_text(
        "subjectAltName=IP:127.0.0.1\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=serverAuth,clientAuth\nsubjectKeyIdentifier=hash\nauthorityKeyIdentifier=keyid\n"
    )
    _openssl(
        "x509", "-req", "-in", str(csr), "-CA", str(ca), "-CAkey", str(ca_key), "-CAcreateserial",
        "-out", str(host), "-days", "1", "-extfile", str(ext),
    )  # fmt: skip
    return ca, host, host_key


@pytest.mark.skipif(shutil.which("openssl") is None, reason="needs openssl")
def test_tls_mesh_and_link_with_ip_certificates(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(supervisor_module, "_IDENTIFY_GAP", 0)
    ca, cert, key = _issue(tmp_path / "pki", "fleet-ca")
    other_ca, _, _ = _issue(tmp_path / "other", "someone-else")
    tls = MeshSettings(secret=b"", host="127.0.0.1", tls_cert=cert, tls_key=key, tls_ca=ca)

    async def main() -> None:
        # Mesh over TLS between two clients, plus one that trusts a different CA.
        a = ClusterClient(lambda: ([0], 2), cluster_id=0, settings=replace(tls, secret=mesh_secret(SECRET)))
        b = ClusterClient(lambda: ([1], 2), cluster_id=1, settings=replace(tls, secret=mesh_secret(SECRET)))
        stranger = ClusterClient(
            lambda: ([1], 2), cluster_id=1, settings=replace(tls, secret=mesh_secret(SECRET), tls_ca=other_ca)
        )
        for c in (a, b, stranger):
            await c.start()
            serve_info(c)
        assert a.address is not None
        assert b.address is not None
        table = peers_from([(0, a.address, [0]), (1, b.address, [1])], 2)
        for c in (a, b, stranger):
            c.set_peers(table)
        assert await b.request(0, "info", [3], type=Info) == Info(0, [3])
        with pytest.raises(ClusterRequestError, match="unreachable"):
            _ = await stranger.request(0, "info", within=5)
        for c in (a, b, stranger):
            await c.close()

        # Supervisor link over TLS, verified by IP address, driving a TLS-meshed worker.
        server = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
        server.load_cert_chain(cert, key)
        sup = Supervisor(
            [sys.executable, str(WORKER)], clusters=1, shard_count=1, secret=SECRET, local_capacity=0,
            handoff_dir=tmp_path / "handoff",
        )  # fmt: skip
        _, port = await sup.listen("127.0.0.1", 0, ssl=server)
        agent = NodeAgent(
            "127.0.0.1", port, SECRET, [sys.executable, str(WORKER)], name="tls", capacity=1, mesh=tls,
            ssl=client_tls(str(ca), None, None), handoff_dir=tmp_path / "node",
        )  # fmt: skip
        running = asyncio.create_task(agent.run())
        try:
            async with asyncio.timeout(60):
                await sup.start()
            reply = (await sup.forward("whoami", cluster=0))[0]
            assert reply.ok, reply.text
            assert reply.text.startswith("[0, '1',"), reply.text
            # A node that trusts another CA never gets in.
            with pytest.raises(ssl.SSLError):
                _ = await open_link("127.0.0.1", port, SECRET, ssl=client_tls(str(other_ca), None, None))
        finally:
            await sup.stop()
            agent.stop()
            _ = running.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await running
            await agent.release_workers()

    run(main())
