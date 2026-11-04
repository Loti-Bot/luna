"""A worker for the multi-host tests: speaks the real supervisor protocol and mesh, never Discord.

Operator commands: ``whoami`` answers this cluster's id and generation; ``ask N`` asks cluster N
over the mesh; ``census`` broadcasts to every cluster.
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import Sequence
from pathlib import Path
from typing import cast

from luna._native import Cache, SessionState, ShardManager
from luna.cache import CachePolicy
from luna.cluster import ClusterClient, ClusterMessage, MeshSettings, run_worker


class _Shard:
    status: str = "ready"

    def __init__(self, shard_id: int) -> None:
        self.shard_id: int = shard_id


class _Shards:
    def __init__(self, ids: list[int]) -> None:
        self._ids: list[int] = ids

    def shards(self) -> list[_Shard]:
        return [_Shard(i) for i in self._ids]


class FakeBot:
    def __init__(self) -> None:
        self._ids: list[int] = [int(i) for i in os.environ["LUNA_SHARD_IDS"].split(",")]
        self._count: int = int(os.environ["LUNA_SHARD_COUNT"])
        self.generation: str = os.environ["LUNA_GENERATION"]
        self._cache: Cache = Cache(CachePolicy().to_native())
        self._cluster: ClusterClient = ClusterClient(lambda: (self._ids, self._count), settings=MeshSettings.from_env())
        self._closed: bool = False

        @self._cluster.handler("whoami")
        async def whoami(message: ClusterMessage) -> list[object]:
            del message
            return [self._cluster.id, self.generation, os.environ.get("LUNA_HOST_CLUSTER_COUNT")]

    @property
    def cache(self) -> Cache:
        return self._cache

    @property
    def shards(self) -> ShardManager:
        return cast("ShardManager", cast("object", _Shards(self._ids)))

    @property
    def snapshot_key(self) -> bytes | None:
        return None

    @property
    def cluster(self) -> ClusterClient:
        return self._cluster

    async def prepare(self) -> None:
        await self._cluster.start()

    async def connect(self, sessions: Sequence[SessionState] | None = None, *, dispatch: bool = True) -> None:
        del sessions, dispatch

    async def handoff(self, snapshot_path: Path | None = None) -> list[SessionState]:
        if snapshot_path is not None:
            _ = await asyncio.to_thread(snapshot_path.write_bytes, b"not a snapshot")
        return []

    async def close(self, *, keep_sessions: bool | None = None) -> None:
        del keep_sessions
        await self._cluster.close()

    def set_dispatch(self, enabled: bool) -> None:
        del enabled

    async def on_supervisor_command(self, name: str, args: Sequence[str]) -> str:
        match name, list(args):
            case "whoami", []:
                return repr(await self._cluster.request(self._cluster.id, "whoami"))
            case "ask", [target]:
                return repr(await self._cluster.request(int(target), "whoami", within=5))
            case "census", []:
                replies = await self._cluster.broadcast("whoami", within=5)
                return repr(sorted(k for k, v in replies.items() if isinstance(v, list)))
            case _:
                msg = f"unknown command {name!r}"
                raise ValueError(msg)


if __name__ == "__main__":
    asyncio.run(run_worker(FakeBot()))
