# ruff: noqa: INP001, SLF001
# pyright: reportPrivateUsage=false
# Drives Bot internals directly: the point is to time _on_dispatch without a gateway.
"""Python-side cost of one gateway dispatch: decode, listener fan-out, prefix check, tasks.

Feeds Bot._on_dispatch the events the Rust core would hand it and lets every spawned task run
to completion, in batches like the real dispatch loop. Nothing touches the network.

uv run python bench/micro/dispatch.py
"""

from __future__ import annotations

import asyncio
import sys
import time
from dataclasses import dataclass
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _payloads import message_create, noise  # pyright: ignore[reportImplicitRelativeImport] - bench scripts are not a package

from luna import Bot, Context
from luna.events import MessageCreate, MessageReactionAdd, TypingStart

BATCH = 512
ROUNDS = 40
REPEAT = 5


@dataclass(frozen=True, slots=True)
class FakeEvent:
    """Duck-types luna._native.GatewayEvent."""

    name: str
    data: bytes
    shard_id: int = 0
    is_dispatch: bool = True


async def _noop(_: object) -> None:
    return None


def make_bot(*, listen: bool, prefix: str | None) -> Bot:
    bot = Bot("bench-token", prefix=prefix, sync_commands=False)
    if listen:
        _ = bot.listen(MessageCreate)(_noop)
        _ = bot.listen(TypingStart)(_noop)
        _ = bot.listen(MessageReactionAdd)(_noop)

    @bot.command()
    async def ping(_: Context[Bot]) -> None:
        return None

    return bot


async def run(bot: Bot, events: list[FakeEvent]) -> float:
    """Best nanoseconds per event over REPEAT runs of ROUNDS batches."""
    best = float("inf")
    batches = [events[i : i + BATCH] for i in range(0, len(events), BATCH)]
    for _ in range(REPEAT):
        start = time.perf_counter()
        for _r in range(ROUNDS):
            for batch in batches:
                for ev in batch:
                    await bot._on_dispatch(ev)  # pyright: ignore[reportArgumentType]
                # The real loop awaits the next batch here, which lets spawned handlers run.
                await asyncio.sleep(0)
        while bot._tasks:
            _ = await asyncio.wait(bot._tasks)
        elapsed = time.perf_counter() - start
        best = min(best, elapsed / (ROUNDS * len(events)) * 1e9)
    return best


async def main() -> None:
    messages = [FakeEvent("MESSAGE_CREATE", m) for m in message_create(BATCH)]
    commands = [
        FakeEvent("MESSAGE_CREATE", m.replace(b'"content":"', b'"content":"!ping ', 1)) for m in message_create(BATCH)
    ]
    noisy = [FakeEvent(name, d) for name, d in noise(BATCH) if name != "PRESENCE_UPDATE"]
    cases = [
        ("messages, 1 listener, prefix '!'", make_bot(listen=True, prefix="!"), messages),
        ("messages, no listener, prefix '!'", make_bot(listen=False, prefix="!"), messages),
        ("!ping commands, prefix '!'", make_bot(listen=False, prefix="!"), commands),
        ("typing+reactions, 1 listener each", make_bot(listen=True, prefix=None), noisy),
    ]
    for name, bot, events in cases:
        ns = await run(bot, events)
        _ = sys.stdout.write(f"{name:36} {ns:8.0f} ns/event\n")


if __name__ == "__main__":
    asyncio.run(main())
