"""Gateway payloads shaped like the ones bench/gen.py replays, encoded once for the micro benchmarks."""

from __future__ import annotations

import json
import random
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import gen  # pyright: ignore[reportImplicitRelativeImport] - bench/gen.py is a script, not a package

_GUILD = gen.Guild(0, members=200, channels=10, roles=8)


def _encode(payload: object) -> bytes:
    return json.dumps(payload, separators=(",", ":")).encode()


def message_create(count: int = 256) -> list[bytes]:
    rng = random.Random(1)
    return [_encode(gen.message(_GUILD, rng.choice(gen.CHAT), rng)) for _ in range(count)]


def noise(count: int = 256) -> list[tuple[str, bytes]]:
    rng = random.Random(2)
    events: list[tuple[str, bytes]] = []
    for index in range(count):
        name, payload = gen.noise(_GUILD, index, rng)
        events.append((name, _encode(payload)))
    return events
