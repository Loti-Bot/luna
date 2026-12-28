"""Per-event decode cost of the gateway models, without the gateway.

uv run python bench/micro/decode.py
"""

from __future__ import annotations

import sys
import timeit
from collections.abc import Callable
from pathlib import Path

import msgspec

sys.path.insert(0, str(Path(__file__).resolve().parent))

from _payloads import message_create, noise  # pyright: ignore[reportImplicitRelativeImport] - bench scripts are not a package

from luna.events import DISPATCH_EVENTS, MessageCreate

REPEAT = 7


def best_ns(operation: Callable[[], object], ops: int, number: int) -> float:
    """Best of REPEAT runs, in nanoseconds per operation: the minimum is the least noisy estimate."""
    return min(timeit.repeat(operation, number=number, repeat=REPEAT)) / (ops * number) * 1e9


def main() -> None:
    messages = message_create()
    decoder = msgspec.json.Decoder(MessageCreate, strict=False)
    raw = msgspec.json.Decoder(object)

    def decode_messages() -> None:
        for message in messages:
            _ = decoder.decode(message)

    def decode_messages_untyped() -> None:
        for message in messages:
            _ = raw.decode(message)

    by_name = {name: msgspec.json.Decoder(cls, strict=False) for name, cls in DISPATCH_EVENTS.items()}
    mixed = [(by_name[name], data) for name, data in noise() if name in by_name]

    def decode_noise() -> None:
        for event_decoder, data in mixed:
            _ = event_decoder.decode(data)

    rows = [
        ("MESSAGE_CREATE -> MessageCreate", best_ns(decode_messages, len(messages), 200)),
        ("MESSAGE_CREATE -> dict (floor)", best_ns(decode_messages_untyped, len(messages), 200)),
        ("TYPING_START/REACTION_ADD", best_ns(decode_noise, len(mixed), 200)),
    ]
    for name, ns in rows:
        _ = sys.stdout.write(f"{name:34} {ns:8.0f} ns/event\n")


if __name__ == "__main__":
    main()
