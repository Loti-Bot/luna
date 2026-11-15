from __future__ import annotations

import asyncio
import itertools
import os
import sys
from collections.abc import Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import ClassVar

import msgspec
import pytest

from luna import Bot, RestConfig
from luna.dev import DevMode, enable_dev_mode
from tests.fakes import FakeDiscord, Reply

_names = itertools.count()

EXTENSION = """
from luna.commands import Cog, listen, slash_command
from tests.test_dev_mode import Ping


class Greeter(Cog):
    @listen(Ping)
    async def on_ping(self, event) -> None:
        event.replies.append({reply!r})
{extra}

async def setup(bot) -> None:
    await bot.add_cog(Greeter())
"""

SLASH = """
    @slash_command(description="says hi")
    async def hello(self, ctx) -> None:
        pass
"""


@dataclass
class Ping:
    __event_name__: ClassVar[str] = "DEV_PING"
    replies: list[str] = field(default_factory=list[str])
    shard_id: int = 0


class Clock:
    now: float

    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def ext_dir(tmp_path: Path) -> Iterator[Path]:
    sys.path.insert(0, str(tmp_path))
    yield tmp_path
    sys.path.remove(str(tmp_path))


def write(path: Path, source: str) -> None:
    # A fixed future mtime per write makes every edit visible even on filesystems with
    # coarse timestamps, without sleeping in the test.
    _ = path.write_text(source, encoding="utf-8")
    stamp = path.stat().st_mtime_ns + next(_names) * 1_000_000_000 + 1_000_000_000
    os.utime(path, ns=(stamp, stamp))


def make_extension(ext_dir: Path, reply: str, *, slash: bool = False) -> tuple[str, Path]:
    name = f"dev_ext_{next(_names)}"
    path = ext_dir / f"{name}.py"
    write(path, EXTENSION.format(reply=reply, extra=SLASH if slash else ""))
    return name, path


async def ping(bot: Bot) -> list[str]:
    event = Ping()
    await bot.dispatch(event)
    for _ in range(10):
        await asyncio.sleep(0)
    return event.replies


def test_edit_reloads_and_new_handler_runs(ext_dir: Path) -> None:
    async def main() -> None:
        bot = Bot("token")
        name, path = make_extension(ext_dir, "v1")
        await bot.load_extension(name)
        dev = DevMode(bot, debounce=0)
        assert await dev.check() == []
        assert await ping(bot) == ["v1"]

        write(path, EXTENSION.format(reply="v2", extra=""))
        assert await dev.check() == [name]
        assert await ping(bot) == ["v2"]
        assert dev.reloads == 1

    asyncio.run(main())


def test_syntax_error_keeps_previous_version(ext_dir: Path, caplog: pytest.LogCaptureFixture) -> None:
    async def main() -> None:
        bot = Bot("token")
        name, path = make_extension(ext_dir, "v1")
        await bot.load_extension(name)
        dev = DevMode(bot, debounce=0)
        _ = await dev.check()

        write(path, "def broken(:\n")
        assert await dev.check() == []
        assert dev.failures == 1
        assert name in bot.extensions
        assert await ping(bot) == ["v1"]

        # The next good save recovers without a restart.
        write(path, EXTENSION.format(reply="v3", extra=""))
        assert await dev.check() == [name]
        assert await ping(bot) == ["v3"]

    asyncio.run(main())
    assert "keeping the previous version" in caplog.text


def test_setup_error_removes_partial_state_and_restores(ext_dir: Path) -> None:
    async def main() -> None:
        bot = Bot("token")
        name, path = make_extension(ext_dir, "v1")
        await bot.load_extension(name)
        dev = DevMode(bot, debounce=0)
        _ = await dev.check()

        broken = EXTENSION.format(reply="v2", extra="") + "    raise RuntimeError('half done')\n"
        write(path, broken)
        assert await dev.check() == []
        assert list(bot.cogs) == ["Greeter"]
        assert await ping(bot) == ["v1"]

    asyncio.run(main())


def test_debounce_waits_for_edits_to_settle(ext_dir: Path) -> None:
    async def main() -> None:
        bot = Bot("token")
        name, path = make_extension(ext_dir, "v1")
        await bot.load_extension(name)
        clock = Clock()
        dev = DevMode(bot, debounce=1.0, clock=clock)
        _ = await dev.check()

        write(path, EXTENSION.format(reply="half", extra=""))
        assert await dev.check() == []
        clock.now = 0.8
        write(path, EXTENSION.format(reply="v2", extra=""))
        assert await dev.check() == []
        clock.now = 1.5
        assert await dev.check() == []
        clock.now = 1.8
        assert await dev.check() == [name]
        assert await ping(bot) == ["v2"]
        assert dev.reloads == 1

    asyncio.run(main())


def test_package_extension_reloads_submodules(ext_dir: Path) -> None:
    async def main() -> None:
        bot = Bot("token")
        name = f"dev_pkg_{next(_names)}"
        package = ext_dir / name
        package.mkdir()
        write(package / "reply.py", "TEXT = 'v1'\n")
        source = EXTENSION.replace("{reply!r}", "TEXT")
        source = f"from {name}.reply import TEXT\n" + source
        write(package / "__init__.py", source.format(extra=""))
        await bot.load_extension(name)
        dev = DevMode(bot, debounce=0)
        _ = await dev.check()

        write(package / "reply.py", "TEXT = 'v2'\n")
        assert await dev.check() == [name]
        assert await ping(bot) == ["v2"]

    asyncio.run(main())


def test_dev_guild_sync_only_after_command_changes(ext_dir: Path) -> None:
    def handler(method: str, path: str) -> Reply:
        del method, path
        return 200, {}, b"[]"

    async def main() -> None:
        async with FakeDiscord(handler) as discord:
            bot = Bot("token", rest=RestConfig(base_url=discord.base_url, max_retries=0))
            bot._application_id = 7  # pyright: ignore[reportPrivateUsage]
            name, path = make_extension(ext_dir, "v1")
            await bot.load_extension(name)
            dev = DevMode(bot, guild_id=42, debounce=0)

            # The first poll brings the guild in line; nothing is registered, and Discord has nothing.
            _ = await dev.check()
            listed = "/api/v10/applications/7/guilds/42/commands?with_localizations=true"
            assert [(m, p) for m, p, _ in discord.requests] == [("GET", listed)]

            write(path, EXTENSION.format(reply="v2", extra=""))
            assert await dev.check() == [name]
            assert len(discord.requests) == 1

            write(path, EXTENSION.format(reply="v3", extra=SLASH))
            assert await dev.check() == [name]
            methods = [(m, p) for m, p, _ in discord.requests[1:]]
            assert methods == [
                ("GET", "/api/v10/applications/7/guilds/42/commands?with_localizations=true"),
                ("PUT", "/api/v10/applications/7/guilds/42/commands"),
            ]
            uploaded = msgspec.json.decode(discord.bodies[-1], type=list[dict[str, object]])
            assert [c["name"] for c in uploaded] == ["hello"]
            assert all("/applications/7/commands" not in p for _, p, _ in discord.requests)

    asyncio.run(main())


def test_off_unless_asked(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("LUNA_DEV", raising=False)
    bot = Bot("token")
    assert enable_dev_mode(bot, guild_id=1) is None
    assert bot.sync_on_start

    monkeypatch.setenv("LUNA_DEV", "1")
    monkeypatch.setenv("LUNA_DEV_GUILD", "99")
    dev = enable_dev_mode(bot)
    assert dev is not None
    assert dev.guild_id == 99
    assert not bot.sync_on_start

    assert enable_dev_mode(Bot("token"), enabled=False) is None
