from __future__ import annotations

import asyncio
import os
import sys
import threading
from collections.abc import Callable, Generator
from contextlib import contextmanager
from pathlib import Path

import msgspec
import pytest

from luna import Bot
from luna.cli import main
from luna.cli.doctor import ApplicationFlags, offline_checks, online_checks, privileged_enabled, render
from luna.cli.env import TokenMissingError, load_env_file, read_token
from luna.cli.loader import BotLoadError, load_bot
from luna.cli.scaffold import ScaffoldError, project_name, scaffold
from luna.cli.sync import format_diff, plan
from luna.commands.app import ApplicationCommandPayload, build_payloads
from luna.runtime.config import RestConfig
from luna.runtime.intents import Intents
from tests.fakes import FakeDiscord, Reply

TOKEN = "MTIzNDU2Nzg5MDEyMzQ1Njc4.secret.do-not-print-me"  # noqa: S105 - fake
APP_ID = 10
GUILD_ID = 55
_ALL_CONTEXTS = [0, 1, 2]

type Handler = Callable[[str, str], Reply]


def _json(value: object) -> bytes:
    return msgspec.json.encode(value)


def _user() -> Reply:
    return 200, {}, b'{"id": "1", "username": "lunabot", "bot": true}'


def _application(flags: int = 0) -> Reply:
    return 200, {}, _json({"id": str(APP_ID), "name": "Luna Test", "flags": flags})


def _gateway(*, shards: int = 2, remaining: int = 1000) -> Reply:
    limit = {"total": 1000, "remaining": remaining, "reset_after": 3_600_000, "max_concurrency": 1}
    return 200, {}, _json({"url": "wss://gateway.discord.gg", "shards": shards, "session_start_limit": limit})


def _discord(*, flags: int = 0, remaining: int = 1000, commands: bytes = b"[]") -> Handler:
    fixed: dict[str, Reply] = {
        "/users/@me": _user(),
        "/applications/@me": _application(flags),
        "/gateway/bot": _gateway(remaining=remaining),
        f"/applications/{APP_ID}/commands": (200, {}, commands),
    }

    def handler(method: str, path: str) -> Reply:
        route = path.removeprefix("/api/v10").partition("?")[0]
        if method == "GET" and route in fixed:
            return fixed[route]
        # Guild scopes start empty, and every bulk overwrite succeeds.
        if (method == "GET" and route.endswith("/commands")) or method == "PUT":
            return 200, {}, b"[]"
        return 404, {}, b'{"message": "Unknown", "code": 0}'

    return handler


@contextmanager
def _threaded(handler: Handler) -> Generator[FakeDiscord]:
    """Serves FakeDiscord from its own loop, so code that calls asyncio.run() can reach it."""
    loop = asyncio.new_event_loop()
    fake = FakeDiscord(handler)
    ready = threading.Event()

    def serve() -> None:
        asyncio.set_event_loop(loop)
        _ = loop.run_until_complete(fake.__aenter__())
        ready.set()
        loop.run_forever()

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    assert ready.wait(5)
    try:
        yield fake
    finally:
        _ = loop.call_soon_threadsafe(loop.stop)
        thread.join(5)
        loop.close()


def test_env_file_does_not_override_the_shell(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    env = tmp_path / ".env"
    _ = env.write_text('# comment\nexport LUNA_T_A="quoted"\nLUNA_T_B=plain\nnot a pair\n', encoding="utf-8")
    monkeypatch.setenv("LUNA_T_B", "from shell")
    monkeypatch.delenv("LUNA_T_A", raising=False)
    try:
        assert load_env_file(env) == ["LUNA_T_A"]
        assert os.environ["LUNA_T_A"] == "quoted"
        assert os.environ["LUNA_T_B"] == "from shell"
    finally:
        _ = os.environ.pop("LUNA_T_A", None)


def test_read_token(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DISCORD_TOKEN", f"Bot {TOKEN}\n")
    assert read_token() == TOKEN
    path = tmp_path / "token"
    _ = path.write_text("  file-token \n", encoding="utf-8")
    assert read_token(path) == "file-token"
    monkeypatch.delenv("DISCORD_TOKEN")
    with pytest.raises(TokenMissingError, match="DISCORD_TOKEN"):
        _ = read_token()


_MODULE_HEADER = """import os
from luna import Bot, Context
from luna.commands import slash_command
from luna.runtime.config import RestConfig

"""


def _bot_module(tmp_path: Path, name: str, body: str) -> None:
    _ = (tmp_path / f"{name}.py").write_text(
        _MODULE_HEADER + body,
        encoding="utf-8",
    )


def test_load_bot_accepts_instances_and_factories(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "path", [str(tmp_path), *sys.path])
    _bot_module(
        tmp_path,
        "cli_loader_bot",
        """
bot = Bot("t")

def create_bot() -> Bot:
    return Bot("t", intents=None)

async def make() -> Bot:
    return bot

def wrong() -> int:
    return 1
""",
    )

    async def check() -> None:
        assert isinstance(await load_bot("cli_loader_bot"), Bot)  # defaults to create_bot
        assert await load_bot("cli_loader_bot:make") is await load_bot("cli_loader_bot:bot")
        assert isinstance(await load_bot(f"{tmp_path / 'cli_loader_bot.py'}:create_bot"), Bot)
        with pytest.raises(BotLoadError, match="returned int"):
            _ = await load_bot("cli_loader_bot:wrong")
        with pytest.raises(BotLoadError, match="has no missing"):
            _ = await load_bot("cli_loader_bot:missing")
        with pytest.raises(BotLoadError, match="no module named"):
            _ = await load_bot("cli_no_such_module")

    asyncio.run(check())


def test_new_scaffolds_a_project_that_loads(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    target = tmp_path / "My Cool Bot"
    assert main(["new", str(target), "--luna-path", str(tmp_path / "luna")]) == 0
    files = sorted(path.name for path in target.iterdir())
    assert files == [".env.example", ".gitignore", "bot.py", "pyproject.toml"]
    pyproject = (target / "pyproject.toml").read_text(encoding="utf-8")
    assert 'name = "my-cool-bot"' in pyproject
    assert "[tool.uv.sources]" in pyproject
    assert "$" not in pyproject
    assert ".env\n" in (target / ".gitignore").read_text(encoding="utf-8")

    monkeypatch.setenv("DISCORD_TOKEN", "t")
    monkeypatch.chdir(target)
    _ = sys.modules.pop("bot", None)

    async def check() -> None:
        bot = await load_bot("bot")
        assert type(bot).__name__ == "MyCoolBot"
        await bot.setup_hook()  # adds the cog, as prepare() would
        names = [payload.name for payload in build_payloads(bot.tree)[None]]
        assert names == ["ping"]
        assert [command.name for command in bot.tree.walk() if command.prefix and command.slash] == ["ping"]  # hybrid

    try:
        asyncio.run(check())
    finally:
        _ = sys.modules.pop("bot", None)


def test_new_refuses_a_non_empty_directory(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    _ = (tmp_path / "keep.txt").write_text("mine", encoding="utf-8")
    assert main(["new", str(tmp_path)]) == 1
    assert "not empty" in capsys.readouterr().err
    assert [path.name for path in tmp_path.iterdir()] == ["keep.txt"]
    with pytest.raises(ScaffoldError):
        _ = project_name(tmp_path / "123")
    with pytest.raises(ScaffoldError, match="valid project name"):
        _ = scaffold(tmp_path / "x", name="Bad Name")


def test_privileged_intents_from_application_flags() -> None:
    assert privileged_enabled(0) == Intents(0)
    assert privileged_enabled(ApplicationFlags.GATEWAY_MESSAGE_CONTENT_LIMITED) == Intents.MESSAGE_CONTENT
    every = ApplicationFlags.GATEWAY_PRESENCE | ApplicationFlags.GATEWAY_GUILD_MEMBERS_LIMITED
    every |= ApplicationFlags.GATEWAY_MESSAGE_CONTENT
    assert privileged_enabled(every) == Intents.privileged()


def test_offline_checks_pass_here() -> None:
    checks = {check.name: check for check in offline_checks()}
    assert checks["python"].status == "ok"
    assert checks["msgspec"].status == "ok"
    assert checks["native"].status in {"ok", "warn"}
    assert "build" in checks["native"].detail
    assert all(line.startswith("[") for line in render(list(checks.values())))


def test_online_checks() -> None:
    async def check() -> None:
        async with FakeDiscord(_discord(flags=ApplicationFlags.GATEWAY_GUILD_MEMBERS)) as fake:
            checks = await online_checks(
                TOKEN, requested=Intents.default() | Intents.GUILD_MEMBERS, base_url=fake.base_url
            )
            assert [result.status for result in checks] == ["ok"] * 6
            assert "lunabot" in checks[0].detail
            assert [path for _, path, _ in fake.requests] == [
                "/api/v10/users/@me",
                "/api/v10/applications/@me",
                "/api/v10/gateway/bot",
            ]

            missing = await online_checks(
                TOKEN, requested=Intents.default() | Intents.MESSAGE_CONTENT, base_url=fake.base_url
            )
            failed = [result for result in missing if result.status == "fail"]
            assert [result.name for result in failed] == ["requested intents"]
            assert "MESSAGE_CONTENT" in failed[0].detail

        async with FakeDiscord(_discord(remaining=1)) as fake:
            starts = {result.name: result for result in await online_checks(TOKEN, base_url=fake.base_url)}
            assert starts["session starts"].status == "warn"
            assert "requested intents" not in starts

        async with FakeDiscord(_discord(remaining=0)) as fake:
            starts = {result.name: result for result in await online_checks(TOKEN, base_url=fake.base_url)}
            assert starts["session starts"].status == "fail"

        async with FakeDiscord(
            lambda _method, _path: (401, {}, b'{"message": "401: Unauthorized", "code": 0}')
        ) as fake:
            rejected = await online_checks(TOKEN, base_url=fake.base_url)
            assert [(result.status, result.name) for result in rejected] == [("fail", "token")]
            assert len(fake.requests) == 1

    asyncio.run(check())


def test_doctor_cli_never_prints_the_token(monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setenv("DISCORD_TOKEN", TOKEN)
    with _threaded(_discord()) as fake:
        assert main(["doctor", "--online", "--api-url", fake.base_url, "--intents", str(int(Intents.default()))]) == 0
    captured = capsys.readouterr()
    assert "valid for lunabot" in captured.out
    for secret in (TOKEN, TOKEN.split(".", maxsplit=1)[0], "secret"):
        assert secret not in captured.out
        assert secret not in captured.err

    monkeypatch.delenv("DISCORD_TOKEN")
    assert main(["doctor", "--online"]) == 1
    assert "no token" in capsys.readouterr().err
    assert main(["doctor"]) == 0
    assert "[skip] online" in capsys.readouterr().out


def _remote_commands() -> bytes:
    # Discord adds ids and versions, which the comparison ignores.
    def plain(name: str, description: str) -> dict[str, object]:
        payload = ApplicationCommandPayload(
            name=name, description=description, contexts=_ALL_CONTEXTS, integration_types=[0]
        )
        return msgspec.json.decode(msgspec.json.encode(payload), type=dict[str, object])

    ping, old = plain("ping", "Old text"), plain("old", "Gone")
    return _json([{**command, "id": "99", "application_id": str(APP_ID), "version": "1"} for command in (ping, old)])


_SYNC_BOT = """
def create_bot() -> Bot:
    bot = Bot("t", rest=RestConfig(base_url=os.environ["LUNA_TEST_API"], max_retries=0), sync_commands=False)

    @bot.slash_command(description="Check latency")
    async def ping(ctx: Context[Bot]) -> None: ...

    @bot.slash_command(description="Say hello")
    async def hello(ctx: Context[Bot]) -> None: ...

    @slash_command(description="Guild only", guild_ids=[55])
    async def local(ctx: Context[Bot]) -> None: ...

    _ = bot.add_command(local)

    return bot
"""


def test_plan_matches_what_sync_would_upload() -> None:
    async def check() -> None:
        async with FakeDiscord(_discord(commands=_remote_commands())) as fake:
            bot = Bot("t", rest=RestConfig(base_url=fake.base_url, max_retries=0), sync_commands=False)

            async def ping(_ctx: object) -> None: ...

            _ = bot.slash_command(description="Check latency")(ping)
            await bot.prepare()
            try:
                diffs = await plan(bot)
            finally:
                await bot.close(keep_sessions=False)
            assert [diff.guild_id for diff in diffs] == [None]
            (only,) = diffs
            assert not only.in_sync
            assert [command.name for command in only.changed] == ["ping"]
            assert only.changed[0].fields == ("description",)
            assert [command.name for command in only.removed] == ["old"]
            assert format_diff(diffs) == ["global: 1 local, 2 on Discord", "  - old", "  ~ ping: description"]

    asyncio.run(check())


def test_commands_cli_diff_and_sync(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(sys, "path", [str(tmp_path), *sys.path])
    _bot_module(tmp_path, "cli_sync_bot", _SYNC_BOT)
    with _threaded(_discord(commands=_remote_commands())) as fake:
        monkeypatch.setenv("LUNA_TEST_API", fake.base_url)
        spec = "cli_sync_bot:create_bot"

        assert main(["commands", "diff", "--bot", spec]) == 0
        assert main(["commands", "diff", "--bot", spec, "--check"]) == 1
        output = capsys.readouterr().out
        assert "global: 2 local, 2 on Discord" in output
        assert "  + hello" in output
        assert "  - old" in output
        assert "  ~ ping: description" in output
        assert f"guild {GUILD_ID}: 1 local, 0 on Discord" in output
        assert not [method for method, _, _ in fake.requests if method == "PUT"]

        fake.requests.clear()
        fake.bodies.clear()
        assert main(["commands", "sync", "--bot", spec, "--guild", str(GUILD_ID)]) == 0
        puts = [
            (path, body) for (method, path, _), body in zip(fake.requests, fake.bodies, strict=True) if method == "PUT"
        ]
        assert [path for path, _ in puts] == [f"/api/v10/applications/{APP_ID}/guilds/{GUILD_ID}/commands"]
        assert [command["name"] for command in msgspec.json.decode(puts[0][1], type=list[dict[str, object]])] == [
            "local"
        ]

        fake.requests.clear()
        assert main(["commands", "sync", "--bot", spec]) == 0
        put_paths = sorted(path for method, path, _ in fake.requests if method == "PUT")
        # Bot.sync_commands visits every scope; the guild scope differs too, since the fake keeps no state.
        assert put_paths == [
            f"/api/v10/applications/{APP_ID}/commands",
            f"/api/v10/applications/{APP_ID}/guilds/{GUILD_ID}/commands",
        ]
        assert "synced global, guild 55" in capsys.readouterr().out


def test_commands_cli_reports_a_bad_spec(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["commands", "diff", "--bot", "cli_no_such_module:create_bot"]) == 1
    assert "no module named" in capsys.readouterr().err


def test_supervisor_and_node_forward_to_the_cluster_clis(capsys: pytest.CaptureFixture[str]) -> None:
    argv = list(sys.argv)
    for name, prog in (("supervisor", "luna-supervisor"), ("node", "luna-node")):
        with pytest.raises(SystemExit) as info:
            _ = main([name, "--help"])
        assert info.value.code == 0
        assert f"usage: {prog}" in capsys.readouterr().out
        assert sys.argv == argv


def test_no_subcommand_prints_help(capsys: pytest.CaptureFixture[str]) -> None:
    assert main([]) == 2
    output = capsys.readouterr().out
    for name in ("new", "doctor", "commands", "supervisor", "node"):
        assert name in output
