from __future__ import annotations

import asyncio
import json
from types import ModuleType

import pytest

from luna import Bot
from luna._native import ShardManager
from luna.commands import CheckFailure, Command, CommandTree, Context, NotOwner
from luna.commands.view import StringView
from luna.errors import LunaError
from luna.events import MessageCreate
from luna.jishaku import Feature, Jishaku, JishakuConfig
from luna.jishaku.output import format_exception
from luna.jishaku.permtrace import TraceOverwrite, TraceRole, Verdict, trace
from luna.jishaku.repl import Scope, run, strip_codeblock
from luna.jishaku.shell import run_shell
from luna.models import User
from luna.models.permissions import Permissions
from tests.fakes import AUTHOR, OWNER_ID, FakeBot, FakeDiscord, Reply

GUILD_ID = 500000000000000001
OWNER = User(id=OWNER_ID, username="owner")


class FakeJskBot(FakeBot):
    def __init__(self, base_url: str = "http://127.0.0.1:9/api/v10") -> None:
        super().__init__(base_url)
        self.tree: CommandTree = CommandTree()
        self.shard_ids: list[int] = [0]
        self.shard_count: int = 1
        self.extensions: dict[str, ModuleType] = {}
        self.processed: list[MessageCreate] = []

    @property
    def shards(self) -> ShardManager:
        raise LunaError("shards exist after connect()")

    async def load_extension(self, name: str) -> None:
        del name

    async def unload_extension(self, name: str) -> None:
        del name

    async def reload_extension(self, name: str) -> None:
        del name

    async def sync_commands(self) -> None:
        pass

    async def process_message(self, message: MessageCreate) -> None:
        self.processed.append(message)

    async def close(self, *, keep_sessions: bool | None = None) -> None:
        del keep_sessions


async def collect(code: str, scope: Scope) -> list[object]:
    return [value async for value in run(code, scope)]


def test_repl_returns_last_expression_and_awaits() -> None:
    scope: Scope = {"asyncio": asyncio}
    assert asyncio.run(collect("await asyncio.sleep(0)\n1 + 1", scope)) == [2]
    assert asyncio.run(collect("x = 3", scope)) == [None]


def test_repl_yields_each_result() -> None:
    assert asyncio.run(collect("for i in range(3):\n    yield i\n'done'", {})) == [0, 1, 2, "done"]


def test_repl_keeps_top_level_names_but_not_nested_ones() -> None:
    scope: Scope = {}
    code = "import math\ndef helper():\n    inner = 1\n    return inner\nvalue = helper() + math.floor(1.5)"
    _ = asyncio.run(collect(code, scope))
    assert scope["value"] == 2
    assert "helper" in scope
    assert "inner" not in scope
    assert asyncio.run(collect("value * 10", scope)) == [20]


def test_repl_tracebacks_show_source() -> None:
    with pytest.raises(ZeroDivisionError) as info:
        _ = asyncio.run(collect("a = 1\n1 / 0", {}))
    assert "1 / 0" in format_exception(info.value)
    with pytest.raises(SyntaxError):
        _ = asyncio.run(collect("def", {}))


def test_strip_codeblock() -> None:
    assert strip_codeblock("```py\nprint(1)\n```") == "print(1)"
    assert strip_codeblock("```\nx\n```") == "x"
    assert strip_codeblock("`x + 1`") == "x + 1"
    assert strip_codeblock("plain") == "plain"


def verdict(results: list[Verdict], permission: Permissions) -> tuple[bool, str]:
    found = next(candidate for candidate in results if candidate.permission == permission)
    return found.allowed, found.reason


def test_permtrace_follows_discord_order() -> None:
    send = Permissions.SEND_MESSAGES
    view = Permissions.VIEW_CHANNEL
    mods = TraceRole(1, "Mods", 0)
    muted = TraceRole(2, "Muted", 0)
    overwrites = [
        TraceOverwrite(GUILD_ID, 0, allow=0, deny=send | view),
        TraceOverwrite(1, 0, allow=send, deny=0),
        TraceOverwrite(2, 0, allow=0, deny=send),
        TraceOverwrite(42, 1, allow=view, deny=0),
    ]
    results = trace(
        guild_id=GUILD_ID, owner_id=7, everyone=send | view, roles=[mods, muted], overwrites=overwrites, member_id=42
    )
    assert verdict(results, send) == (True, "allowed by the overwrite for Mods")
    assert verdict(results, view) == (True, "allowed by the member's own overwrite")
    assert verdict(results, Permissions.BAN_MEMBERS) == (False, "not granted by any role")

    no_mods = trace(guild_id=GUILD_ID, owner_id=7, everyone=send, roles=[muted], overwrites=overwrites)
    assert verdict(no_mods, send) == (False, "denied by the overwrite for Muted")


def test_permtrace_owner_and_administrator() -> None:
    admin = TraceRole(1, "Admin", Permissions.ADMINISTRATOR)
    denied = [TraceOverwrite(GUILD_ID, 0, allow=0, deny=Permissions.SEND_MESSAGES)]
    as_admin = trace(guild_id=GUILD_ID, owner_id=7, everyone=0, roles=[admin], overwrites=denied)
    assert verdict(as_admin, Permissions.SEND_MESSAGES) == (True, "Administrator (granted by role Admin)")
    as_owner = trace(guild_id=GUILD_ID, owner_id=7, everyone=0, roles=[], overwrites=denied, member_id=7)
    assert verdict(as_owner, Permissions.SEND_MESSAGES) == (True, "server owner")


def test_config_from_env() -> None:
    config = JishakuConfig.from_env(
        {"LUNA_JISHAKU_DISABLE": "shell, python", "LUNA_JISHAKU_RETAIN": "1", "LUNA_JISHAKU_NO_UNDERSCORE": "true"}
    )
    assert config.disabled == frozenset({Feature.SHELL, Feature.PYTHON})
    assert config.retain
    assert not config.underscore
    assert JishakuConfig.from_env({}) == JishakuConfig()
    with pytest.raises(ValueError, match="nope"):
        _ = JishakuConfig.from_env({"LUNA_JISHAKU_DISABLE": "nope"})


def test_shell_output_exit_code_and_time_limit() -> None:
    seen: list[str] = []

    async def on_output(text: str) -> None:
        seen.append(text)

    result = asyncio.run(run_shell("echo luna", time_limit=30, on_output=on_output))
    assert "luna" in result.output
    assert result.returncode == 0
    assert seen
    slow = asyncio.run(run_shell("sleep 5", time_limit=0.5))
    assert slow.returncode is None


def jsk_context(
    bot: FakeJskBot, cog: Jishaku, content: str, author: User = OWNER
) -> tuple[Context[FakeJskBot], Command, StringView]:
    bot.tree = CommandTree()
    for command in cog.bound_commands():
        bot.tree.add(command)
    view = StringView(content)
    resolved = bot.tree.resolve_prefix(view)
    assert resolved is not None
    command, invoked = resolved
    message = MessageCreate(
        id=1, channel_id=400000000000000001, guild_id=GUILD_ID, author=author, content="!" + content
    )
    ctx: Context[FakeJskBot] = Context(
        bot,
        command,
        kind="prefix",
        author=author,
        member=None,
        guild_id=GUILD_ID,
        channel_id=message.channel_id,
        message=message,
        prefix="!",
        invoked_with=invoked,
    )
    return ctx, command, view


def test_root_name_and_aliases_come_from_config() -> None:
    bot = FakeJskBot()
    cog = Jishaku(bot, JishakuConfig(name="dev", aliases=("d",)))
    _, command, _ = jsk_context(bot, cog, "d py 1")
    assert command.qualified_name == "dev py"


def test_checks_refuse_non_owners_and_disabled_features() -> None:
    async def main() -> None:
        bot = FakeJskBot()
        cog = Jishaku(bot, JishakuConfig(disabled=frozenset({Feature.SHELL})))
        ctx, command, _ = jsk_context(bot, cog, "jsk py 1", author=AUTHOR)
        with pytest.raises(NotOwner):
            await command.run_checks(ctx)

        bot = FakeJskBot()
        cog = Jishaku(bot, JishakuConfig(disabled=frozenset({Feature.SHELL})))
        ctx, command, _ = jsk_context(bot, cog, "jsk sh echo hi")
        with pytest.raises(CheckFailure, match="jsk enable shell"):
            await command.run_checks(ctx)
        cog.disabled.discard(Feature.SHELL)
        await command.run_checks(ctx)

    asyncio.run(main())


def sent_message(method: str, path: str) -> Reply:
    del method, path
    body = {"id": "9", "channel_id": "400000000000000001", "author": {"id": "1", "username": "luna"}, "content": ""}
    return 200, {}, json.dumps(body).encode()


def test_py_sends_results_and_retains_variables() -> None:
    async def main() -> None:
        async with FakeDiscord(sent_message) as discord:
            bot = FakeJskBot(discord.base_url)
            cog = Jishaku(bot, JishakuConfig(retain=True))
            for content in ("jsk py total = 40", "jsk py total + 2", "jsk py _ctx.author.id"):
                ctx, command, view = jsk_context(bot, cog, content)
                await command.run_checks(ctx)
                args, kwargs = await command.parse_text(ctx, view)
                await command.invoke(ctx, args, kwargs)
            bodies = [body.decode() for body in discord.bodies if body]
            assert any('"```py\\n42\\n```"' in body for body in bodies), bodies
            assert any(str(OWNER_ID) in body for body in bodies), bodies
            assert cog.last_result == OWNER_ID
            assert any(method == "PUT" and "reactions" in path for method, path, _ in discord.requests)

    asyncio.run(main())


def test_exec_runs_as_another_user_through_the_bot() -> None:
    async def main() -> None:
        bot = FakeJskBot()
        cog = Jishaku(bot)
        target = 600000000000000001
        member = f'{{"user": {{"id": "{target}", "username": "target"}}, "roles": []}}'
        guild = f'{{"id": "{GUILD_ID}", "name": "Luna", "owner_id": "1", "members": [{member}]}}'
        bot.cache.apply("GUILD_CREATE", guild)
        ctx, command, view = jsk_context(bot, cog, f"jsk exec <@{target}> ping now")
        args, kwargs = await command.parse_text(ctx, view)
        await command.invoke(ctx, args, kwargs)
        [sent] = bot.processed
        assert sent.content == "!ping now"
        assert sent.author.id == target
        assert sent.member is not None

    asyncio.run(main())


def test_bot_toggles_jishaku() -> None:
    async def main() -> None:
        bot = Bot("token", prefix="!")
        assert bot.jishaku is None
        await bot.enable_jishaku(JishakuConfig(name="dev"))
        assert bot.jishaku is not None
        assert bot.tree.resolve_prefix(StringView("dev py 1")) is not None
        await bot.enable_jishaku(JishakuConfig(name="jsk"))
        assert bot.tree.resolve_prefix(StringView("dev py 1")) is None, "enabling again replaces the old copy"
        await bot.disable_jishaku()
        assert bot.jishaku is None
        assert bot.tree.resolve_prefix(StringView("jsk")) is None

        await bot.load_extension("luna.jishaku")
        assert bot.jishaku is not None
        await bot.unload_extension("luna.jishaku")
        assert bot.jishaku is None

    asyncio.run(main())
