from __future__ import annotations

import asyncio
import enum
from typing import Annotated, Literal

import msgspec
import pytest

from luna import Bot, Permissions
from luna.commands import (
    BadArgument,
    BucketType,
    Choice,
    Cog,
    CommandOnCooldown,
    CommandTree,
    Context,
    Group,
    MissingArgument,
    MissingPermissions,
    NoPrivateMessage,
    NotOwner,
    Option,
    app,
    cooldown,
    group,
    has_permissions,
    hybrid_command,
    hybrid_group,
    is_owner,
    listen,
    message_command,
    user_command,
    user_installable,
)
from luna.commands.app import build_payloads, payload_size, payloads_equal
from luna.commands.view import StringView
from luna.events import MessageCreate
from luna.models import (
    IS_COMPONENTS_V2,
    Container,
    Interaction,
    InteractionData,
    InteractionOption,
    Member,
    Message,
    Resolved,
    TextDisplay,
    User,
)
from tests.fakes import AUTHOR, OWNER_ID, FakeBot, FakeDiscord, message


class Color(enum.Enum):
    RED = 1
    GREEN = 2


class Moderation(Cog):
    def __init__(self) -> None:
        self.seen: list[tuple[object, ...]] = []
        self.events: list[int] = []

    @hybrid_command(description="Ban someone")
    async def ban(
        self,
        ctx: Context[FakeBot],
        user: User,
        days: Annotated[int, Option(description="Days of messages", min_value=0, max_value=7)] = 0,
        *,
        reason: str = "",
    ) -> None:
        self.seen.append((ctx.kind, user.id, days, reason))

    @hybrid_group(description="Settings")
    async def settings(self, ctx: Context[FakeBot]) -> None:
        self.seen.append(("settings", ctx.invoked_with))

    @settings.command(description="Pick a color")
    async def color(self, ctx: Context[FakeBot], value: Color, mode: Literal["light", "dark"] = "dark") -> None:
        self.seen.append((ctx.kind, value, mode))

    @listen(MessageCreate)
    async def on_message(self, event: MessageCreate) -> None:
        self.events.append(event.id)


def ctx_for(bot: FakeBot, content: str, cog: Moderation) -> tuple[Context[FakeBot], StringView]:
    tree = CommandTree()
    for bound in cog.bound_commands():
        tree.add(bound)
    view = StringView(content)
    resolved = tree.resolve_prefix(view)
    assert resolved is not None
    command, invoked = resolved
    sent = message(content, mentions=[User(id=600000000000000001, username="target")])
    ctx: Context[FakeBot] = Context(
        bot,
        command,
        kind="prefix",
        author=AUTHOR,
        member=None,
        guild_id=sent.guild_id,
        channel_id=sent.channel_id,
        message=sent,
        prefix="!",
        invoked_with=invoked,
    )
    return ctx, view


def test_string_view_quotes_and_rest() -> None:
    view = StringView('one "two three" \\"four  rest of line ')
    assert view.get_word() == "one"
    assert view.get_word() == "two three"
    assert view.get_word() == '"four'
    assert view.rest() == "rest of line"
    assert view.get_word() is None


def test_prefix_parsing_with_mentions_defaults_and_rest() -> None:
    async def main() -> None:
        cog = Moderation()
        bot = FakeBot()
        ctx, view = ctx_for(bot, "ban <@600000000000000001> 3 being rude", cog)
        command = next(candidate for candidate in cog.bound_commands() if candidate.name == "ban")
        args, kwargs = await command.parse_text(ctx, view)
        await command.invoke(ctx, args, kwargs)
        assert cog.seen == [("prefix", 600000000000000001, 3, "being rude")]

        ctx, view = ctx_for(bot, "ban <@600000000000000001> 9", cog)
        with pytest.raises(BadArgument, match="at most 7"):
            _ = await command.parse_text(ctx, view)

        ctx, view = ctx_for(bot, "ban", cog)
        with pytest.raises(MissingArgument):
            _ = await command.parse_text(ctx, view)

    asyncio.run(main())


def test_subcommands_resolve_for_prefix_and_slash() -> None:
    async def main() -> None:
        cog = Moderation()
        bot = FakeBot()
        ctx, view = ctx_for(bot, "settings color green", cog)
        assert ctx.command.qualified_name == "settings color"
        tree = CommandTree()
        for bound in cog.bound_commands():
            tree.add(bound)
        prefix_match = tree.resolve_prefix(StringView("settings color green"))
        assert prefix_match is not None
        args, kwargs = await prefix_match[0].parse_text(ctx, view)
        assert args == [Color.GREEN, "dark"]
        assert kwargs == {}

        data = InteractionData(
            name="settings",
            options=[
                InteractionOption(
                    name="color",
                    type=1,
                    options=[
                        InteractionOption(name="value", type=3, value="red"),
                        InteractionOption(name="mode", type=3, value="light"),
                    ],
                )
            ],
        )
        resolved = tree.resolve_slash(data)
        assert resolved is not None
        slash_command, options = resolved
        args, _ = await slash_command.parse_options(ctx, options, None)
        assert args == [Color.RED, "light"]

    asyncio.run(main())


def test_slash_member_option_uses_resolved_data() -> None:
    async def main() -> None:
        cog = Moderation()
        bot = FakeBot()
        ctx, _ = ctx_for(bot, "ban x", cog)
        command = next(candidate for candidate in cog.bound_commands() if candidate.name == "ban")
        target = User(id=700000000000000001, username="resolved")
        resolved = Resolved(users={target.id: target}, members={target.id: Member(nick="n")})
        options = [
            InteractionOption(name="user", type=6, value=str(target.id)),
            InteractionOption(name="reason", type=3, value="r"),
        ]
        args, kwargs = await command.parse_options(ctx, options, resolved)
        assert args == [target, 0]
        assert kwargs == {"reason": "r"}

    asyncio.run(main())


def test_application_command_payloads() -> None:
    cog = Moderation()
    scopes = build_payloads(cog.bound_commands())
    by_name = {payload.name: payload for payload in scopes[None]}
    ban = by_name["ban"]
    assert [option.name for option in ban.options] == ["user", "days", "reason"]
    assert ban.options[0].required
    assert ban.options[1].min_value == 0
    assert ban.options[1].max_value == 7
    settings = by_name["settings"]
    assert settings.options[0].type == 1
    color = settings.options[0].options
    assert not isinstance(color, msgspec.UnsetType)
    assert color[0].choices != msgspec.UNSET
    remote = msgspec.json.encode(list(reversed(scopes[None])))
    assert payloads_equal(scopes[None], remote)
    assert not payloads_equal(scopes[None], b"[]")


def test_groups_are_hidden_by_what_every_subcommand_needs() -> None:
    @hybrid_group(description="Setup")
    async def setup(_ctx: Context[FakeBot]) -> None: ...

    @has_permissions(Permissions.MANAGE_GUILD | Permissions.MANAGE_ROLES)
    @setup.command(description="Roles")
    async def roles(_ctx: Context[FakeBot]) -> None: ...

    @has_permissions(Permissions.MANAGE_GUILD)
    @setup.command(description="Channel")
    async def channel(_ctx: Context[FakeBot]) -> None: ...

    @hybrid_group(description="Mixed")
    async def mixed(_ctx: Context[FakeBot]) -> None: ...

    @has_permissions(Permissions.MANAGE_GUILD)
    @mixed.command(description="Locked")
    async def locked(_ctx: Context[FakeBot]) -> None: ...

    @mixed.command(description="Open")
    async def open_(_ctx: Context[FakeBot]) -> None: ...

    @has_permissions(Permissions.BAN_MEMBERS)
    @hybrid_command(description="Ban")
    async def ban(_ctx: Context[FakeBot]) -> None: ...

    by_name = {payload.name: payload for payload in build_payloads([setup, mixed, ban])[None]}
    assert by_name["setup"].default_member_permissions == str(Permissions.MANAGE_GUILD.value)
    assert by_name["mixed"].default_member_permissions is None
    assert by_name["ban"].default_member_permissions == str(Permissions.BAN_MEMBERS.value)


def test_annotated_optional_parameters() -> None:
    async def tag(
        ctx: Context[FakeBot],
        limit: Annotated[int, Option(min_value=1)] | None = None,
        other: Annotated[str | None, Option(description="x")] = None,
    ) -> None:
        del ctx, limit, other

    command = hybrid_command()(tag)
    limit, other = command.parameters
    assert not limit.required
    assert limit.option.min_value == 1
    assert other.option.description == "x"


def test_menus_and_user_installs_in_payloads() -> None:
    @user_installable()
    @user_command("View Avatar")
    async def view_avatar(_ctx: Context[FakeBot], _user: User) -> None: ...

    @message_command("Quote", guild_only=True)
    async def quote(_ctx: Context[FakeBot], _message: Message) -> None: ...

    @hybrid_command(description="Ping")
    async def ping(_ctx: Context[FakeBot]) -> None: ...

    payloads = build_payloads([view_avatar, quote, ping])[None]
    by_name = {payload.name: payload for payload in payloads}
    assert (by_name["View Avatar"].type, by_name["View Avatar"].description) == (2, "")
    assert by_name["View Avatar"].integration_types == [0, 1]
    assert by_name["View Avatar"].contexts == [0, 1, 2]
    assert (by_name["Quote"].type, by_name["Quote"].contexts) == (3, [0])
    assert by_name["ping"].integration_types == [0]
    assert payloads_equal(payloads, msgspec.json.encode(payloads))
    assert view_avatar.hidden
    assert not view_avatar.prefix


def test_menus_receive_their_target() -> None:
    seen: list[object] = []

    @user_command("Inspect")
    async def inspect_user(_ctx: Context[Bot], user: User) -> None:
        seen.append(user)

    @message_command("Inspect")
    async def inspect_message(_ctx: Context[Bot], target: Message) -> None:
        seen.append(target.content)

    def used_on(kind: int, target_id: int, resolved: Resolved) -> Interaction:
        data = InteractionData(name="Inspect", type=kind, target_id=target_id, resolved=resolved)
        return Interaction(
            id=1,
            application_id=1,
            type=Interaction.APPLICATION_COMMAND,
            token="t",
            data=data,
            channel_id=5,
            user=AUTHOR,
        )

    async def main() -> None:
        bot = Bot("token")
        _ = bot.add_command(inspect_user)
        _ = bot.add_command(inspect_message)
        target = message("hello")
        await bot.process_interaction(used_on(2, AUTHOR.id, Resolved(users={AUTHOR.id: AUTHOR})))
        await bot.process_interaction(used_on(3, target.id, Resolved(messages={target.id: target})))
        assert seen == [AUTHOR, "hello"]

    asyncio.run(main())


def test_slash_names_are_validated() -> None:
    async def Bad(ctx: Context[FakeBot]) -> None:  # noqa: N802
        del ctx

    with pytest.raises(ValueError, match="lowercase"):
        _ = hybrid_command()(Bad)


def test_cooldown_and_permission_checks() -> None:
    async def main() -> None:
        @cooldown(1, 60, BucketType.USER)
        @group()
        async def ping(ctx: Context[FakeBot]) -> None:
            del ctx

        @has_permissions(Permissions.BAN_MEMBERS)
        @group()
        async def kick(ctx: Context[FakeBot]) -> None:
            del ctx

        bot = FakeBot()
        sent = message("ping")
        ctx: Context[FakeBot] = Context(
            bot, ping, kind="prefix", author=AUTHOR, member=None, guild_id=None, channel_id=1, message=sent
        )
        await ping.run_checks(ctx)
        with pytest.raises(CommandOnCooldown):
            await ping.run_checks(ctx)

        guild_ctx: Context[FakeBot] = Context(
            bot, kick, kind="prefix", author=AUTHOR, member=None, guild_id=sent.guild_id, channel_id=1, message=sent
        )
        with pytest.raises(MissingPermissions, match="BAN_MEMBERS"):
            await kick.run_checks(guild_ctx)

        dm_ctx: Context[FakeBot] = Context(
            bot, kick, kind="prefix", author=AUTHOR, member=None, guild_id=None, channel_id=1
        )
        with pytest.raises(NoPrivateMessage):
            await kick.run_checks(dm_ctx)
        assert Permissions.ADMINISTRATOR not in dm_ctx.permissions

        @is_owner()
        @group()
        async def shutdown(ctx: Context[FakeBot]) -> None:
            del ctx

        stranger: Context[FakeBot] = Context(
            bot, shutdown, kind="prefix", author=AUTHOR, member=None, guild_id=None, channel_id=1
        )
        with pytest.raises(NotOwner):
            await shutdown.run_checks(stranger)
        owner = User(id=OWNER_ID, username="owner")
        owner_ctx: Context[FakeBot] = Context(
            bot, shutdown, kind="prefix", author=owner, member=None, guild_id=None, channel_id=1
        )
        await shutdown.run_checks(owner_ctx)

    asyncio.run(main())


def test_cog_collects_listeners_and_binds_per_instance() -> None:
    async def main() -> None:
        first, second = Moderation(), Moderation()
        [listener] = first.bound_listeners()
        await listener.invoke(MessageCreate(id=1, channel_id=2, author=AUTHOR))
        await listener.invoke("not an event")
        assert first.events == [1]
        assert second.events == []
        assert {command.name for command in Moderation.__cog_commands__} == {"ban", "settings"}

    asyncio.run(main())


def test_ctx_send_sets_the_components_v2_flag_for_layouts() -> None:
    class _Flags(msgspec.Struct):
        flags: int

    async def main() -> None:
        async with FakeDiscord(
            lambda _method, _path: (200, {}, b'{"id": "1", "channel_id": "2", "author": {"id": "3"}}')
        ) as fake:
            ctx, _ = ctx_for(FakeBot(fake.base_url), "ban", Moderation())
            _ = await ctx.send(components=[Container(components=[TextDisplay(content="hi")])])
            assert msgspec.json.decode(fake.bodies[0], type=_Flags).flags == IS_COMPONENTS_V2
            with pytest.raises(ValueError, match="Components v2"):
                # The overloads reject this mix; the ignore fails the type check if they stop doing so.
                _ = await ctx.send("text", components=[TextDisplay(content="hi")])  # pyright: ignore[reportArgumentType]

    asyncio.run(main())


type Mode = Literal["fast", "slow"]


def test_type_aliases_resolve_to_what_they_stand_for() -> None:
    async def pick(ctx: Context[FakeBot], mode: Mode, other: Mode | None = None) -> None:
        del ctx, mode, other

    mode, other = hybrid_command(name="pick")(pick).parameters
    assert [choice.value for choice in mode.choices] == ["fast", "slow"]
    assert mode.required
    assert not other.required


def test_cog_completers_reach_the_cog_and_flag_the_option() -> None:
    class Shop(Cog):
        def __init__(self) -> None:
            self.items: list[str] = ["apple", "apricot", "banana"]

        @hybrid_group(description="Shop")
        async def shop(self, _ctx: Context[FakeBot]) -> None: ...

        @shop.command(description="Buy")
        async def buy(
            self, _ctx: Context[FakeBot], _item: Annotated[str, Option(name="item")], amount: int = 1
        ) -> None:
            del amount

        @buy.autocomplete("_item")
        async def _items(self, _ctx: Context[FakeBot], current: str) -> list[Choice]:
            return [Choice(item, item) for item in self.items if item.startswith(current)]

    (shop,) = Shop().bound_commands()
    options = build_payloads([shop])[None][0].options
    assert not isinstance(options, msgspec.UnsetType)
    buy_options = options[0].options
    assert not isinstance(buy_options, msgspec.UnsetType)
    assert [option.autocomplete for option in buy_options] == [True, False]

    async def main() -> None:
        assert isinstance(shop, Group)
        buy = shop.children["buy"]
        ctx, _ = ctx_for(FakeBot(), "ban", Moderation())
        assert [choice.value for choice in await buy.complete(ctx, "item", "ap")] == ["apple", "apricot"]
        assert await buy.complete(ctx, "amount", "1") == ()

    asyncio.run(main())


def test_a_groups_checks_cover_its_subcommands_when_asked() -> None:
    @has_permissions(Permissions.MANAGE_GUILD)
    @group(checks_cover_subcommands=True)
    async def admin(_ctx: Context[FakeBot]) -> None: ...

    @admin.command()
    async def purge(_ctx: Context[FakeBot]) -> None: ...

    @has_permissions(Permissions.MANAGE_GUILD)
    @group()
    async def giveaways(_ctx: Context[FakeBot]) -> None: ...

    @giveaways.command(name="list")
    async def listing(_ctx: Context[FakeBot]) -> None: ...

    @group()
    async def server(_ctx: Context[FakeBot]) -> None: ...

    server.guild_only = True

    @server.command()
    async def info(_ctx: Context[FakeBot]) -> None: ...

    def context(command: object, guild_id: int | None) -> Context[FakeBot]:
        sent = message("x")
        return Context(
            FakeBot(),
            command,  # pyright: ignore[reportArgumentType]
            kind="prefix",
            author=AUTHOR,
            member=None,
            guild_id=guild_id,
            channel_id=sent.channel_id,
            message=sent,
            prefix="!",
            invoked_with="x",
        )

    async def main() -> None:
        assert [command.name for command in purge.lineage()] == ["admin", "purge"]
        with pytest.raises(MissingPermissions):
            await purge.run_checks(context(purge, message("x").guild_id))
        # Without the switch a group's checks stay its own, so it can hold commands open to all.
        await listing.run_checks(context(listing, message("x").guild_id))
        with pytest.raises(NoPrivateMessage):
            await info.run_checks(context(info, None))

    asyncio.run(main())


def test_asking_whether_a_command_may_run_spends_no_cooldown() -> None:
    @cooldown(1, 60, BucketType.USER)
    @hybrid_command()
    async def once(_ctx: Context[FakeBot]) -> None: ...

    async def main() -> None:
        sent = message("once")
        ctx: Context[FakeBot] = Context(
            FakeBot(),
            once,
            kind="prefix",
            author=AUTHOR,
            member=None,
            guild_id=sent.guild_id,
            channel_id=sent.channel_id,
            message=sent,
            prefix="!",
            invoked_with="once",
        )
        await once.run_checks(ctx, cooldown=False)
        await once.run_checks(ctx, cooldown=False)
        await once.run_checks(ctx)
        with pytest.raises(CommandOnCooldown):
            await once.run_checks(ctx)

    asyncio.run(main())


def test_descriptions_and_choices_carry_their_localizations() -> None:
    german = {
        "Ban someone": "Jemanden bannen",
        "Days of messages": "Tage an Nachrichten",
        "Pick a color": "Farbe wählen",
        "dark": "dunkel",
    }

    def localize(text: str) -> dict[str, str]:
        return {"de": german[text]} if text in german else {}

    cog = Moderation()
    plain = build_payloads(cog.bound_commands())[None]
    localized = build_payloads(cog.bound_commands(), localize=localize)[None]
    assert [payload.name for payload in localized] == [payload.name for payload in plain], "names are never localized"
    assert all(payload.description_localizations is None for payload in plain)

    by_name = {payload.name: payload for payload in localized}
    ban = by_name["ban"]
    assert ban.description == "Ban someone"
    assert ban.description_localizations == {"de": "Jemanden bannen"}
    days = next(option for option in ban.options if option.name == "days")
    assert days.description_localizations == {"de": "Tage an Nachrichten"}
    assert next(option for option in ban.options if option.name == "user").description_localizations is None

    settings = by_name["settings"]
    assert settings.description_localizations is None, "a description with no translation carries nothing"
    color = settings.options[0]
    assert color.description_localizations == {"de": "Farbe wählen"}
    assert not isinstance(color.options, msgspec.UnsetType)
    mode = next(option for option in color.options if option.name == "mode")
    assert not isinstance(mode.choices, msgspec.UnsetType)
    assert {choice.name: choice.name_localizations for choice in mode.choices} == {
        "light": None,
        "dark": {"de": "dunkel"},
    }

    # Discord sends localizations back only when asked, and a copy without them must not count as equal.
    assert payloads_equal(localized, msgspec.json.encode(localized))
    assert not payloads_equal(localized, msgspec.json.encode(plain))


def test_a_language_that_makes_a_command_too_large_is_left_out_of_it(caplog: pytest.LogCaptureFixture) -> None:
    """Discord counts each field's longest wording, and refuses the whole upload when one command is over."""

    def localize(text: str) -> dict[str, str]:
        return {"de": text + " auf Deutsch", "fr": "x" * 100} if text == "Ban someone" else {"de": text + "!"}

    cog = Moderation()
    plain = {payload.name: payload for payload in build_payloads(cog.bound_commands())[None]}
    roomy = {payload.name: payload for payload in build_payloads(cog.bound_commands(), localize=localize)[None]}
    assert roomy["ban"].description_localizations == {"de": "Ban someone auf Deutsch", "fr": "x" * 100}
    assert payload_size(roomy["ban"]) > payload_size(plain["ban"])

    with pytest.MonkeyPatch.context() as patch, caplog.at_level("WARNING", logger="luna.commands"):
        patch.setattr(app, "LARGEST_COMMAND", payload_size(roomy["ban"]) - 1)
        tight = {payload.name: payload for payload in build_payloads(cog.bound_commands(), localize=localize)[None]}
    assert tight["ban"].description_localizations == {"de": "Ban someone auf Deutsch"}, "French cost the most"
    assert payload_size(tight["ban"]) <= payload_size(roomy["ban"]) - 1
    assert "/ban is too large for Discord with its wording in fr" in caplog.text
