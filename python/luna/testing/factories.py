"""Model factories with fixed, readable defaults.

Every factory method fills in what Discord would send and takes keyword overrides for the fields
tests usually care about. For anything else, ``msgspec.structs.replace`` the result. Snowflakes
come from a counter on the :class:`Factory`, so two factories produce the same ids in the same
order and test failures are reproducible.
"""

from __future__ import annotations

import itertools
from collections.abc import Mapping, Sequence

from luna.events import InteractionCreate, MessageCreate
from luna.models import (
    Channel,
    Guild,
    Interaction,
    InteractionData,
    InteractionOption,
    Member,
    Message,
    Resolved,
    User,
)
from luna.models.permissions import Permissions

__all__ = (
    "APPLICATION_ID",
    "AUTHOR_ID",
    "BASIC_PERMISSIONS",
    "CHANNEL_ID",
    "GUILD_ID",
    "OWNER_ID",
    "Factory",
    "OptionValue",
)

APPLICATION_ID = 100000000000000001
"""The bot's application id, which Discord also uses as the bot user's id."""
AUTHOR_ID = 200000000000000001
OWNER_ID = 200000000000000002
CHANNEL_ID = 400000000000000001
GUILD_ID = 500000000000000001
_FIRST_SNOWFLAKE = 900000000000000001
BASIC_PERMISSIONS = Permissions.direct_message()
"""What interaction users and the bot hold by default: messaging, but no moderation or management."""

type OptionValue = str | int | float | bool
"""A slash option value. The option type is inferred from the Python type."""

# Discord's application command option types for the values a test passes directly.
_SUB_COMMAND = 1
_SUB_COMMAND_GROUP = 2
_STRING = 3
_INTEGER = 4
_BOOLEAN = 5
_NUMBER = 10
_BUTTON = 2
_CHAT_INPUT = 1


def _option_type(value: OptionValue) -> int:
    match value:
        case bool():
            return _BOOLEAN
        case int():
            return _INTEGER
        case float():
            return _NUMBER
        case str():
            return _STRING


def _options(values: Mapping[str, OptionValue] | Sequence[InteractionOption]) -> list[InteractionOption]:
    if isinstance(values, Mapping):
        return [InteractionOption(name=k, type=_option_type(v), value=v) for k, v in values.items()]
    return list(values)


def _nest(path: str, leaf: list[InteractionOption]) -> tuple[str, list[InteractionOption]]:
    """Splits ``"tag edit"`` into the top-level name and the subcommand options Discord nests under it."""
    top, *subs = path.split()
    options = leaf
    for depth, name in reversed(list(enumerate(subs))):
        kind = _SUB_COMMAND if depth == len(subs) - 1 else _SUB_COMMAND_GROUP
        options = [InteractionOption(name=name, type=kind, options=options)]
    return top, options


class Factory:
    """Builds users, members, guilds, channels, messages and interactions.

    The defaults describe one guild with one text channel, an ``author`` who is not an owner, an
    ``owner`` listed in the application, and the bot user. Pass ``dm=True`` to the message and
    interaction factories for a direct message instead.
    """

    __slots__: tuple[str, ...] = ("_ids", "author", "bot_user", "channel_id", "guild_id", "owner")

    _ids: itertools.count[int]
    author: User
    owner: User
    bot_user: User
    guild_id: int
    channel_id: int

    def __init__(
        self,
        *,
        author: User | None = None,
        guild_id: int = GUILD_ID,
        channel_id: int = CHANNEL_ID,
    ) -> None:
        self._ids = itertools.count(_FIRST_SNOWFLAKE)
        self.author = author or User(id=AUTHOR_ID, username="author")
        self.owner = User(id=OWNER_ID, username="owner")
        self.bot_user = User(id=APPLICATION_ID, username="luna", bot=True)
        self.guild_id = guild_id
        self.channel_id = channel_id

    def snowflake(self) -> int:
        """A new id, unique within this factory."""
        return next(self._ids)

    def user(
        self,
        username: str = "user",
        *,
        id: int | None = None,  # noqa: A002 - mirrors the model field
        global_name: str | None = None,
        bot: bool = False,
    ) -> User:
        return User(id=id or self.snowflake(), username=username, global_name=global_name, bot=bot)

    def member(
        self,
        user: User | None = None,
        *,
        nick: str | None = None,
        roles: Sequence[int] = (),
        permissions: Permissions | int | None = None,
        guild_id: int | None = None,
    ) -> Member:
        """A guild member. ``permissions`` is what an interaction would report for them in the channel."""
        return Member(
            user=user or self.author,
            nick=nick,
            roles=list(roles),
            permissions=int(permissions) if permissions is not None else None,
            guild_id=guild_id or self.guild_id,
        )

    def guild(self, name: str = "Test Guild", *, id: int | None = None, owner_id: int | None = None) -> Guild:  # noqa: A002
        return Guild(id=id or self.guild_id, name=name, owner_id=owner_id or self.owner.id)

    def channel(
        self,
        name: str = "general",
        *,
        id: int | None = None,  # noqa: A002 - mirrors the model field
        type: int = 0,  # noqa: A002 - mirrors the model field
        guild_id: int | None = None,
        dm: bool = False,
    ) -> Channel:
        """A guild text channel, or with ``dm=True`` a DM channel with the default author."""
        if dm:
            return Channel(id=id or self.snowflake(), type=1, recipients=[self.author])
        return Channel(id=id or self.channel_id, type=type, name=name, guild_id=guild_id or self.guild_id)

    def message(
        self,
        content: str = "",
        *,
        author: User | None = None,
        member: Member | None = None,
        channel_id: int | None = None,
        mentions: Sequence[User] = (),
        dm: bool = False,
        id: int | None = None,  # noqa: A002 - mirrors the model field
    ) -> MessageCreate:
        """A ``MESSAGE_CREATE`` event. In a guild the author gets a default member unless one is given."""
        author = author or self.author
        guild_id = None if dm else self.guild_id
        if member is None and guild_id is not None:
            member = Member(roles=[])
        return MessageCreate(
            id=id or self.snowflake(),
            channel_id=channel_id or self.channel_id,
            guild_id=guild_id,
            author=author,
            member=member,
            content=content,
            mentions=list(mentions),
        )

    def bot_message(self, content: str = "", *, channel_id: int | None = None) -> Message:
        """A message the bot sent, such as the one a component interaction comes from."""
        return Message(
            id=self.snowflake(),
            channel_id=channel_id or self.channel_id,
            guild_id=self.guild_id,
            author=self.bot_user,
            content=content,
        )

    def interaction(
        self,
        kind: int,
        data: InteractionData,
        *,
        author: User | None = None,
        permissions: Permissions | int = BASIC_PERMISSIONS,
        app_permissions: Permissions | int = BASIC_PERMISSIONS,
        message: Message | None = None,
        dm: bool = False,
    ) -> InteractionCreate:
        """Any interaction. The specific factories below cover the common kinds.

        In a guild the user arrives as a ``member`` carrying ``permissions``, as Discord sends it;
        in a DM as a bare ``user``.
        """
        author = author or self.author
        guild_id = None if dm else self.guild_id
        return InteractionCreate(
            id=self.snowflake(),
            application_id=APPLICATION_ID,
            type=kind,
            token=f"interaction-token-{self.snowflake()}",
            data=data,
            guild_id=guild_id,
            channel_id=message.channel_id if message is not None else self.channel_id,
            member=self.member(author, permissions=permissions) if guild_id is not None else None,
            user=author if guild_id is None else None,
            message=message,
            app_permissions=int(app_permissions),
        )

    def slash(
        self,
        name: str,
        options: Mapping[str, OptionValue] | Sequence[InteractionOption] = (),
        *,
        resolved: Resolved | None = None,
        author: User | None = None,
        permissions: Permissions | int = BASIC_PERMISSIONS,
        dm: bool = False,
    ) -> InteractionCreate:
        """A slash command invocation. ``name`` may be ``"group sub"`` for a subcommand."""
        top, nested = _nest(name, _options(options))
        data = InteractionData(id=self.snowflake(), name=top, type=_CHAT_INPUT, options=nested, resolved=resolved)
        return self.interaction(Interaction.APPLICATION_COMMAND, data, author=author, permissions=permissions, dm=dm)

    def autocomplete(
        self,
        name: str,
        focused: str,
        current: str = "",
        options: Mapping[str, OptionValue] | None = None,
        *,
        author: User | None = None,
        dm: bool = False,
    ) -> InteractionCreate:
        """An autocomplete request while the user types ``current`` into the option ``focused``."""
        leaf = _options(options or {})
        leaf.append(InteractionOption(name=focused, type=_STRING, value=current, focused=True))
        top, nested = _nest(name, leaf)
        data = InteractionData(id=self.snowflake(), name=top, type=_CHAT_INPUT, options=nested)
        return self.interaction(Interaction.AUTOCOMPLETE, data, author=author, dm=dm)

    def component(
        self,
        custom_id: str,
        *,
        values: Sequence[str] = (),
        component_type: int = _BUTTON,
        message: Message | None = None,
        author: User | None = None,
        dm: bool = False,
    ) -> InteractionCreate:
        """A click on a button, or with ``values`` a select menu choice, on ``message``.

        Without ``message`` the component sits on a fresh message from the bot.
        """
        data = InteractionData(custom_id=custom_id, component_type=component_type, values=list(values))
        message = message or self.bot_message()
        return self.interaction(Interaction.MESSAGE_COMPONENT, data, author=author, message=message, dm=dm)
