"""Runs a real :class:`~luna.Bot` against a fake Discord and records what it sends.

The bot is built by your own factory function, so it is exactly the class you ship, with its
cogs, checks, views and ``setup_hook``. Only the network is fake: REST goes to a loopback server
that answers like Discord, and gateway events are injected with :meth:`BotHarness.send`,
:meth:`BotHarness.slash`, :meth:`BotHarness.click` and friends. Each of those waits until every
task the event started has finished and returns an :class:`Outcome`.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Coroutine, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Self, override

import msgspec

from luna.events import Event, InteractionCreate, MessageCreate
from luna.models import InteractionOption, Message, MessagePayload, User
from luna.models.permissions import Permissions
from luna.runtime.bot import Bot
from luna.runtime.config import RestConfig
from luna.testing.factories import APPLICATION_ID, BASIC_PERMISSIONS, Factory, OptionValue
from luna.testing.fakes import FakeDiscord, Reply, not_found
from luna.testing.records import (
    CALLBACK,
    CHANNEL_MESSAGE,
    CHANNEL_MESSAGES,
    FOLLOWUP,
    MESSAGE,
    UPDATE_MESSAGE,
    WEBHOOK_MESSAGE,
    Choice,
    Followup,
    InteractionReply,
    MessageEdit,
    OtherRequest,
    Record,
    ResponseEdit,
    SentMessage,
    decode_payload,
    decode_reply,
    split_body,
)

__all__ = ("BotHarness", "FakeDiscordAPI", "Outcome", "UnhandledError")

_API_PREFIX = "/api/v10"


class UnhandledError(AssertionError):
    """The bot logged an exception while handling an injected event.

    Luna never lets a command or listener error escape into the event loop; it logs it instead.
    In a test that would pass silently, so a strict harness raises this with the original as
    ``__cause__``.
    """


class _Login(msgspec.Struct):
    id: int
    name: str
    owner: User
    bot: User


class _SessionStartLimit(msgspec.Struct):
    total: int = 1000
    remaining: int = 1000
    reset_after: int = 0
    max_concurrency: int = 1


class _GatewayBot(msgspec.Struct):
    url: str = "wss://gateway.invalid"
    shards: int = 1
    session_start_limit: _SessionStartLimit = msgspec.field(default_factory=_SessionStartLimit)


class _Resource(msgspec.Struct):
    type: int
    message: Message


class _CallbackResponse(msgspec.Struct):
    resource: _Resource


@dataclass(frozen=True, slots=True)
class _Origin:
    """Where an interaction came from, so webhook messages created for its token land in the right place."""

    channel_id: int
    guild_id: int | None
    message_id: int | None


_encoder = msgspec.json.Encoder()


def _ok(body: msgspec.Struct) -> Reply:
    return 200, {}, _encoder.encode(body)


@dataclass
class FakeDiscordAPI(FakeDiscord):
    """A :class:`FakeDiscord` that answers the routes a bot uses to reply, the way Discord does.

    Message-creating routes return a message with a fresh id, and each request becomes a typed
    :class:`~luna.testing.records.Record` in :attr:`records`. Unknown ``GET`` routes return 404
    and other unknown routes 204; :meth:`stub` sets a fixed answer for one route.
    """

    factory: Factory = field(default_factory=Factory)
    records: list[Record] = field(default_factory=list["Record"])
    stubs: dict[tuple[str, str], Reply] = field(default_factory=dict[tuple[str, str], Reply])
    origins: dict[str, _Origin] = field(default_factory=dict[str, _Origin])

    def stub(self, method: str, path: str, body: msgspec.Struct | bytes = b"", *, status: int = 200) -> None:
        """Answers ``method path`` (without ``/api/v10`` or a query string) with ``body`` from now on."""
        data = body if isinstance(body, bytes) else _encoder.encode(body)
        self.stubs[method.upper(), path] = (status, {}, data)

    def remember(self, interaction: InteractionCreate) -> None:
        message_id = interaction.message.id if interaction.message is not None else None
        channel_id = interaction.channel_id or self.factory.channel_id
        self.origins[interaction.token] = _Origin(channel_id, interaction.guild_id, message_id)

    def _message(
        self,
        payload: MessagePayload,
        *,
        channel_id: int,
        guild_id: int | None,
        id: int | None = None,  # noqa: A002 - mirrors the model field
    ) -> Message:
        return Message(
            id=id or self.factory.snowflake(),
            channel_id=channel_id,
            guild_id=guild_id,
            author=self.factory.bot_user,
            content=payload.content if isinstance(payload.content, str) else "",
            flags=payload.flags if isinstance(payload.flags, int) else 0,
            application_id=APPLICATION_ID,
        )

    def _origin(self, token: str) -> _Origin:
        return self.origins.get(token, _Origin(self.factory.channel_id, self.factory.guild_id, None))

    @override
    def respond(self, method: str, path: str, headers: dict[str, str], body: bytes) -> Reply:
        route = path.removeprefix(_API_PREFIX).split("?", 1)[0]
        if (stubbed := self.stubs.get((method, route))) is not None:
            self.records.append(OtherRequest(method, route, body))
            return stubbed
        try:
            return self._route(method, route, *split_body(headers, body))
        except (msgspec.DecodeError, msgspec.ValidationError) as e:
            # Discord rejects a malformed body with 400; so does the fake, and the record keeps it.
            self.records.append(OtherRequest(method, route, body))
            return 400, {}, _encoder.encode({"message": str(e), "code": 50035})

    def _route(self, method: str, route: str, body: bytes, files: tuple[str, ...]) -> Reply:  # noqa: PLR0911 - one return per route
        f = self.factory
        if method == "GET" and route == "/applications/@me":
            return _ok(_Login(id=APPLICATION_ID, name=f.bot_user.username, owner=f.owner, bot=f.bot_user))
        if method == "GET" and route == "/gateway/bot":
            return _ok(_GatewayBot())
        if method == "POST" and (m := CHANNEL_MESSAGES.fullmatch(route)):
            payload = decode_payload(body)
            created = self._message(payload, channel_id=int(m[1]), guild_id=f.guild_id)
            self.records.append(SentMessage(payload, int(m[1]), created.id, files))
            return _ok(created)
        if method == "PATCH" and (m := CHANNEL_MESSAGE.fullmatch(route)):
            payload = decode_payload(body)
            self.records.append(MessageEdit(payload, int(m[1]), int(m[2]), files))
            return _ok(self._message(payload, channel_id=int(m[1]), guild_id=f.guild_id, id=int(m[2])))
        if method == "POST" and (m := CALLBACK.fullmatch(route)):
            reply = decode_reply(int(m[1]), m[2], body, files)
            self.records.append(reply)
            if reply.type not in {MESSAGE, UPDATE_MESSAGE} or reply.message is None:
                return 204, {}, b""
            origin = self._origin(m[2])
            message_id = origin.message_id if reply.type == UPDATE_MESSAGE else None
            created = self._message(
                reply.message, channel_id=origin.channel_id, guild_id=origin.guild_id, id=message_id
            )
            return _ok(_CallbackResponse(_Resource(reply.type, created)))
        if method == "POST" and (m := FOLLOWUP.fullmatch(route)):
            payload = decode_payload(body)
            origin = self._origin(m[2])
            created = self._message(payload, channel_id=origin.channel_id, guild_id=origin.guild_id)
            self.records.append(Followup(payload, m[2], created.id, files))
            return _ok(created)
        if method == "PATCH" and (m := WEBHOOK_MESSAGE.fullmatch(route)):
            payload = decode_payload(body)
            message_id = None if m[3] == "@original" else int(m[3])
            self.records.append(ResponseEdit(payload, m[2], message_id, files))
            origin = self._origin(m[2])
            return _ok(self._message(payload, channel_id=origin.channel_id, guild_id=origin.guild_id, id=message_id))
        self.records.append(OtherRequest(method, route, body))
        return not_found(method, route) if method == "GET" else (204, {}, b"")


@dataclass(frozen=True, slots=True)
class Outcome:
    """What the bot did in response to one injected event."""

    records: tuple[Record, ...]
    """Every request, in the order the bot sent them."""
    errors: tuple[BaseException, ...] = ()
    """Exceptions the bot logged instead of raising; only non-empty with ``strict=False``."""

    def of[R](self, kind: type[R]) -> list[R]:
        return [r for r in self.records if isinstance(r, kind)]

    @property
    def messages(self) -> list[SentMessage]:
        return self.of(SentMessage)

    @property
    def replies(self) -> list[InteractionReply]:
        return self.of(InteractionReply)

    @property
    def followups(self) -> list[Followup]:
        return self.of(Followup)

    @property
    def edits(self) -> list[MessageEdit | ResponseEdit]:
        return [r for r in self.records if isinstance(r, MessageEdit | ResponseEdit)]

    @property
    def reply(self) -> InteractionReply:
        """The initial interaction response. Fails the test if there was none."""
        replies = self.replies
        assert replies, f"the bot did not respond to the interaction; it sent {self.records!r}"
        return replies[0]

    @property
    def texts(self) -> list[str]:
        """The text of every message the bot sent, edited in or followed up with, in order."""
        texts: list[str] = []
        for record in self.records:
            match record:
                case SentMessage() | MessageEdit() | Followup() | ResponseEdit() | InteractionReply():
                    if record.content is not None:
                        texts.append(record.content)
                case OtherRequest():
                    pass
        return texts

    @property
    def choices(self) -> list[Choice]:
        """The autocomplete suggestions sent. Fails the test if there was no autocomplete reply."""
        return list(self.reply.choices)


class _Collect(logging.Handler):
    def __init__(self) -> None:
        super().__init__(logging.ERROR)
        self.errors: list[BaseException] = []

    @override
    def emit(self, record: logging.LogRecord) -> None:
        if record.exc_info is not None and record.exc_info[1] is not None:
            self.errors.append(record.exc_info[1])


class BotHarness[B: Bot]:
    """A running bot wired to a :class:`FakeDiscordAPI`.

    ``make_bot`` receives the ``RestConfig`` that points at the fake and returns your bot::

        async with BotHarness(lambda rest: MyBot("token", prefix="!", rest=rest)) as h:
            outcome = await h.send("!ping")
            assert outcome.texts == ["pong"]

    Entering runs :meth:`~luna.Bot.prepare`, so ``setup_hook``, extensions and cogs load as in
    production, but no gateway connects. With ``strict`` (the default) an exception the bot logs
    while handling an event fails the test as :class:`UnhandledError`.
    """

    __slots__: tuple[str, ...] = ("_bot", "_make_bot", "discord", "factory", "strict", "timeout")

    factory: Factory
    discord: FakeDiscordAPI
    strict: bool
    timeout: float
    _make_bot: Callable[[RestConfig], B]
    _bot: B | None

    def __init__(
        self,
        make_bot: Callable[[RestConfig], B],
        *,
        factory: Factory | None = None,
        strict: bool = True,
        timeout: float = 5.0,
    ) -> None:
        self.factory = factory or Factory()
        self.discord = FakeDiscordAPI(factory=self.factory)
        self.strict = strict
        self.timeout = timeout
        self._make_bot = make_bot
        self._bot = None

    @property
    def bot(self) -> B:
        if self._bot is None:
            raise RuntimeError("the harness is not running; use it as an async context manager")
        return self._bot

    @property
    def records(self) -> list[Record]:
        """Everything the bot has sent since the harness started, setup included."""
        return self.discord.records

    async def __aenter__(self) -> Self:
        _ = await self.discord.__aenter__()
        self._bot = self._make_bot(self.discord.rest_config)
        try:
            await self._bot.prepare()
        except BaseException:
            await self.discord.__aexit__()
            raise
        return self

    async def __aexit__(self, *_: object) -> None:
        try:
            if self._bot is not None:
                await self._bot.close(keep_sessions=False)
        finally:
            await self.discord.__aexit__()

    async def send(self, content: str, *, author: User | None = None, dm: bool = False) -> Outcome:
        """A user posts ``content`` in the default channel (or a DM)."""
        return await self.inject(self.factory.message(content, author=author, dm=dm))

    async def slash(
        self,
        name: str,
        options: Mapping[str, OptionValue] | Sequence[InteractionOption] = (),
        *,
        author: User | None = None,
        permissions: Permissions | int = BASIC_PERMISSIONS,
        dm: bool = False,
    ) -> Outcome:
        """A user runs ``/name``. ``name`` may be ``"group sub"``; option types follow the Python values."""
        event = self.factory.slash(name, options, author=author, permissions=permissions, dm=dm)
        return await self.inject(event)

    async def autocomplete(
        self,
        name: str,
        focused: str,
        current: str = "",
        options: Mapping[str, OptionValue] | None = None,
        *,
        author: User | None = None,
    ) -> Outcome:
        """A user types ``current`` into the option ``focused`` of ``/name``. Read :attr:`Outcome.choices`."""
        return await self.inject(self.factory.autocomplete(name, focused, current, options, author=author))

    async def click(
        self,
        custom_id: str,
        *,
        values: Sequence[str] = (),
        message: Message | None = None,
        author: User | None = None,
    ) -> Outcome:
        """A user clicks the component ``custom_id`` (or picks ``values`` in a select) on ``message``."""
        kind = 3 if values else 2
        event = self.factory.component(custom_id, values=values, component_type=kind, message=message, author=author)
        return await self.inject(event)

    async def inject(self, event: MessageCreate | InteractionCreate) -> Outcome:
        """Delivers ``event`` as the gateway would: to listeners, then to commands or views."""
        bot = self.bot
        if isinstance(event, InteractionCreate):
            self.discord.remember(event)

        async def deliver() -> None:
            await bot.dispatch(event)
            if isinstance(event, MessageCreate):
                await bot.process_message(event)
            else:
                await bot.process_interaction(event)

        return await self._run(deliver())

    async def dispatch(self, event: Event) -> Outcome:
        """Runs only the listeners for ``event``; for any event type, including custom ones."""
        return await self._run(self.bot.dispatch(event))

    async def _run(self, work: Coroutine[None, None, None]) -> Outcome:
        start = len(self.discord.records)
        collect = _Collect()
        logger = logging.getLogger("luna")
        logger.addHandler(collect)
        before = asyncio.all_tasks()
        try:
            await asyncio.wait_for(work, self.timeout)
            await self._settle(before)
        finally:
            logger.removeHandler(collect)
        outcome = Outcome(tuple(self.discord.records[start:]), tuple(collect.errors))
        if self.strict and outcome.errors:
            error = outcome.errors[0]
            raise UnhandledError(f"the bot logged {type(error).__name__}: {error}") from error
        return outcome

    async def _settle(self, before: set[asyncio.Task[object]]) -> None:
        """Waits for tasks the event started, such as listeners, and the tasks those start in turn."""
        me = asyncio.current_task()
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.timeout
        while True:
            pending = {t for t in asyncio.all_tasks() if t not in before and t is not me and not self.discord.owns(t)}
            if not pending:
                return
            remaining = deadline - loop.time()
            if remaining <= 0:
                names = ", ".join(sorted(t.get_name() for t in pending))
                raise TimeoutError(f"tasks still running after {self.timeout}s: {names}")
            _ = await asyncio.wait(pending, timeout=remaining)
