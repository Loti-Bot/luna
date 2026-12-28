"""The bot: owns the REST client, cache, shards, command tree and background tasks."""

from __future__ import annotations

import asyncio
import contextlib
import importlib
import logging
import os
import signal
import sys
import time
from collections.abc import Awaitable, Callable, Coroutine, Iterable, Sequence
from dataclasses import dataclass
from datetime import time as dt_time
from pathlib import Path
from types import ModuleType
from typing import TYPE_CHECKING, Self, cast

import msgspec

from luna._native import (
    Cache,
    GatewayEvent,
    RestClient,
    SessionState,
    ShardManager,
    SnapshotInfo,
    decode_snapshot,
    encode_snapshot,
    load_snapshot,
    save_snapshot,
)
from luna._native import RedisStore as NativeRedis
from luna.cache import CachePolicy
from luna.cluster.budget import RestBudget
from luna.cluster.mesh import ClusterClient, MeshSettings
from luna.cluster.worker import run_worker, supervised
from luna.commands import (
    Check,
    CheckFailure,
    Cog,
    Command,
    CommandError,
    CommandInvokeError,
    CommandTree,
    Context,
    ContextMenu,
    Group,
)
from luna.commands import (
    command as _command,
)
from luna.commands import (
    group as _group,
)
from luna.commands import (
    hybrid_command as _hybrid_command,
)
from luna.commands import (
    hybrid_group as _hybrid_group,
)
from luna.commands import (
    slash_command as _slash_command,
)
from luna.commands.app import build_payloads, payloads_equal
from luna.commands.core import Callback
from luna.commands.view import StringView
from luna.errors import LunaError, SnapshotError
from luna.events import (
    DISPATCH_EVENTS,
    AnyListener,
    Event,
    GatewayDispatch,
    InteractionCreate,
    Listener,
    LoopBlocked,
    MessageCreate,
    ShardStatus,
)
from luna.metrics import MetricsSink, MultiSink, NullSink
from luna.models import AllowedMentions, Interaction, InteractionOption, User
from luna.models._state import bind
from luna.rest import HTTPClient, Route
from luna.rest.transport import query
from luna.rest.urgency import urgent
from luna.runtime.config import Presence, RestConfig, ShardConfig, SnapshotConfig, WatchdogConfig
from luna.runtime.intents import Intents
from luna.runtime.watchdog import BlockReport, LoopWatchdog
from luna.tasks import JobStore, JobType, Loop, RedisStore, Scheduler
from luna.tasks.loop import schedule_from
from luna.views import View, ViewStore
from luna.voice.manager import VoiceManager

if TYPE_CHECKING:
    from luna.jishaku import Jishaku, JishakuConfig

__all__ = ("Bot",)

_log = logging.getLogger("luna")

type PrefixResolver = Callable[[Bot, MessageCreate], Awaitable[Sequence[str]]]
type Handler[E] = Callable[[E], Awaitable[None]]

_AUTOCOMPLETE_RESULT = 8


class _AutocompleteChoice(msgspec.Struct):
    name: str
    value: str | int | float


class _AutocompleteData(msgspec.Struct):
    choices: list[_AutocompleteChoice]


class _AutocompleteResponse(msgspec.Struct):
    type: int
    data: _AutocompleteData


@dataclass(slots=True)
class _RestCounters:
    requests: int = 0
    rate_limited: int = 0
    client_errors: int = 0
    server_errors: int = 0
    halted: int = 0


def _env_ints(name: str) -> list[int] | None:
    raw = os.environ.get(name)
    if not raw:
        return None
    return [int(part) for part in raw.split(",") if part.strip()]


def _may_be_command(message: MessageCreate, prefixes: tuple[str, ...]) -> bool:
    """Repeats the first checks of :meth:`Bot.process_message`, to avoid spawning a task for plain chat."""
    return not message.author.bot and message.webhook_id is None and message.content.startswith(prefixes)


class Bot:
    """A Discord bot.

    ``Bot(token, intents=..., prefix="!")`` then ``bot.run()``. For process-level control
    use ``await bot.prepare()``, ``await bot.connect()`` and ``await bot.wait_closed()``,
    which is what :mod:`luna.cluster` workers do.
    """

    token: str
    intents: Intents
    tree: CommandTree
    shard_config: ShardConfig
    snapshot_config: SnapshotConfig | None
    presence: Presence | None
    sync_on_start: bool
    owner_ids: frozenset[int]
    """Who :func:`luna.commands.is_owner` lets through. Assign a new set to change owners at runtime."""
    _owners_from_application: bool
    _prefix: str | Sequence[str] | PrefixResolver | None
    _mention_prefix: bool
    _rest: HTTPClient
    _cache: Cache
    _cache_policy: CachePolicy
    _metrics: MetricsSink
    _metered: bool
    _prefix_key: object
    _prefix_sorted: tuple[str, ...]
    _watchdog_config: WatchdogConfig | None
    _watchdog: LoopWatchdog | None
    _allowed_mentions: AllowedMentions
    _listeners: dict[str, list[AnyListener]]
    _decoders: dict[str, msgspec.json.Decoder[GatewayDispatch]]
    _cogs: dict[str, Cog[Self]]
    _cog_parts: dict[str, tuple[list[Command], list[AnyListener], list[Loop], list[JobType[object]]]]
    _loops: list[Loop]
    _views: ViewStore[Self]
    _scheduler: Scheduler
    _live: bool
    _voice: VoiceManager | None
    _extensions: dict[str, ModuleType]
    _jishaku_option: bool | JishakuConfig
    _redis_url: str | None
    _redis_prefix: str
    _redis: NativeRedis | None
    _cluster: ClusterClient
    _budget: RestBudget | None
    _manager: ShardManager | None
    _application_id: int | None
    _shard_count: int
    _shard_ids: list[int]
    _max_concurrency: int
    _slots: asyncio.Semaphore
    _tasks: set[asyncio.Task[None]]
    _notices: set[asyncio.Future[None]]
    _background: list[asyncio.Task[None]]
    _dispatcher: asyncio.Task[None] | None
    _closed: asyncio.Event
    _closing: bool
    _frozen: bool
    _rest_seen: _RestCounters
    _events_seen: dict[str, tuple[int, int]]
    _session_start: tuple[int, int, float]

    def __init__(  # noqa: PLR0915 - one statement per attribute
        self,
        token: str,
        *,
        intents: Intents | None = None,
        prefix: str | Sequence[str] | PrefixResolver | None = None,
        mention_prefix: bool = True,
        cache: CachePolicy | None = None,
        shards: ShardConfig | None = None,
        rest: RestConfig | None = None,
        metrics: MetricsSink | Sequence[MetricsSink] | None = None,
        watchdog: WatchdogConfig | None = None,
        snapshot: SnapshotConfig | None = None,
        redis_url: str | None = None,
        redis_prefix: str = "luna",
        allowed_mentions: AllowedMentions | None = None,
        max_concurrent_handlers: int = 1000,
        sync_commands: bool = True,
        case_insensitive: bool = True,
        presence: Presence | None = None,
        job_store: JobStore | None = None,
        max_concurrent_jobs: int = 64,
        owner_ids: Iterable[int] | None = None,
        jishaku: bool | JishakuConfig = False,
    ) -> None:
        rest = rest or RestConfig()
        # The global limit is per token, so every worker of a supervisor splits it; the invalid
        # request ban is per IP, so only the workers on this host split that one.
        workers = max(1, int(os.environ.get("LUNA_CLUSTER_COUNT", "1")))
        host_workers = max(1, int(os.environ.get("LUNA_HOST_CLUSTER_COUNT", str(workers))))
        global_total = int(os.environ.get("LUNA_GLOBAL_PER_SECOND", "0")) or rest.global_per_second

        self.token = token
        self.intents = intents if intents is not None else Intents.default()
        self._prefix = prefix
        self._mention_prefix = mention_prefix
        # Without explicit owners, prepare() reads them from the application.
        self.owner_ids = frozenset(owner_ids or ())
        self._owners_from_application = owner_ids is None

        self._cache_policy = cache or CachePolicy()
        self._cache = Cache(self._cache_policy.to_native())
        self._rest = HTTPClient(
            RestClient(
                token,
                base_url=rest.base_url,
                global_per_second=max(1, global_total // workers),
                invalid_limit=max(1, 10_000 // host_workers),
                invalid_warn_ratio=rest.invalid_warn_ratio,
                invalid_halt_ratio=rest.invalid_halt_ratio,
                max_retries=rest.max_retries,
                timeout=rest.timeout,
            )
        )

        if metrics is None:
            self._metrics = NullSink()
        elif isinstance(metrics, Sequence):
            self._metrics = MultiSink(metrics)
        else:
            self._metrics = metrics
        # Handlers and commands skip timing and label building when nothing would receive them.
        self._metered = not isinstance(self._metrics, NullSink)

        self._prefix_key = None
        self._prefix_sorted = ()
        self._watchdog_config = watchdog if watchdog is not None else WatchdogConfig()
        self._watchdog = None
        self.shard_config = shards or ShardConfig()
        self.snapshot_config = snapshot
        self.presence = presence
        self.sync_on_start = sync_commands
        self._allowed_mentions = allowed_mentions or AllowedMentions.users_only()
        # Model methods (message.reply(), member.ban(), ...) call through this client.
        _ = bind(self._rest, self._allowed_mentions)

        self.tree = CommandTree(case_insensitive=case_insensitive)
        self._listeners = {}
        self._decoders = {}
        self._cogs = {}
        self._cog_parts = {}
        self._loops = []
        self._views = ViewStore()
        self._checks: list[Check] = []
        self._scheduler = Scheduler(
            job_store,
            shards=lambda: (self._shard_ids, self._shard_count),
            max_concurrency=max_concurrent_jobs,
            metrics=self._metrics,
        )
        self._live = False
        self._voice = None
        self._extensions = {}
        self._jishaku_option = jishaku

        self._redis_url = redis_url
        self._redis_prefix = redis_prefix
        self._redis = None
        self._cluster = ClusterClient(lambda: (self._shard_ids, self._shard_count), settings=MeshSettings.from_env())
        self._budget = (
            RestBudget(self._cluster, self._rest.native, global_total) if rest.shared_budget and workers > 1 else None
        )

        self._manager = None
        self._application_id = None
        self._shard_count = 0
        self._shard_ids = []
        self._max_concurrency = 1

        self._slots = asyncio.Semaphore(max_concurrent_handlers)
        self._tasks = set()
        self._notices = set()
        self._background = []
        self._dispatcher = None
        self._closed = asyncio.Event()
        self._closing = False
        self._frozen = False
        self._rest_seen = _RestCounters()
        self._events_seen = {}
        self._session_start = (1000, 1000, 0.0)

    @property
    def mention_prefix(self) -> bool:
        """Whether ``@bot command`` works as a prefix. Can be changed at runtime."""
        return self._mention_prefix

    @mention_prefix.setter
    def mention_prefix(self, enabled: bool) -> None:
        self._mention_prefix = enabled
        self._update_event_filter()

    @property
    def rest(self) -> HTTPClient:
        return self._rest

    @property
    def cache(self) -> Cache:
        return self._cache

    @property
    def metrics(self) -> MetricsSink:
        return self._metrics

    @property
    def allowed_mentions(self) -> AllowedMentions:
        return self._allowed_mentions

    @property
    def application_id(self) -> int:
        if self._application_id is None:
            raise LunaError("application_id is known after prepare()")
        return self._application_id

    @property
    def shards(self) -> ShardManager:
        if self._manager is None:
            raise LunaError("shards exist after connect()")
        return self._manager

    @property
    def voice(self) -> VoiceManager:
        """Voice connections: ``await bot.voice.join(guild_id, channel_id)``. See :mod:`luna.voice`."""
        if self._voice is None:
            self._voice = VoiceManager(self)
        return self._voice

    @property
    def cluster(self) -> ClusterClient:
        """Requests and messages to the bot's other clusters. See :mod:`luna.cluster.mesh`."""
        return self._cluster

    @property
    def rest_budget(self) -> RestBudget | None:
        """How this cluster shares the global REST limit, or ``None`` when it runs alone."""
        return self._budget

    @property
    def scheduler(self) -> Scheduler:
        """Jobs scheduled at runtime, kept in ``job_store`` until they run. See :mod:`luna.tasks.scheduler`."""
        return self._scheduler

    @property
    def shard_ids(self) -> list[int]:
        return list(self._shard_ids)

    @property
    def shard_count(self) -> int:
        return self._shard_count

    def set_cache_policy(self, policy: CachePolicy) -> None:
        """Applies a new cache policy immediately; shrinking limits evicts right away."""
        self._cache_policy = policy
        self._cache.set_policy(policy.to_native())

    def listen[E: Event](self, event_type: type[E]) -> Callable[[Handler[E]], Handler[E]]:
        def decorator(fn: Handler[E]) -> Handler[E]:
            self.add_listener(Listener(event_type, fn))
            return fn

        return decorator

    def add_listener(self, listener: AnyListener) -> None:
        self._listeners.setdefault(listener.event_name, []).append(listener)
        self._update_event_filter()

    def remove_listener(self, listener: AnyListener) -> None:
        handlers = self._listeners.get(listener.event_name, [])
        self._listeners[listener.event_name] = [handler for handler in handlers if handler is not listener]
        self._update_event_filter()

    def _wanted_events(self) -> list[str]:
        names = {name for name, handlers in self._listeners.items() if handlers and name in DISPATCH_EVENTS}
        if self._prefix is not None or self.mention_prefix:
            names.add(MessageCreate.__event_name__)
        names.add(InteractionCreate.__event_name__)
        return sorted(names)

    def _update_event_filter(self) -> None:
        if self._manager is None:
            return

        self._manager.set_event_names(self._wanted_events())

        if self._listeners.get(MessageCreate.__event_name__) or type(self).process_message is not Bot.process_message:
            # Listeners and a custom process_message see every message, so none can be dropped.
            self._manager.clear_message_filter()
            return

        self._manager.set_message_filter(self._static_prefixes(), mention=self.mention_prefix)

    def _static_prefixes(self) -> list[str] | None:
        """The prefixes Rust can match without asking Python, or None when they are resolved
        per message: by a resolver function or an overridden :meth:`get_prefixes`."""
        if type(self).get_prefixes is not Bot.get_prefixes:
            return None

        match self._prefix:
            case None:
                return []
            case str() as prefix:
                return [prefix]
            case Sequence() as prefixes:
                return list(prefixes)
            case _:
                return None

    async def dispatch(self, event: Event) -> None:
        """Runs every listener for ``event``. Built-in and custom event types work the same way."""
        for listener in self._listeners.get(event.__event_name__, ()):
            await self._spawn(listener.invoke(event), event.__event_name__)

    def add_command(self, cmd: Command) -> Command:
        self.tree.add(cmd)
        return cmd

    def remove_command(self, cmd: Command) -> None:
        self.tree.remove(cmd)

    def command(
        self, name: str | None = None, *, description: str = "", aliases: Sequence[str] = ()
    ) -> Callable[[Callback], Command]:
        def decorator(fn: Callback) -> Command:
            return self.add_command(_command(name, description=description, aliases=aliases)(fn))

        return decorator

    def slash_command(self, name: str | None = None, *, description: str = "") -> Callable[[Callback], Command]:
        def decorator(fn: Callback) -> Command:
            return self.add_command(_slash_command(name, description=description)(fn))

        return decorator

    def hybrid_command(
        self, name: str | None = None, *, description: str = "", aliases: Sequence[str] = ()
    ) -> Callable[[Callback], Command]:
        def decorator(fn: Callback) -> Command:
            return self.add_command(_hybrid_command(name, description=description, aliases=aliases)(fn))

        return decorator

    def group(
        self, name: str | None = None, *, description: str = "", invoke_without_command: bool = False
    ) -> Callable[[Callback], Group]:
        def decorator(fn: Callback) -> Group:
            cmd = _group(name, description=description, invoke_without_command=invoke_without_command)(fn)
            _ = self.add_command(cmd)
            return cmd

        return decorator

    def hybrid_group(self, name: str | None = None, *, description: str = "") -> Callable[[Callback], Group]:
        def decorator(fn: Callback) -> Group:
            cmd = _hybrid_group(name, description=description)(fn)
            _ = self.add_command(cmd)
            return cmd

        return decorator

    @property
    def cogs(self) -> dict[str, Cog[Self]]:
        return dict(self._cogs)

    async def add_cog(self, cog: Cog[Self]) -> None:
        name = cog.qualified_name
        if name in self._cogs:
            raise LunaError(f"a cog named {name!r} is already loaded")

        await cog.cog_load()
        commands = cog.bound_commands()
        listeners: list[AnyListener] = list(cog.bound_listeners())
        added: list[Command] = []

        try:
            for cmd in commands:
                self.tree.add(cmd)
                added.append(cmd)
        except ValueError:
            for cmd in added:
                self.tree.remove(cmd)
            await cog.cog_unload()
            raise

        for listener in listeners:
            self.add_listener(listener)

        loops = cog.bound_loops()
        jobs = cog.bound_jobs()
        for job_type in jobs:
            self._scheduler.register(job_type)

        self._cogs[name] = cog
        self._cog_parts[name] = (commands, listeners, loops, jobs)

        if self._live:
            for task in loops:
                self._start_loop(task)

    async def remove_cog(self, name: str) -> Cog[Self] | None:
        cog = self._cogs.pop(name, None)
        if cog is None:
            return None

        commands, listeners, loops, jobs = self._cog_parts.pop(name)
        for task in loops:
            await task.stop()
        for job_type in jobs:
            self._scheduler.unregister(job_type)
        for cmd in commands:
            self.tree.remove(cmd)
        for listener in listeners:
            self.remove_listener(listener)

        await cog.cog_unload()
        return cog

    async def load_extension(self, name: str) -> None:
        """Imports ``name`` and awaits its ``setup(bot)`` coroutine."""
        if name in self._extensions:
            raise LunaError(f"extension {name!r} is already loaded")

        module = importlib.import_module(name)
        setup = cast("Callable[[Bot], Awaitable[None]] | None", module.__dict__.get("setup"))
        if setup is None:
            raise LunaError(f"extension {name!r} has no setup(bot) function")

        await setup(self)
        self._extensions[name] = module

    async def unload_extension(self, name: str) -> None:
        module = self._extensions.pop(name, None)
        if module is None:
            return

        for cog_name, cog in list(self._cogs.items()):
            if type(cog).__module__ == module.__name__:
                _ = await self.remove_cog(cog_name)

        teardown = cast("Callable[[Bot], Awaitable[None]] | None", module.__dict__.get("teardown"))
        if teardown is not None:
            await teardown(self)

        _ = sys.modules.pop(name, None)

    @property
    def extensions(self) -> dict[str, ModuleType]:
        return dict(self._extensions)

    async def reload_extension(self, name: str) -> None:
        """Swaps an extension's code in place. Shards stay connected throughout."""
        await self.unload_extension(name)
        await self.load_extension(name)

    @property
    def jishaku(self) -> Jishaku | None:
        """The loaded ``jsk`` cog, or None while it is off."""
        from luna.jishaku import Jishaku  # noqa: PLC0415 - the cog imports this module

        cog = self._cogs.get(Jishaku.__cog_name__)
        return cog if isinstance(cog, Jishaku) else None

    async def enable_jishaku(self, config: JishakuConfig | None = None) -> None:
        """Adds the owner-only ``jsk`` commands (see :mod:`luna.jishaku`), replacing a loaded copy.

        Without ``config`` the settings come from ``LUNA_JISHAKU_*`` environment variables.
        """
        from luna.jishaku import Jishaku  # noqa: PLC0415 - the cog imports this module

        await self.disable_jishaku()
        await self.add_cog(Jishaku(self, config))

    async def disable_jishaku(self) -> None:
        if self.jishaku is not None:
            _ = await self.remove_cog(self.jishaku.qualified_name)

    def add_view(self, view: View[Self], *, message_id: int | None = None) -> None:
        """Routes clicks on ``view``'s components to it, including on messages sent before a restart.

        Call it in :meth:`setup_hook` (or a cog's ``cog_load``) so it is in place before events
        arrive. ``message_id`` limits the view to one message, ahead of views registered for all.
        """
        self._views.add(view, message_id=message_id)

    def remove_view(self, view: View[Self], *, message_id: int | None = None) -> None:
        self._views.remove(view, message_id=message_id)

    def add_check(self, predicate: Check) -> None:
        """Runs ``predicate`` before every command, ahead of the command's own checks.

        Return ``False`` (or raise a :class:`~luna.commands.CheckFailure`) to stop the command; the
        failure goes to :meth:`on_command_error` like any other check.
        """
        self._checks.append(predicate)

    def remove_check(self, predicate: Check) -> None:
        self._checks.remove(predicate)

    async def _run_global_checks(self, ctx: Context[Self]) -> None:
        for predicate in self._checks:
            outcome = predicate(ctx)
            passed = outcome if isinstance(outcome, bool) else await outcome
            if not passed:
                raise CheckFailure("a global check failed")

    async def setup_hook(self) -> None:
        """Runs once in :meth:`prepare`, before shards connect. Load extensions here."""

    async def on_command_error(self, ctx: Context[Self], error: CommandError) -> None:
        """Called for errors no command or cog handler dealt with. Override to customise."""
        if isinstance(error, CommandInvokeError):
            _log.error("command %s raised", ctx.command.qualified_name, exc_info=error.original)
            return

        with contextlib.suppress(LunaError):
            _ = await ctx.send(str(error), ephemeral=True)

    async def get_prefixes(self, message: MessageCreate) -> list[str]:
        prefixes: list[str] = []
        match self._prefix:
            case None:
                pass
            case str() as prefix:
                prefixes.append(prefix)
            case Sequence() as static_prefixes:
                prefixes.extend(static_prefixes)
            case resolver:
                prefixes.extend(await resolver(self, message))

        if self.mention_prefix and self._application_id is not None:
            me = self._cache.current_user()
            if me is not None:
                prefixes.extend((f"<@{me.id}> ", f"<@!{me.id}> "))

        return prefixes

    async def prepare(self) -> None:
        """Logs in over REST, resolves sharding and runs :meth:`setup_hook`. No gateway yet."""
        app = await self._rest.get_current_application()
        self._application_id = app.id
        if self._owners_from_application:
            self.owner_ids = app.owner_ids

        gateway = await self._rest.get_gateway_bot()
        limit = gateway.session_start_limit
        self._max_concurrency = limit.max_concurrency
        self._session_start = (limit.total, limit.remaining, limit.reset_after / 1000)
        self._shard_count = int(os.environ.get("LUNA_SHARD_COUNT", "0")) or self.shard_config.count or gateway.shards
        own_ids = _env_ints("LUNA_SHARD_IDS") or self.shard_config.ids
        self._shard_ids = sorted(set(own_ids)) if own_ids is not None else list(range(self._shard_count))

        if self._redis_url is not None:
            self._redis = await NativeRedis.connect(self._redis_url, self._redis_prefix)
            if isinstance(self._scheduler.store, RedisStore):
                self._scheduler.store.attach(self._redis)

        await self._metrics.start()
        await self._cluster.start()
        # Without a mesh node there is nobody to share with; the even split stays.
        if self._budget is not None and self._cluster.address is not None:
            self._budget.start()

        match self._jishaku_option:
            case False:
                pass
            case True:
                await self.enable_jishaku()
            case config:
                await self.enable_jishaku(config)

        await self.setup_hook()

    async def restore_snapshot(self) -> list[SessionState]:
        """Loads the configured snapshot into the cache. Returns sessions still worth resuming."""
        config = self.snapshot_config
        if config is None:
            return []

        try:
            snapshot = await self._read_snapshot(config)
        except SnapshotError as error:
            _log.warning("ignoring unreadable snapshot: %s", error)
            return []
        if snapshot is None:
            return []

        if snapshot.shard_count != self._shard_count:
            # After a reshard most of these guilds belong to other processes, and nothing would ever
            # evict them: guilds never expire and Discord sends no delete. Fresh identifies resend ours.
            self._cache.clear_all()
            _log.info(
                "dropped a snapshot taken with %d shards; now running %d", snapshot.shard_count, self._shard_count
            )
            return []

        _log.info("restored cache snapshot taken %.1fs ago", snapshot.age)
        return [session for session in snapshot.sessions if session.shard_id in self._shard_ids]

    async def _read_snapshot(self, config: SnapshotConfig) -> SnapshotInfo | None:
        if config.redis_key is not None and self._redis is not None:
            raw = await self._redis.get_bytes(config.redis_key)
            if raw is None:
                return None
            return decode_snapshot(
                raw, self._cache, max_bytes=config.max_bytes, max_session_age=config.max_session_age, key=config.key
            )

        if config.path is None or not config.path.exists():
            return None
        return await load_snapshot(
            config.path,
            self._cache,
            max_bytes=config.max_bytes,
            max_session_age=config.max_session_age,
            key=config.key,
        )

    @property
    def snapshot_key(self) -> bytes | None:
        """The key snapshots are signed with, also used for the handoff snapshot between workers."""
        return self.snapshot_config.key if self.snapshot_config is not None else None

    async def write_snapshot(self, sessions: Sequence[SessionState] = ()) -> None:
        config = self.snapshot_config
        if config is None:
            return

        if config.redis_key is not None and self._redis is not None:
            snapshot = encode_snapshot(self._cache, sessions, self._shard_count, key=config.key)
            await self._redis.put_bytes(config.redis_key, snapshot)

        if config.path is not None:
            config.path.parent.mkdir(parents=True, exist_ok=True)
            _ = await save_snapshot(config.path, self._cache, sessions, self._shard_count, key=config.key)

    async def _saved_sessions(self) -> list[SessionState]:
        restored = await self.restore_snapshot()
        if self._redis is None:
            return restored
        return await self._redis.take_sessions(self._shard_ids, self._shard_count) or restored

    async def connect(self, sessions: Sequence[SessionState] | None = None, *, dispatch: bool = True) -> None:
        """Starts the shards and the dispatch loop.

        ``sessions`` resume existing gateway sessions instead of identifying; by default they
        come from Redis (if configured) or the snapshot. With ``dispatch=False`` shards fill
        the cache but deliver no events until :meth:`set_dispatch` turns delivery on.
        """
        if self._manager is not None:
            raise LunaError("already connected")
        if sessions is None:
            sessions = await self._saved_sessions()

        total, remaining, reset_after = self._session_start
        config = self.shard_config
        self._manager = ShardManager(
            self.token,
            int(self.intents),
            self._shard_ids,
            self._shard_count,
            gateway_url="wss://gateway.discord.gg",
            max_concurrency=self._max_concurrency,
            session_start_total=total,
            session_start_remaining=remaining,
            session_start_reset_after=reset_after,
            identify_reserve=config.identify_reserve,
            large_threshold=config.large_threshold,
            presence=self.presence.to_json() if self.presence is not None else None,
            compress=config.compress,
            compression=config.compression,
            max_message_size=config.max_message_size,
            event_buffer=config.event_buffer,
            cache=self._cache,
            redis=self._redis,
        )
        self._events_seen = {}
        self._update_event_filter()
        self._manager.set_dispatch(dispatch)
        self._manager.start(list(sessions))

        self._start_watchdog()
        self._background.extend(
            (
                asyncio.create_task(self._sweep_loop(), name="luna-cache-sweep"),
                asyncio.create_task(self._stats_loop(), name="luna-stats"),
            )
        )
        if self.sync_on_start and 0 in self._shard_ids:
            # REST only, so shards need not wait for it; a rate-limited upload can take minutes.
            self._background.append(asyncio.create_task(self._sync_on_start(), name="luna-command-sync"))
        if self.snapshot_config is not None and self.snapshot_config.interval:
            self._background.append(asyncio.create_task(self._snapshot_loop(), name="luna-snapshot"))

        self._dispatcher = asyncio.create_task(self._dispatch_loop(), name="luna-dispatch")
        _log.info("connecting shards %s of %d", _ranges(self._shard_ids), self._shard_count)
        self._set_live(dispatch)

    def is_owner(self, user_id: int) -> bool:
        return user_id in self.owner_ids

    async def on_supervisor_command(self, name: str, args: Sequence[str]) -> str:
        """Answers an operator command forwarded by :meth:`luna.cluster.Supervisor.forward`.

        Override to add commands. The returned text is shown to the operator; raise to report a failure.
        """
        del args
        raise LunaError(f"unknown command {name!r}")

    def set_dispatch(self, enabled: bool) -> None:
        """Turns event delivery on or off. Loops and scheduled jobs run only while it is on."""
        self.shards.set_dispatch(enabled)
        self._set_live(enabled)

    def loop(
        self,
        *,
        seconds: float = 0,
        minutes: float = 0,
        hours: float = 0,
        time: dt_time | Sequence[dt_time] | None = None,
        count: int | None = None,
        now: bool = True,
        shard: int | None = None,
    ) -> Callable[[Callable[[], Awaitable[None]]], Loop]:
        """Runs a coroutine function on a schedule while the bot is live; see :mod:`luna.tasks`."""
        schedule = schedule_from(seconds=seconds, minutes=minutes, hours=hours, at=time)

        def decorator(fn: Callable[[], Awaitable[None]]) -> Loop:
            task = Loop(fn, schedule, name=fn.__name__, count=count, now=now, shard=shard)
            self.add_loop(task)
            return task

        return decorator

    def add_loop(self, task: Loop) -> None:
        self._loops.append(task)
        if self._live:
            self._start_loop(task)

    async def remove_loop(self, task: Loop) -> None:
        with contextlib.suppress(ValueError):
            self._loops.remove(task)
        await task.stop()

    def _all_loops(self) -> list[Loop]:
        return [*self._loops, *(task for _, _, loops, _ in self._cog_parts.values() for task in loops)]

    def _set_live(self, live: bool) -> None:
        if live == self._live:
            return
        self._live = live

        if not live:
            self._scheduler.pause()
            for task in self._all_loops():
                task.cancel()
            return

        self._scheduler.start()
        for task in self._all_loops():
            self._start_loop(task)

    def _start_loop(self, task: Loop) -> None:
        if task.shard is not None and task.shard not in self._shard_ids:
            return
        task.on_error(self._loop_error)
        task.start()

    def _loop_error(self, task: Loop, error: Exception) -> None:
        self._metrics.increment("luna_loop_errors_total", labels={"loop": task.name})
        _log.error("loop %s raised", task.name, exc_info=error)

    async def _stop_loops(self) -> None:
        self._live = False
        for task in self._all_loops():
            await task.stop()
        await self._scheduler.stop()

    async def start(self) -> None:
        await self.prepare()
        await self.connect()
        await self.wait_closed()

    async def wait_closed(self) -> None:
        _ = await self._closed.wait()

    def run(self) -> None:
        """Runs until interrupted. SIGINT/SIGTERM close cleanly.

        Under :mod:`luna.cluster` (``LUNA_SUPERVISED=1``) the supervisor drives the lifecycle.
        """
        if supervised():
            asyncio.run(run_worker(self))
            return

        async def main() -> None:
            loop = asyncio.get_running_loop()
            for stop_signal in (signal.SIGINT, signal.SIGTERM):
                with contextlib.suppress(NotImplementedError, RuntimeError):
                    loop.add_signal_handler(stop_signal, lambda: asyncio.ensure_future(self.close()))

            try:
                await self.start()
            finally:
                await self.close()

        with contextlib.suppress(KeyboardInterrupt):
            asyncio.run(main())

    async def handoff(self, snapshot_path: Path | None = None) -> list[SessionState]:
        """Stops the shards without ending their sessions and returns them for another process.

        Events already received are still handled here; Discord replays everything after the
        returned sequence numbers to whichever process resumes. The cache and sessions go to
        ``snapshot_path`` if given, otherwise to the configured snapshot.
        """
        manager = self.shards
        await self._stop_loops()
        if self._voice is not None:
            await self._voice.leave_all()

        sessions = await manager.freeze()
        self._frozen = True
        if self._redis is not None:
            await self._redis.save_sessions(sessions)
        await self._drain()

        if snapshot_path is not None:
            _ = await save_snapshot(snapshot_path, self._cache, sessions, self._shard_count, key=self.snapshot_key)
        else:
            await self.write_snapshot(sessions)
        return sessions

    async def close(self, *, keep_sessions: bool | None = None) -> None:
        """Stops the bot.

        With ``keep_sessions`` (the default when a snapshot or Redis is configured) the
        gateway sessions stay alive and are saved so the next start resumes them. Otherwise
        shards close with code 1000 and the sessions end.
        """
        if self._closing:
            return
        self._closing = True

        if keep_sessions is None:
            keep_sessions = self.snapshot_config is not None or self._redis is not None

        try:
            await self._stop_loops()
            if self._voice is not None and self._manager is not None and not self._frozen:
                await self._voice.leave_all()
            if self._manager is not None and not self._frozen:
                await self._stop_shards(self._manager, keep_sessions=keep_sessions)

            for task in self._background:
                _ = task.cancel()
            for task in self._background:
                with contextlib.suppress(asyncio.CancelledError):
                    await task

            if self._watchdog is not None:
                self._watchdog.stop()
            if self._budget is not None:
                await self._budget.stop()
            # Last, so a frozen worker keeps answering other clusters until it exits.
            await self._cluster.close()
            await self._metrics.close()
        finally:
            self._closed.set()

    async def _stop_shards(self, manager: ShardManager, *, keep_sessions: bool) -> None:
        if keep_sessions:
            _ = await self.handoff()
            return

        await manager.shutdown()
        await self._drain()
        await self.write_snapshot()

    async def _drain(self) -> None:
        if self._dispatcher is not None:
            with contextlib.suppress(asyncio.CancelledError):
                await self._dispatcher
            self._dispatcher = None
        if self._tasks:
            _ = await asyncio.wait(self._tasks, timeout=30)

    async def _spawn(self, coro: Coroutine[None, None, None], label: str) -> None:
        """Runs a handler as a task. Waits for a free slot first, which backs pressure up
        through the event queue to the shards instead of growing memory without bound."""
        _ = await self._slots.acquire()
        task = asyncio.create_task(self._guard(coro, label))
        self._tasks.add(task)
        task.add_done_callback(self._finished)

    def _finished(self, task: asyncio.Task[None]) -> None:
        self._tasks.discard(task)
        self._slots.release()

    async def _guard(self, coro: Coroutine[None, None, None], label: str) -> None:
        started = time.perf_counter() if self._metered else 0.0
        try:
            await coro
        except Exception:  # noqa: BLE001 - a failing listener is logged and counted, never fatal
            self._metrics.increment("luna_handler_errors_total", labels={"event": label})
            _log.exception("handler for %s raised", label)
        finally:
            if self._metered:
                self._metrics.observe("luna_handler_duration_seconds", time.perf_counter() - started, {"event": label})

    def _decoder(self, name: str) -> msgspec.json.Decoder[GatewayDispatch] | None:
        decoder = self._decoders.get(name)
        if decoder is not None:
            return decoder

        event_type = DISPATCH_EVENTS.get(name)
        if event_type is None:
            return None

        decoder = self._decoders[name] = msgspec.json.Decoder(cast("type[GatewayDispatch]", event_type), strict=False)
        return decoder

    async def _dispatch_loop(self) -> None:
        # Listeners run in tasks created from here, so they see this bot even if another was bound later.
        _ = bind(self._rest, self._allowed_mentions)
        manager = self.shards
        while events := await manager.next_events(512):
            for event in events:
                if event.is_dispatch:
                    await self._on_dispatch(event)
                else:
                    await self._on_status(event)

    async def _on_status(self, event: GatewayEvent) -> None:
        labels = {"shard": str(event.shard_id), "status": event.name}
        self._metrics.increment("luna_shard_status_changes_total", labels=labels)

        if event.name == "fatal":
            _log.error("shard %d stopped: %s", event.shard_id, event.detail)
        elif event.detail:
            _log.warning("shard %d %s: %s", event.shard_id, event.name, event.detail)
        else:
            _log.debug("shard %d %s", event.shard_id, event.name)

        await self.dispatch(ShardStatus(event.shard_id, event.name, event.detail))

    async def _on_dispatch(self, raw_event: GatewayEvent) -> None:
        name = raw_event.name
        payload = raw_event.data
        decoder = self._decoder(name)
        if decoder is None or payload is None:
            return

        try:
            event = decoder.decode(payload)
        except (msgspec.DecodeError, msgspec.ValidationError) as error:
            self._metrics.increment("luna_gateway_decode_errors_total", labels={"event": name})
            _log.warning("could not decode %s: %s", name, error)
            return
        event.shard_id = raw_event.shard_id

        if isinstance(event, InteractionCreate):
            # Someone is waiting on every answer to an interaction, listeners' included.
            with urgent():
                await self.dispatch(event)
                await self._spawn(self.process_interaction(event), "interaction")
            return

        await self.dispatch(event)
        if not isinstance(event, MessageCreate) or (self._prefix is None and not self.mention_prefix):
            return

        prefixes = self._static_sorted_prefixes()
        if prefixes is not None and not _may_be_command(event, prefixes):
            return
        with urgent():
            await self._spawn(self.process_message(event), "command")

    async def process_message(self, message: MessageCreate) -> None:
        if message.author.bot or message.webhook_id is not None or not message.content:
            return

        content = message.content
        prefixes = self._static_sorted_prefixes()
        if prefixes is None:
            prefixes = _longest_first(await self.get_prefixes(message))
        prefix = next((candidate for candidate in prefixes if content.startswith(candidate)), None)
        if prefix is None:
            return

        view = StringView(content[len(prefix) :])
        resolved = self.tree.resolve_prefix(view)
        if resolved is None:
            return

        cmd, invoked = resolved
        ctx: Context[Self] = Context(
            self,
            cmd,
            kind="prefix",
            author=message.author,
            member=message.member,
            guild_id=message.guild_id,
            channel_id=message.channel_id,
            message=message,
            prefix=prefix,
            invoked_with=invoked,
        )
        await self._invoke(cmd, ctx, lambda: cmd.parse_text(ctx, view))

    def _static_sorted_prefixes(self) -> tuple[str, ...] | None:
        """:meth:`get_prefixes` for the static case, sorted once and reused while the prefixes stay the same.

        ``None`` when they can change per message: a prefix resolver, or an overridden :meth:`get_prefixes`.
        """
        prefix = self._prefix
        if not (prefix is None or isinstance(prefix, Sequence)) or type(self).get_prefixes is not Bot.get_prefixes:
            return None

        me = self._cache.current_user() if self.mention_prefix and self._application_id is not None else None
        key = (prefix, self.mention_prefix, me.id if me is not None else None)
        if key == self._prefix_key:
            return self._prefix_sorted

        prefixes: list[str] = [prefix] if isinstance(prefix, str) else list(prefix or ())
        if me is not None:
            prefixes.extend((f"<@{me.id}> ", f"<@!{me.id}> "))

        self._prefix_sorted = _longest_first(prefixes)
        self._prefix_key = key
        return self._prefix_sorted

    async def process_interaction(self, interaction: Interaction) -> None:
        data = interaction.data
        author = interaction.author
        if data is None or author is None or interaction.channel_id is None:
            return

        if interaction.type == Interaction.MESSAGE_COMPONENT:
            _ = await self._views.dispatch(self, interaction)
            return
        if interaction.type not in {Interaction.APPLICATION_COMMAND, Interaction.AUTOCOMPLETE}:
            return

        menu = self.tree.resolve_menu(data) if data.type in {ContextMenu.USER, ContextMenu.MESSAGE} else None
        if menu is not None:
            menu_ctx = self._interaction_context(menu, interaction, author, interaction.channel_id)
            await self._invoke(menu, menu_ctx, lambda: menu.parse_target(data))
            return

        resolved = self.tree.resolve_slash(data)
        if resolved is None:
            return

        cmd, options = resolved
        ctx = self._interaction_context(cmd, interaction, author, interaction.channel_id)
        if interaction.type == Interaction.AUTOCOMPLETE:
            await self._autocomplete(cmd, ctx, interaction, options)
            return
        await self._invoke(cmd, ctx, lambda: cmd.parse_options(ctx, options, data.resolved))

    def _interaction_context(
        self, cmd: Command, interaction: Interaction, author: User, channel_id: int
    ) -> Context[Self]:
        return Context(
            self,
            cmd,
            kind="slash",
            author=author,
            member=interaction.member,
            guild_id=interaction.guild_id,
            channel_id=channel_id,
            interaction=interaction,
            invoked_with=cmd.qualified_name,
        )

    async def _autocomplete(
        self, cmd: Command, ctx: Context[Self], interaction: Interaction, options: Sequence[InteractionOption]
    ) -> None:
        focused = next((option for option in options if option.focused), None)
        if focused is None:
            return

        try:
            # Suggestions can leak what the command shows, so someone who may not run it gets none.
            # Global checks are skipped: they may record usage, and typing in an option runs nothing.
            await cmd.run_checks(ctx, cooldown=False)
            choices = await cmd.complete(ctx, focused.name, str(focused.value or ""))
        except CommandError:
            choices = ()
        except Exception:  # noqa: BLE001 - a broken completer offers nothing rather than an error
            _log.exception("autocomplete for %s %s raised", cmd.qualified_name, focused.name)
            choices = ()

        response = _AutocompleteResponse(
            type=_AUTOCOMPLETE_RESULT,
            data=_AutocompleteData(
                choices=[_AutocompleteChoice(choice.name[:100], choice.value) for choice in choices[:25]]
            ),
        )
        route = Route.of(
            "POST",
            "/interactions/{interaction_id}/{interaction_token}/callback",
            interaction_id=interaction.id,
            interaction_token=interaction.token,
        )
        _ = await self._rest.raw(route, json=response, authenticated=False)

    async def _invoke(
        self,
        cmd: Command,
        ctx: Context[Self],
        parse: Callable[[], Awaitable[tuple[list[object], dict[str, object]]]],
    ) -> None:
        metered = self._metered
        labels = {"command": cmd.qualified_name, "kind": ctx.kind} if metered else {}
        started = time.perf_counter() if metered else 0.0
        if metered:
            self._metrics.increment("luna_command_invocations_total", labels=labels)

        try:
            await self._run_global_checks(ctx)
            await cmd.run_checks(ctx)
            args, kwargs = await parse()
            await cmd.invoke(ctx, args, kwargs)
        except CommandError as error:
            await self._command_error(cmd, ctx, error)
        except Exception as error:  # noqa: BLE001 - every failure in user code is reported, never raised into the loop
            wrapped = CommandInvokeError(error)
            wrapped.__cause__ = error
            await self._command_error(cmd, ctx, wrapped)
        finally:
            if metered:
                self._metrics.observe("luna_command_duration_seconds", time.perf_counter() - started, labels)

        if metered:
            self._metrics.event(
                "command_used",
                {"command": cmd.qualified_name, "kind": ctx.kind, "guild_id": str(ctx.guild_id or "")},
                distinct_id=str(ctx.author.id),
            )

    async def _command_error(self, cmd: Command, ctx: Context[Self], error: CommandError) -> None:
        self._metrics.increment(
            "luna_command_errors_total", labels={"command": cmd.qualified_name, "error": type(error).__name__}
        )
        if cmd.on_error is not None:
            await cmd.on_error(ctx, error)
            return
        if isinstance(cmd.binding, Cog) and await cast("Cog[Self]", cmd.binding).cog_command_error(ctx, error):
            return
        await self.on_command_error(ctx, error)

    async def sync_commands(self) -> None:
        """Uploads slash commands where Discord's copy differs. Unchanged scopes are skipped,
        which keeps restarts from spending the daily command-creation limit."""
        app_id = self.application_id
        scopes = build_payloads(self.tree, localize=self.tree.localize)
        _ = scopes.setdefault(None, [])

        for guild_id, payloads in scopes.items():
            route = (
                Route.of("GET", "/applications/{application_id}/commands", application_id=app_id)
                if guild_id is None
                else Route.of(
                    "GET",
                    "/applications/{application_id}/guilds/{guild_id}/commands",
                    application_id=app_id,
                    guild_id=guild_id,
                )
            )
            # Without this Discord leaves the localizations out, and a localized command never compares equal.
            remote = await self._rest.raw(route, query=query(with_localizations=True))
            if payloads_equal(payloads, remote):
                continue

            _ = await self._rest.bulk_overwrite_commands(app_id, payloads, guild_id)
            _log.info(
                "synced %d commands to %s (Discord had %d)",
                len(payloads),
                "global" if guild_id is None else f"guild {guild_id}",
                len(msgspec.json.decode(remote, type=list[object])),
            )

    async def _sync_on_start(self) -> None:
        try:
            await self.sync_commands()
        except LunaError:
            _log.exception("could not sync slash commands; run sync_commands() to retry")

    def _start_watchdog(self) -> None:
        config = self._watchdog_config
        if config is None or self._watchdog is not None:
            return

        self._watchdog = LoopWatchdog(
            self._on_block, threshold=config.threshold, interval=config.interval, ignore_paths=config.ignore_paths
        )
        self._watchdog.start()

    def _on_block(self, report: BlockReport) -> None:
        _log.warning("event loop blocked for %.3fs at %s", report.duration, report.location)
        self._metrics.observe("luna_event_loop_blocked_seconds", report.duration)
        self._metrics.increment("luna_event_loop_blocks_total", labels={"location": report.location})
        self._metrics.event("event_loop_blocked", {"duration": report.duration, "location": report.location})

        event = LoopBlocked(-1, report.duration, report.location, report.stack)
        task = asyncio.ensure_future(self.dispatch(event))
        self._notices.add(task)
        task.add_done_callback(self._notices.discard)

    async def _sweep_loop(self) -> None:
        while True:
            await asyncio.sleep(self._cache_policy.sweep_interval)
            # Native and GIL-free, so a worker thread keeps the loop serving while it walks the cache.
            entry_count = await asyncio.to_thread(self._cache.sweep)
            bucket_count = self._rest.native.sweep()
            _log.debug("sweep removed %d cache entries and %d rate limit buckets", entry_count, bucket_count)

    async def _snapshot_loop(self) -> None:
        config = self.snapshot_config
        if config is None or not config.interval:
            return

        while True:
            await asyncio.sleep(config.interval)
            try:
                await self.write_snapshot()
            except (SnapshotError, OSError) as error:
                _log.warning("snapshot failed: %s", error)

    def collect_stats(self) -> None:
        """Pushes REST, shard and cache figures to the metrics sink. Runs every 15 seconds."""
        self._collect_rest_stats()
        if self._manager is not None:
            self._collect_event_counts(self._manager)
            self._collect_shard_stats(self._manager)

        for resource, store in self._cache.stats().items():
            labels = {"resource": resource}
            self._metrics.gauge("luna_cache_entries", store.len, labels)
            self._metrics.gauge("luna_cache_evictions", store.evictions, labels)
        self._metrics.gauge("luna_handlers_in_flight", len(self._tasks))

    def _collect_rest_stats(self) -> None:
        metrics = self._metrics
        rest = self._rest.stats()
        seen = self._rest_seen

        metrics.increment("luna_rest_requests_total", rest.requests - seen.requests)
        metrics.increment("luna_rest_rate_limited_total", rest.rate_limited - seen.rate_limited)
        metrics.increment("luna_rest_client_errors_total", rest.client_errors - seen.client_errors)
        metrics.increment("luna_rest_server_errors_total", rest.server_errors - seen.server_errors)
        metrics.increment("luna_rest_halted_total", rest.halted - seen.halted)
        self._rest_seen = _RestCounters(
            requests=rest.requests,
            rate_limited=rest.rate_limited,
            client_errors=rest.client_errors,
            server_errors=rest.server_errors,
            halted=rest.halted,
        )

        for (route, status), count in self._rest.take_failures().items():
            metrics.increment("luna_rest_failures_total", count, {"route": route, "status": str(status)})

        for status, count in (
            ("unauthorized", rest.invalid_unauthorized),
            ("forbidden", rest.invalid_forbidden),
            ("too_many_requests", rest.invalid_too_many_requests),
        ):
            metrics.gauge("luna_rest_invalid_requests_window", count, {"status": status})
        metrics.gauge("luna_rest_invalid_requests_limit", rest.invalid_limit)
        metrics.gauge("luna_rest_buckets", rest.buckets)

        if rest.invalid_total >= rest.invalid_limit // 2:
            _log.warning(
                "%d of %d invalid requests used in the last 10 minutes", rest.invalid_total, rest.invalid_limit
            )

    def _collect_event_counts(self, manager: ShardManager) -> None:
        """Counted in Rust, so events dropped before reaching Python still show up."""
        for name, received, forwarded in manager.event_counts():
            labels = {"event": name}
            last_received, last_forwarded = self._events_seen.get(name, (0, 0))
            self._metrics.increment("luna_gateway_events_total", received - last_received, labels)
            self._metrics.increment("luna_gateway_events_forwarded_total", forwarded - last_forwarded, labels)
            self._events_seen[name] = (received, forwarded)

    def _collect_shard_stats(self, manager: ShardManager) -> None:
        for shard in manager.shards():
            labels = {"shard": str(shard.shard_id)}
            if shard.latency is not None:
                self._metrics.gauge("luna_shard_latency_seconds", shard.latency, labels)
            self._metrics.gauge("luna_shard_up", 1.0 if shard.status in {"ready", "resumed"} else 0.0, labels)

    async def _stats_loop(self) -> None:
        while True:
            await asyncio.sleep(15)
            self.collect_stats()


def _longest_first(prefixes: Iterable[str]) -> tuple[str, ...]:
    return tuple(prefix for prefix in sorted(prefixes, key=len, reverse=True) if prefix)


def _ranges(shard_ids: Sequence[int]) -> str:
    if not shard_ids:
        return "[]"

    ranges: list[list[int]] = []
    for shard_id in shard_ids:
        if ranges and shard_id == ranges[-1][1] + 1:
            ranges[-1][1] = shard_id
        else:
            ranges.append([shard_id, shard_id])

    return ",".join(f"{first}-{last}" if first != last else str(first) for first, last in ranges)
