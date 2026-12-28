"""The ``jsk`` command group: owner-only debugging, evaluation and management for a running bot."""

from __future__ import annotations

import ast
import asyncio
import contextlib
import dis
import http.client
import importlib
import importlib.metadata
import inspect
import logging
import os
import platform
import re
import textwrap
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import AsyncGenerator, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from types import CodeType, ModuleType
from typing import Protocol, cast, override

import msgspec

from luna._native import Role as CachedRole
from luna._native import ShardManager
from luna._native import __version__ as native_version
from luna.commands import (
    BadArgument,
    CheckFailure,
    Cog,
    Command,
    CommandError,
    CommandInvokeError,
    CommandTree,
    Context,
    MissingArgument,
    NoPrivateMessage,
    NotOwner,
    group,
)
from luna.commands.context import BotLike
from luna.commands.core import Callback
from luna.commands.params import member_from_cache, user_from_cache
from luna.commands.view import StringView
from luna.errors import HTTPException, LunaError
from luna.events import MessageCreate
from luna.jishaku.config import Feature, JishakuConfig
from luna.jishaku.inspection import describe
from luna.jishaku.output import codeblock, fits, format_exception, send_text, tail
from luna.jishaku.permtrace import TraceOverwrite, TraceRole, trace
from luna.jishaku.repl import FILENAME, Scope, compile_repl, strip_codeblock
from luna.jishaku.repl import run as run_code
from luna.jishaku.shell import python_command, run_shell
from luna.models import AllowedMentions, Embed, Member, Message, PartialChannel, User
from luna.models.message import compose_edit
from luna.rest import File

__all__ = ("Jishaku", "JishakuBot")

_log = logging.getLogger("luna.jishaku")
_USER_MENTION = re.compile(r"<@!?(\d{15,21})>")
_CHANNEL_MENTION = re.compile(r"<#(\d{15,21})>")
_ROLE_MENTION = re.compile(r"<@&(\d{15,21})>")
_SNOWFLAKE = re.compile(r"\d{15,21}")
_LINE_RANGE = re.compile(r"^(.*?)#L(\d+)(?:-L?(\d+))?$")
_EDIT_INTERVAL = 1.0
_RTT_SAMPLES = 4
_FETCH_TIMEOUT = 15.0
_LANGUAGES = {
    ".py": "py",
    ".pyi": "py",
    ".rs": "rust",
    ".toml": "toml",
    ".json": "json",
    ".md": "md",
    ".yml": "yaml",
    ".yaml": "yaml",
    ".sh": "sh",
    ".ps1": "powershell",
    ".js": "js",
    ".ts": "ts",
    ".html": "html",
    ".css": "css",
    ".sql": "sql",
    ".ini": "ini",
    ".cfg": "ini",
}
_CONTENT_LANGUAGES = {"json": "json", "html": "html", "xml": "xml", "javascript": "js", "css": "css", "yaml": "yaml"}

_FEATURES: dict[Callback, Feature] = {}


def _luna_version() -> str:
    try:
        return importlib.metadata.version("luna")
    except importlib.metadata.PackageNotFoundError:
        return "unknown"


_VERSION = _luna_version()


class JishakuBot(BotLike, Protocol):
    """What the ``jsk`` commands use of the bot. :class:`luna.Bot` satisfies it."""

    @property
    def tree(self) -> CommandTree: ...

    @property
    def shards(self) -> ShardManager: ...

    @property
    def shard_ids(self) -> list[int]: ...

    @property
    def shard_count(self) -> int: ...

    @property
    def extensions(self) -> Mapping[str, ModuleType]: ...

    async def load_extension(self, name: str) -> None: ...

    async def unload_extension(self, name: str) -> None: ...

    async def reload_extension(self, name: str) -> None: ...

    async def sync_commands(self) -> None: ...

    async def process_message(self, message: MessageCreate) -> None: ...

    async def close(self, *, keep_sessions: bool | None = None) -> None: ...


def feature[C: Command](kind: Feature) -> Callable[[C], C]:
    """Puts a subcommand in a :class:`Feature`, so ``jsk disable`` can switch it off."""

    def decorator(cmd: C) -> C:
        _FEATURES[cmd.callback] = kind
        return cmd

    return decorator


@dataclass(slots=True)
class _Running:
    index: int
    invocation: str
    task: asyncio.Task[object]
    started: float


@dataclass(slots=True)
class _Target:
    author: User
    member: Member | None
    guild_id: int | None
    channel_id: int


def _duration(seconds: float) -> str:
    if seconds < 1:
        return f"{seconds * 1000:.1f} ms"
    return f"{seconds:.2f} s"


def _average_duration(durations: list[float]) -> str:
    return _duration(sum(durations) / len(durations))


def _shard_ranges(ids: list[int]) -> str:
    ranges: list[str] = []
    for shard_id in ids:
        if ranges and ranges[-1].split("-")[-1] == str(shard_id - 1):
            ranges[-1] = f"{ranges[-1].split('-')[0]}-{shard_id}"
        else:
            ranges.append(str(shard_id))
    return ",".join(ranges) or "none"


def _fetch(url: str, limit: int) -> tuple[int, str, bytes]:
    request = urllib.request.Request(url, headers={"User-Agent": f"luna-jishaku/{_VERSION}"})  # noqa: S310 - scheme checked by the caller
    try:
        response = cast("http.client.HTTPResponse", urllib.request.urlopen(request, timeout=_FETCH_TIMEOUT))  # noqa: S310
    except urllib.error.HTTPError as error:
        return error.code, error.headers.get_content_type(), error.read(limit)
    with response:
        return response.status, response.headers.get_content_type(), response.read(limit)


def _read(path: Path, limit: int) -> bytes:
    with path.open("rb") as file:
        return file.read(limit)


def _decode(data: bytes) -> str:
    try:
        return data.decode("utf-8-sig")
    except UnicodeDecodeError:
        return data.decode("latin-1")


def _find_role_id(word: str, roles: dict[int, CachedRole]) -> int | None:
    """The role ``word`` mentions, or a known role with that id or name."""
    mention = _ROLE_MENTION.fullmatch(word)
    if mention is not None:
        return int(mention.group(1))
    if word.startswith("<@"):
        return None
    if _SNOWFLAKE.fullmatch(word) is not None and int(word) in roles:
        return int(word)
    return next((role.id for role in roles.values() if role.name.lower() == word.lower()), None)


class Jishaku(Cog[JishakuBot], name="Jishaku"):
    """Enable with ``Bot(jishaku=True)``, ``await bot.enable_jishaku()`` or the ``luna.jishaku`` extension."""

    bot: JishakuBot
    config: JishakuConfig
    disabled: set[Feature]
    retain: bool
    scope: Scope
    last_result: object
    _running: dict[int, _Running]
    _counter: int
    _loaded_at: float
    _background: set[asyncio.Task[None]]

    def __init__(self, bot: JishakuBot, config: JishakuConfig | None = None) -> None:
        self.bot = bot
        self.config = config if config is not None else JishakuConfig.from_env()
        self.disabled = set(self.config.disabled)
        self.retain = self.config.retain
        self.scope = {}
        self.last_result = None
        self._running = {}
        self._counter = 0
        self._loaded_at = time.time()
        self._background = set()

    @override
    def bound_commands(self) -> list[Command]:
        commands = super().bound_commands()
        for cmd in commands:
            cmd.name = self.config.name
            cmd.aliases = self.config.aliases
        return commands

    @override
    async def cog_unload(self) -> None:
        for running in list(self._running.values()):
            _ = running.task.cancel()
        self.scope.clear()

    @override
    async def cog_check(self, ctx: Context[JishakuBot]) -> bool:
        if ctx.author.id not in ctx.bot.owner_ids:
            raise NotOwner
        cmd = ctx.command
        kind = _FEATURES.get(cmd.callback) if isinstance(cmd, Command) else None
        if kind is None or kind not in self.disabled:
            return True

        switch = f"{self.config.name} enable {kind.value}"
        msg = f"`{cmd.qualified_name}` is part of the disabled {kind.value} feature; `{switch}` turns it on"
        raise CheckFailure(msg)

    @override
    async def cog_command_error(self, ctx: Context[JishakuBot], error: CommandError) -> bool:
        # No reply, so the group stays invisible to everyone else.
        if isinstance(error, NotOwner):
            return True

        if not isinstance(error, CommandInvokeError):
            with contextlib.suppress(LunaError):
                _ = await ctx.send(str(error), allowed_mentions=AllowedMentions.none())
            return True

        _log.error("%s raised", ctx.command.qualified_name, exc_info=error.original)
        with contextlib.suppress(LunaError):
            _ = await send_text(ctx, format_exception(error.original), lang="py", filename="traceback.txt")
            await self._react(ctx, "\N{DOUBLE EXCLAMATION MARK}")
        return True

    @asynccontextmanager
    async def _track(self, ctx: Context[JishakuBot]) -> AsyncGenerator[None]:
        """Lists the running command in ``jsk tasks`` so ``jsk cancel`` can stop it."""
        task = asyncio.current_task()
        if task is None:
            yield
            return

        self._counter += 1
        index = self._counter
        invocation = ctx.message.content if ctx.message is not None else ctx.invoked_with
        self._running[index] = _Running(index, invocation, cast("asyncio.Task[object]", task), time.monotonic())
        try:
            yield
        finally:
            _ = self._running.pop(index, None)

    async def _react(self, ctx: Context[JishakuBot], emoji: str) -> None:
        if ctx.message is None:
            return
        with contextlib.suppress(LunaError):
            await self.bot.rest.add_reaction(ctx.channel_id, ctx.message.id, emoji)

    async def _edit(self, message: Message, content: str) -> None:
        payload = compose_edit(content, allowed_mentions=AllowedMentions.none())
        _ = await self.bot.rest.edit_message(message.channel_id, message.id, payload)

    def _shard_summary(self) -> str:
        try:
            shards = self.bot.shards.shards()
        except LunaError:
            return "Shards: not connected"

        latencies = [shard.latency for shard in shards if shard.latency is not None]
        average = f", average latency {_average_duration(latencies)}" if latencies else ""
        up_count = sum(1 for shard in shards if shard.status in {"ready", "resumed"})
        ranges = _shard_ranges(self.bot.shard_ids)
        return f"Shards {ranges} of {self.bot.shard_count}: {up_count} of {len(shards)} up{average}"

    @group("jsk", invoke_without_command=True)
    async def jsk(self, ctx: Context[JishakuBot]) -> None:
        """Versions, process, shards, cache and REST figures at a glance."""
        bot = self.bot
        lines = [
            f"Luna {_VERSION} (native {native_version}), Python {platform.python_version()}",
            f"Running on {platform.platform(terse=True)}",
            f"Process {os.getpid()}, jsk loaded <t:{int(self._loaded_at)}:R>, {len(asyncio.all_tasks())} asyncio tasks",
        ]

        sizes = ", ".join(f"{stats.len:,} {name}" for name, stats in bot.cache.stats().items() if stats.len)
        lines.append(f"Cached: {sizes or 'nothing'}")
        lines.append(self._shard_summary())

        rest = bot.rest.stats()
        invalid = f"{rest.invalid_total:,} of {rest.invalid_limit:,} invalid requests in the window"
        lines.append(f"REST: {rest.requests:,} requests, {rest.rate_limited:,} rate limited, {invalid}")

        if self.disabled:
            lines.append(f"Disabled features: {', '.join(sorted(kind.value for kind in self.disabled))}")
        lines.append(f"Retention is {'on' if self.retain else 'off'}.")
        _ = await ctx.send("\n".join(lines), allowed_mentions=AllowedMentions.none())

    @jsk.command("features")
    async def features(self, ctx: Context[JishakuBot]) -> None:
        """Lists features and whether each is on."""
        lines = [f"{'off' if kind in self.disabled else 'on '}  {kind.value}" for kind in Feature]
        _ = await send_text(ctx, "\n".join(lines))

    @jsk.command("enable")
    async def enable(self, ctx: Context[JishakuBot], kind: Feature) -> None:
        """Turns a feature's subcommands back on."""
        self.disabled.discard(kind)
        _ = await ctx.send(f"Enabled {kind.value}.")

    @jsk.command("disable")
    async def disable(self, ctx: Context[JishakuBot], kind: Feature) -> None:
        """Turns a feature's subcommands off until ``jsk enable`` or a restart."""
        self.disabled.add(kind)
        _ = await ctx.send(f"Disabled {kind.value}.")

    @jsk.command("tasks")
    async def tasks(self, ctx: Context[JishakuBot]) -> None:
        """Lists running jsk commands."""
        if not self._running:
            _ = await ctx.send("No jsk commands are running.")
            return

        now = time.monotonic()
        lines = [
            f"{running.index:>3}  {now - running.started:6.1f}s  {running.invocation[:120]}"
            for running in self._running.values()
        ]
        _ = await send_text(ctx, "\n".join(lines))

    @jsk.command("cancel")
    async def cancel(self, ctx: Context[JishakuBot], target: str = "-1") -> None:
        """Cancels a running jsk command by its ``jsk tasks`` index; ``-1`` is the newest, ``~`` all."""
        if target == "~":
            chosen = list(self._running.values())
        elif target == "-1":
            chosen = [self._running[max(self._running)]] if self._running else []
        else:
            try:
                chosen = [self._running[int(target)]]
            except (ValueError, KeyError):
                raise BadArgument("target", f"no running jsk command {target!r}") from None

        for running in chosen:
            _ = running.task.cancel()
        _ = await ctx.send(f"Cancelled {len(chosen)} command{'s' if len(chosen) != 1 else ''}.")

    def _scope(self, ctx: Context[JishakuBot]) -> Scope:
        scope: Scope = self.scope if self.retain else {}
        name_prefix = "_" if self.config.underscore else ""
        injected: dict[str, object] = {
            "ctx": ctx,
            "bot": self.bot,
            "author": ctx.author,
            "member": ctx.member,
            "message": ctx.message,
            "channel_id": ctx.channel_id,
            "guild_id": ctx.guild_id,
            "rest": self.bot.rest,
            "cache": self.bot.cache,
        }

        scope.update({f"{name_prefix}{name}": value for name, value in injected.items()})
        scope.update({"_": self.last_result, "asyncio": asyncio, "luna": importlib.import_module("luna")})
        return scope

    async def _send_result(self, ctx: Context[JishakuBot], result: object, *, inspect_result: bool) -> None:
        if inspect_result:
            _ = await send_text(ctx, describe(result), filename="inspection.txt")
        elif isinstance(result, Embed):
            _ = await ctx.send(embed=result)
        elif isinstance(result, File):
            _ = await ctx.send(files=[result])
        elif isinstance(result, str) and len(result) <= 2000:  # noqa: PLR2004 - Discord's message length
            _ = await ctx.send(result, allowed_mentions=AllowedMentions.none())
        elif isinstance(result, str):
            _ = await send_text(ctx, result)
        else:
            _ = await send_text(ctx, repr(result), lang="py")

    async def _python(self, ctx: Context[JishakuBot], code: str, *, inspect_result: bool) -> None:
        scope = self._scope(ctx)
        async with self._track(ctx):
            async for result in run_code(strip_codeblock(code), scope):
                if result is None:
                    continue
                self.last_result = scope["_"] = result
                await self._send_result(ctx, result, inspect_result=inspect_result)
        await self._react(ctx, "\N{WHITE HEAVY CHECK MARK}")

    @feature(Feature.PYTHON)
    @jsk.command("py", aliases=("python",))
    async def py(self, ctx: Context[JishakuBot], *, code: str) -> None:
        """Runs Python with ``await`` and ``yield``; the last expression is the result."""
        await self._python(ctx, code, inspect_result=False)

    @feature(Feature.PYTHON)
    @jsk.command("pyi", aliases=("python_inspect",))
    async def pyi(self, ctx: Context[JishakuBot], *, code: str) -> None:
        """Like ``jsk py``, but describes each result instead of showing it."""
        await self._python(ctx, code, inspect_result=True)

    @feature(Feature.PYTHON)
    @jsk.command("dis", aliases=("disassemble",))
    async def disassemble(self, ctx: Context[JishakuBot], *, code: str) -> None:
        """Shows the bytecode ``jsk py`` would run, without running it."""
        compiled = compile(compile_repl(strip_codeblock(code)), FILENAME, "exec")
        body = next(
            constant for constant in cast("tuple[object, ...]", compiled.co_consts) if isinstance(constant, CodeType)
        )
        _ = await send_text(ctx, dis.Bytecode(body).dis(), filename="dis.txt")

    @feature(Feature.PYTHON)
    @jsk.command("ast")
    async def show_ast(self, ctx: Context[JishakuBot], *, code: str) -> None:
        """Shows the parsed syntax tree."""
        tree = ast.parse(strip_codeblock(code), FILENAME, "exec")
        _ = await send_text(ctx, ast.dump(tree, indent=2), lang="py", filename="ast.txt")

    @feature(Feature.PYTHON)
    @jsk.command("retain")
    async def retain_variables(self, ctx: Context[JishakuBot], value: bool | None = None) -> None:
        """Keeps (``on``) or forgets (``off``) variables between ``jsk py`` runs."""
        if value is None:
            _ = await ctx.send(f"Retention is {'on' if self.retain else 'off'}.")
            return

        self.retain = value
        if not value:
            self.scope.clear()
        _ = await ctx.send(f"Retention is {'on' if value else 'off'}.")

    async def _shell(self, ctx: Context[JishakuBot], command: str) -> None:
        prompt = f"$ {command}\n"
        timeout = self.config.shell_timeout
        async with self._track(ctx):
            message = await ctx.send(tail(prompt, "sh"), allowed_mentions=AllowedMentions.none())
            last_edit = time.monotonic()

            async def show(output: str) -> None:
                nonlocal last_edit
                if time.monotonic() - last_edit < _EDIT_INTERVAL:
                    return
                last_edit = time.monotonic()
                with contextlib.suppress(LunaError):
                    await self._edit(message, tail(prompt + output, "sh"))

            result = await run_shell(command, time_limit=timeout, on_output=show)

        status = f"[exit {result.returncode}]" if result.returncode is not None else f"[killed after {timeout:g}s]"
        full = f"{prompt}{result.output.rstrip()}\n{status}"
        if fits(full, "sh"):
            await self._edit(message, codeblock(full, "sh"))
            return

        await self._edit(message, tail(full, "sh"))
        _ = await ctx.send(files=[File("output.txt", full.encode())])

    @feature(Feature.SHELL)
    @jsk.command("sh", aliases=("shell",))
    async def sh(self, ctx: Context[JishakuBot], *, command: str) -> None:
        """Runs a shell command, showing output as it arrives."""
        await self._shell(ctx, strip_codeblock(command))

    @feature(Feature.SHELL)
    @jsk.command("git")
    async def git(self, ctx: Context[JishakuBot], *, args: str) -> None:
        await self._shell(ctx, f"git {args}")

    @feature(Feature.SHELL)
    @jsk.command("pip")
    async def pip(self, ctx: Context[JishakuBot], *, args: str) -> None:
        """Runs pip for the bot's own interpreter."""
        await self._shell(ctx, python_command(f"-m pip {args}"))

    async def _extensions(self, ctx: Context[JishakuBot], verb: str, names: tuple[str, ...]) -> None:
        if not names:
            raise MissingArgument("extensions")

        bot = self.bot
        targets = list(bot.extensions) if names == ("~",) else list(names)
        action = {"load": bot.load_extension, "unload": bot.unload_extension, "reload": bot.reload_extension}[verb]

        lines: list[str] = []
        for name in targets:
            try:
                await action(name)
            except Exception as error:  # noqa: BLE001 - one broken extension is reported, the rest still run
                lines.append(f"failed {verb} {name}\n{format_exception(error)}")
            else:
                lines.append(f"{verb}ed {name}")
        _ = await send_text(ctx, "\n".join(lines) or "No extensions are loaded.", lang="py", filename="extensions.txt")

    @feature(Feature.EXTENSIONS)
    @jsk.command("load")
    async def load(self, ctx: Context[JishakuBot], *extensions: str) -> None:
        await self._extensions(ctx, "load", extensions)

    @feature(Feature.EXTENSIONS)
    @jsk.command("unload")
    async def unload(self, ctx: Context[JishakuBot], *extensions: str) -> None:
        await self._extensions(ctx, "unload", extensions)

    @feature(Feature.EXTENSIONS)
    @jsk.command("reload")
    async def reload(self, ctx: Context[JishakuBot], *extensions: str) -> None:
        """Reloads extensions; ``~`` reloads every loaded one."""
        await self._extensions(ctx, "reload", extensions)

    @feature(Feature.EXTENSIONS)
    @jsk.command("sync")
    async def sync(self, ctx: Context[JishakuBot]) -> None:
        """Uploads slash commands wherever Discord's copy differs."""
        await self.bot.sync_commands()
        _ = await ctx.send("Slash commands are in sync.")

    @feature(Feature.EXTENSIONS)
    @jsk.command("shutdown", aliases=("logout",))
    async def shutdown(self, ctx: Context[JishakuBot]) -> None:
        _ = await ctx.send("Shutting down.")
        # close() waits for running handlers, this one included, so it cannot be awaited here.
        task = asyncio.get_running_loop().create_task(self.bot.close())
        self._background.add(task)
        task.add_done_callback(self._background.discard)

    @feature(Feature.NETWORK)
    @jsk.command("rtt", aliases=("ping",))
    async def rtt(self, ctx: Context[JishakuBot]) -> None:
        """Times message sends and edits, and shows gateway latency."""
        started = time.perf_counter()
        message = await ctx.send("Measuring...")
        samples = [time.perf_counter() - started]

        for _ in range(_RTT_SAMPLES):
            started = time.perf_counter()
            await self._edit(message, f"Measuring... {', '.join(map(_duration, samples))}")
            samples.append(time.perf_counter() - started)

        lines = [f"REST round trip: {', '.join(map(_duration, samples))} (average {_average_duration(samples)})"]
        with contextlib.suppress(LunaError):
            latencies = [shard.latency for shard in self.bot.shards.shards() if shard.latency is not None]
            if latencies:
                lines.append(f"Gateway heartbeat: {_average_duration(latencies)} across {len(latencies)} shards")
        await self._edit(message, "\n".join(lines))

    @feature(Feature.NETWORK)
    @jsk.command("curl")
    async def curl(self, ctx: Context[JishakuBot], url: str) -> None:
        """Fetches a URL and shows the body."""
        url = url.strip("<>")
        if urllib.parse.urlsplit(url).scheme not in {"http", "https"}:
            raise BadArgument("url", "only http and https URLs are fetched")

        async with self._track(ctx):
            try:
                status, content_type, body = await asyncio.to_thread(_fetch, url, self.config.max_fetch_bytes)
            except (OSError, ValueError) as error:
                raise BadArgument("url", str(error)) from None

        lang = next((lang for subtype, lang in _CONTENT_LANGUAGES.items() if subtype in content_type), "")
        header = f"HTTP {status}, `{content_type}`, {len(body):,} bytes\n"
        _ = await send_text(ctx, _decode(body), lang=lang, filename="response.txt", header=header)

    @feature(Feature.FILESYSTEM)
    @jsk.command("cat")
    async def cat(self, ctx: Context[JishakuBot], *, path: str) -> None:
        """Shows a file; ``path#L10-20`` shows lines 10 to 20."""
        first = last = None
        if (match := _LINE_RANGE.match(path)) is not None:
            path = match.group(1)
            first = int(match.group(2))
            last = int(match.group(3) or match.group(2))

        file = Path(path.strip("`\"'"))
        try:
            text = _decode(await asyncio.to_thread(_read, file, self.config.max_fetch_bytes))
        except OSError as error:
            raise BadArgument("path", f"{error.strerror or error}") from None

        if first is not None and last is not None:
            text = "".join(text.splitlines(keepends=True)[first - 1 : last])
        lang = _LANGUAGES.get(file.suffix.lower(), "")
        _ = await send_text(ctx, text, lang=lang, filename=file.name or "file.txt")

    @feature(Feature.FILESYSTEM)
    @jsk.command("source", aliases=("src",))
    async def source(self, ctx: Context[JishakuBot], *, command: str) -> None:
        """Shows the source of a command."""
        resolved = self.bot.tree.resolve_prefix(StringView(command))
        if resolved is None:
            raise BadArgument("command", f"no command named {command!r}")

        callback = resolved[0].callback
        try:
            lines, start = inspect.getsourcelines(callback)
        except (OSError, TypeError) as error:
            raise BadArgument("command", f"source unavailable: {error}") from None

        where = f"`{inspect.getsourcefile(callback)}:{start}`\n"
        _ = await send_text(ctx, textwrap.dedent("".join(lines)), lang="py", filename="source.py", header=where)

    async def _user(self, user_id: int) -> User:
        cached = self.bot.cache.user(user_id)
        if cached is not None:
            return user_from_cache(cached)
        try:
            return await self.bot.rest.get_user(user_id)
        except HTTPException:
            raise BadArgument("user", f"user {user_id} not found") from None

    async def _channel_guild(self, channel_id: int) -> int | None:
        cached = self.bot.cache.channel(channel_id)
        if cached is not None:
            return cached.guild_id
        try:
            return (await self.bot.rest.get_channel(channel_id)).guild_id
        except HTTPException:
            raise BadArgument("channel", f"channel {channel_id} not found") from None

    async def _target(self, ctx: Context[JishakuBot], view: StringView) -> _Target:
        """Reads an optional leading user mention and channel mention, as ``jsk exec @user #channel cmd``."""
        target = _Target(ctx.author, ctx.member, ctx.guild_id, ctx.channel_id)

        word = view.peek_word() or ""
        if (match := _USER_MENTION.fullmatch(word)) is not None:
            _ = view.get_word()
            target.author = await self._user(int(match.group(1)))
            word = view.peek_word() or ""

        if (match := _CHANNEL_MENTION.fullmatch(word)) is not None:
            _ = view.get_word()
            target.channel_id = int(match.group(1))
            target.guild_id = await self._channel_guild(target.channel_id)

        if target.author.id != ctx.author.id or target.guild_id != ctx.guild_id:
            cached = self.bot.cache.member(target.guild_id, target.author.id) if target.guild_id is not None else None
            target.member = member_from_cache(cached, target.author) if cached is not None else None

        return target

    def _message(self, ctx: Context[JishakuBot], target: _Target, content: str) -> MessageCreate:
        original = ctx.message
        if not isinstance(original, MessageCreate):
            msg = "jsk invocation commands need a message to copy"
            raise CheckFailure(msg)

        return msgspec.structs.replace(
            original,
            author=target.author,
            member=target.member,
            guild_id=target.guild_id,
            channel_id=target.channel_id,
            content=content,
        )

    async def _invoke(self, ctx: Context[JishakuBot], target: _Target, text: str, *, bypass: bool) -> Command:
        """Runs ``text`` as a command for ``target`` and lets every error out to the caller."""
        view = StringView(text)
        resolved = self.bot.tree.resolve_prefix(view)
        if resolved is None:
            if not text.strip():
                raise MissingArgument("command")
            raise BadArgument("command", f"no command named {text.split(maxsplit=1)[0]!r}")

        cmd, invoked = resolved
        invocation: Context[JishakuBot] = Context(
            self.bot,
            cmd,
            kind="prefix",
            author=target.author,
            member=target.member,
            guild_id=target.guild_id,
            channel_id=target.channel_id,
            message=self._message(ctx, target, ctx.prefix + text),
            prefix=ctx.prefix,
            invoked_with=invoked,
        )

        if not bypass:
            await cmd.run_checks(invocation)
        args, kwargs = await cmd.parse_text(invocation, view)
        await cmd.invoke(invocation, args, kwargs)
        return cmd

    @feature(Feature.INVOCATION)
    @jsk.command("exec", aliases=("su", "in"))
    async def exec_as(self, ctx: Context[JishakuBot], *, text: str) -> None:
        """Runs a command as another user and/or in another channel: ``jsk exec @user #channel command``.

        It goes through the bot's normal pipeline, with checks, cooldowns and error handlers.
        """
        view = StringView(text)
        target = await self._target(ctx, view)
        async with self._track(ctx):
            await self.bot.process_message(self._message(ctx, target, ctx.prefix + view.rest()))

    @feature(Feature.INVOCATION)
    @jsk.command("sudo", aliases=("exec!",))
    async def sudo(self, ctx: Context[JishakuBot], *, text: str) -> None:
        """Like ``jsk exec``, but skips checks and cooldowns."""
        view = StringView(text)
        target = await self._target(ctx, view)
        async with self._track(ctx):
            _ = await self._invoke(ctx, target, view.rest(), bypass=True)

    @feature(Feature.INVOCATION)
    @jsk.command("repeat")
    async def repeat(self, ctx: Context[JishakuBot], times: int, *, command: str) -> None:
        """Runs a command ``times`` times in a row, stopping at the first error."""
        if times < 1:
            raise BadArgument("times", "must be at least 1")
        target = _Target(ctx.author, ctx.member, ctx.guild_id, ctx.channel_id)
        async with self._track(ctx):
            for _ in range(times):
                _ = await self._invoke(ctx, target, command, bypass=False)

    @feature(Feature.INVOCATION)
    @jsk.command("debug", aliases=("dbg",))
    async def debug(self, ctx: Context[JishakuBot], *, command: str) -> None:
        """Runs a command, timing it and showing any error in full."""
        target = _Target(ctx.author, ctx.member, ctx.guild_id, ctx.channel_id)
        started = time.perf_counter()
        async with self._track(ctx):
            try:
                cmd = await self._invoke(ctx, target, command, bypass=False)
            except CommandError as error:
                elapsed = _duration(time.perf_counter() - started)
                _ = await ctx.send(f"`{type(error).__name__}` after {elapsed}: {error}")
                return
            except Exception as error:  # noqa: BLE001 - showing the failure is the point of the command
                header = f"Raised after {_duration(time.perf_counter() - started)}\n"
                _ = await send_text(ctx, format_exception(error), lang="py", filename="traceback.txt", header=header)
                return
        _ = await ctx.send(f"`{cmd.qualified_name}` finished in {_duration(time.perf_counter() - started)}.")

    async def _member_role_ids(self, guild_id: int, member_id: int, word: str) -> list[int]:
        cached = self.bot.cache.member(guild_id, member_id)
        if cached is not None:
            return cached.roles

        try:
            return (await self.bot.rest.get_member(guild_id, member_id)).roles
        except HTTPException:
            raise BadArgument("targets", f"{word} is not in this server") from None

    @feature(Feature.GUILD)
    @jsk.command("permtrace")
    async def permtrace(self, ctx: Context[JishakuBot], channel: PartialChannel, *targets: str) -> None:
        """Explains each permission in ``channel`` for members and roles; defaults to you."""
        guild_id = ctx.guild_id
        cache = self.bot.cache
        guild = cache.guild(guild_id) if guild_id is not None else None
        cached_channel = cache.channel(channel.id)
        if guild_id is None or guild is None or cached_channel is None:
            raise NoPrivateMessage

        roles = {role.id: role for role in cache.guild_roles(guild_id)}
        member_id: int | None = None
        role_ids: list[int] = []

        for word in targets or (f"<@{ctx.author.id}>",):
            role_id = _find_role_id(word, roles)
            if role_id is not None:
                role_ids.append(role_id)
                continue

            user_match = _USER_MENTION.fullmatch(word) or _SNOWFLAKE.fullmatch(word)
            if user_match is None:
                raise BadArgument("targets", f"{word!r} is not a member or role")
            member_id = int(user_match.group(1) if user_match.re is _USER_MENTION else user_match.group())
            role_ids.extend(await self._member_role_ids(guild_id, member_id, word))

        everyone = roles.get(guild_id)
        verdicts = trace(
            guild_id=guild_id,
            owner_id=guild.owner_id,
            everyone=everyone.permissions if everyone is not None else 0,
            roles=[
                TraceRole(role.id, role.name, role.permissions)
                for role_id in dict.fromkeys(role_ids)
                if (role := roles.get(role_id))
            ],
            overwrites=[
                TraceOverwrite(overwrite.id, overwrite.kind, overwrite.allow, overwrite.deny)
                for overwrite in cached_channel.overwrites
            ],
            member_id=member_id,
        )
        lines = [
            f"{'+' if verdict.allowed else '-'} {verdict.permission.name}: {verdict.reason}" for verdict in verdicts
        ]
        _ = await send_text(ctx, "\n".join(lines), lang="diff", filename="permtrace.txt")
