"""Hot reload of extensions while the bot stays connected."""

from __future__ import annotations

import importlib
import logging
import os
import sys
import time
from collections.abc import Callable
from types import ModuleType
from typing import TYPE_CHECKING

import msgspec

from luna.commands.app import ApplicationCommandPayload, build_payloads, payloads_equal
from luna.dev.watch import Signature, drop_bytecode, signature, source_paths
from luna.errors import LunaError
from luna.rest import Route
from luna.rest.transport import query
from luna.tasks import Loop, Schedule

if TYPE_CHECKING:
    from luna.runtime.bot import Bot

__all__ = ("DevMode", "enable_dev_mode")

_log = logging.getLogger("luna.dev")
_TRUTHY = frozenset({"1", "true", "yes", "on"})
_encoder = msgspec.json.Encoder(order="sorted")


class DevMode:
    """Polls the source files of loaded extensions and reloads the ones that changed.

    Edits are debounced: an extension reloads once its files have been still for ``debounce``
    seconds, so an editor that saves in several writes causes one reload. A reload that fails
    (syntax error, import error, ``setup`` raising) is logged and the previous version is put
    back, so the bot keeps answering with the last working code.

    With ``guild_id`` set, application commands are synced to that guild only, after each
    reload that changed them. Guild commands update instantly; global ones are never touched.
    """

    bot: Bot
    guild_id: int | None
    interval: float
    debounce: float
    reloads: int
    failures: int
    _clock: Callable[[], float]
    _seen: dict[str, Signature]
    _pending: dict[str, float]
    _loop: Loop
    _synced: bytes | None

    def __init__(
        self,
        bot: Bot,
        *,
        guild_id: int | None = None,
        interval: float = 0.5,
        debounce: float = 0.3,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if debounce < 0:
            raise ValueError("debounce cannot be negative")
        self.bot = bot
        self.guild_id = guild_id
        self.interval = interval
        self.debounce = debounce
        self.reloads = 0
        self.failures = 0
        self._clock = clock
        self._seen = {}
        self._pending = {}
        self._synced = None
        self._loop = Loop(self._tick, Schedule(interval=interval), name="luna-dev-reload")

    @property
    def running(self) -> bool:
        return self._loop.is_running

    def start(self) -> None:
        """Polls while the bot is live. The bot starts and stops the poller with its other loops."""
        self.bot.add_loop(self._loop)

    async def stop(self) -> None:
        await self.bot.remove_loop(self._loop)

    async def _tick(self) -> None:
        _ = await self.check()

    async def check(self) -> list[str]:
        """Runs one poll and returns the extensions it reloaded successfully."""
        extensions = self.bot.extensions
        for gone in self._seen.keys() - extensions.keys():
            del self._seen[gone]
            _ = self._pending.pop(gone, None)
        now = self._clock()
        due: list[str] = []
        for name, module in extensions.items():
            sig = signature(source_paths(module))
            previous = self._seen.get(name)
            # The first sighting is the baseline: an extension loaded in setup_hook is current.
            self._seen[name] = sig
            if previous is not None and sig != previous:
                self._pending[name] = now
            changed_at = self._pending.get(name)
            if changed_at is not None and now - changed_at >= self.debounce:
                del self._pending[name]
                due.append(name)
        reloaded = [name for name in due if await self.reload(name)]
        if self.guild_id is not None and (reloaded or self._synced is None):
            await self._sync_guild(self.guild_id)
        return reloaded

    async def reload(self, name: str) -> bool:
        """Reloads ``name``, restoring the loaded version if the new one fails. True on success."""
        old = self.bot.extensions.get(name)
        if old is None:
            msg = f"extension {name!r} is not loaded"
            raise LunaError(msg)
        paths = source_paths(old)
        drop_bytecode(paths)
        # Submodules of a package extension stay in sys.modules otherwise, and would keep old code.
        children = {key: mod for key, mod in sys.modules.items() if key.startswith(f"{name}.")}
        for key in children:
            del sys.modules[key]
        importlib.invalidate_caches()
        started = time.perf_counter()
        try:
            await self.bot.reload_extension(name)
        except Exception:  # noqa: BLE001 - any error from the edited code must leave the bot running
            self.failures += 1
            _log.exception("reloading %s failed; keeping the previous version", name)
            await self._restore(name, old, children)
            return False
        self.reloads += 1
        _log.info("reloaded %s in %.0f ms", name, (time.perf_counter() - started) * 1000)
        return True

    async def _restore(self, name: str, old: ModuleType, children: dict[str, ModuleType]) -> None:
        # Bot.reload_extension unloads first, so whatever the failed setup registered is
        # removed here before the old module's setup runs again.
        prefix = f"{name}."
        for cog_name, cog in self.bot.cogs.items():
            module = type(cog).__module__
            if module == name or module.startswith(prefix):
                _ = await self.bot.remove_cog(cog_name)
        for key in [key for key in sys.modules if key == name or key.startswith(prefix)]:
            del sys.modules[key]
        sys.modules.update(children)
        sys.modules[name] = old
        try:
            # import_module returns the module now in sys.modules, so this reruns the old setup
            # on the old code without importing anything from disk.
            await self.bot.load_extension(name)
        except Exception:  # noqa: BLE001 - logged; the watcher keeps going for the next edit
            _log.exception("could not restore %s; it stays unloaded until loaded again", name)

    def _dev_payloads(self, guild_id: int) -> list[ApplicationCommandPayload]:
        scopes = build_payloads(self.bot.tree, localize=self.bot.tree.localize)
        return [*scopes.get(None, []), *scopes.get(guild_id, [])]

    async def _sync_guild(self, guild_id: int) -> None:
        payloads = self._dev_payloads(guild_id)
        encoded = _encoder.encode(sorted(payloads, key=lambda c: (c.type, c.name)))
        if encoded == self._synced:
            return
        try:
            app_id = self.bot.application_id
            route = Route.of(
                "GET",
                "/applications/{application_id}/guilds/{guild_id}/commands",
                application_id=app_id,
                guild_id=guild_id,
            )
            if not payloads_equal(payloads, await self.bot.rest.raw(route, query=query(with_localizations=True))):
                _ = await self.bot.rest.bulk_overwrite_commands(app_id, payloads, guild_id)
                _log.info("synced %d commands to dev guild %d", len(payloads), guild_id)
        except LunaError:
            _log.exception("could not sync commands to dev guild %d", guild_id)
            return
        self._synced = encoded


def enable_dev_mode(
    bot: Bot,
    *,
    guild_id: int | None = None,
    enabled: bool | None = None,
    interval: float = 0.5,
    debounce: float = 0.3,
) -> DevMode | None:
    """Turns on hot reload for ``bot`` when ``LUNA_DEV`` is set, and returns the watcher.

    ``enabled`` overrides the environment variable. ``guild_id`` (or ``LUNA_DEV_GUILD``) syncs
    application commands to that guild instead of globally, and turns off the global sync at
    startup so a development run cannot overwrite production commands. Returns None when dev
    mode stays off, which is the default.
    """
    if enabled is None:
        enabled = os.environ.get("LUNA_DEV", "").strip().lower() in _TRUTHY
    if not enabled:
        return None
    if guild_id is None and (raw := os.environ.get("LUNA_DEV_GUILD", "").strip()):
        guild_id = int(raw)
    if guild_id is not None:
        bot.sync_on_start = False
    dev = DevMode(bot, guild_id=guild_id, interval=interval, debounce=debounce)
    dev.start()
    _log.warning(
        "dev mode on: reloading extensions on change%s",
        f", syncing commands to guild {guild_id}" if guild_id is not None else "",
    )
    return dev
