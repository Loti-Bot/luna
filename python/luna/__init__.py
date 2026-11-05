"""Luna: a typed Discord library for large bots, with a Rust core."""

from __future__ import annotations

from importlib.metadata import version as _dist_version

from luna import commands, database, events, log, metrics, models, views
from luna._native import __version__ as native_version
from luna.cache import CachePolicy, Limit
from luna.commands import Cog, Context
from luna.models import AllowedMentions, Embed, Member, Message, Role, User
from luna.models._state import bind
from luna.models.permissions import Permissions
from luna.rest import File, HTTPClient, Route
from luna.runtime.bot import Bot
from luna.runtime.config import Activity, Presence, RestConfig, ShardConfig, SnapshotConfig, WatchdogConfig
from luna.runtime.intents import Intents
from luna.views import View

# The Cargo workspace version is the single source of truth. maturin writes it into the
# distribution metadata in PEP 440 form, so this matches what pip reports for the install.
__version__: str = _dist_version("luna")

# Core diagnostics reach `logging` without any setup; see luna.log to tune or stop it.
log.install()

__all__ = (
    "Activity",
    "AllowedMentions",
    "Bot",
    "CachePolicy",
    "Cog",
    "Context",
    "Embed",
    "File",
    "HTTPClient",
    "Intents",
    "Limit",
    "Member",
    "Message",
    "Permissions",
    "Presence",
    "RestConfig",
    "Role",
    "Route",
    "ShardConfig",
    "SnapshotConfig",
    "User",
    "View",
    "WatchdogConfig",
    "bind",
    "commands",
    "database",
    "events",
    "log",
    "metrics",
    "models",
    "native_version",
    "views",
)
