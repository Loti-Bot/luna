"""Development mode: reload extensions when their files change, without reconnecting.

Off unless asked for. ``enable_dev_mode(bot)`` turns it on when ``LUNA_DEV=1`` is set, so the
call can stay in the bot's code and production runs are unaffected. See ``docs/dev-mode.md``.
"""

from __future__ import annotations

from luna.dev.mode import DevMode, enable_dev_mode

__all__ = ("DevMode", "enable_dev_mode")
