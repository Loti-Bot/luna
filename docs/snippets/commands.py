"""Code shown in docs/commands.md; tests/test_docs_snippets.py checks it."""

from __future__ import annotations

import enum
import logging
from datetime import timedelta
from typing import Annotated, Literal, override

from luna import Bot, Cog, Context, Permissions, User
from luna.commands import (
    BadArgument,
    BucketType,
    Choice,
    CommandError,
    CommandInvokeError,
    CommandOnCooldown,
    Converter,
    MissingPermissions,
    Option,
    check,
    command,
    cooldown,
    guild_only,
    has_permissions,
    hybrid_command,
    hybrid_group,
    is_owner,
    slash_command,
)
from luna.commands.context import BotLike

log = logging.getLogger(__name__)


# [docs:kinds]
class Basics(Cog[Bot]):
    @command(description="Say hello", aliases=["hi"])
    async def hello(self, ctx: Context[Bot]) -> None:
        """!hello or !hi. Prefix commands need the MESSAGE_CONTENT intent."""
        _ = await ctx.send(f"Hello, {ctx.author.display_name}!")

    @slash_command(description="Repeat some text")
    async def echo(self, ctx: Context[Bot], text: str) -> None:
        """/echo text:... only."""
        _ = await ctx.send(text, ephemeral=True)

    @hybrid_command(description="Check that the bot is up")
    async def ping(self, ctx: Context[Bot]) -> None:
        """!ping and /ping from one definition."""
        _ = await ctx.send("Pong!")


# [/docs:kinds]


# [docs:parameters]
class Color(enum.Enum):
    RED = "red"
    GREEN = "green"


class Moderation(Cog[Bot]):
    @hybrid_command(description="Ban someone")
    async def ban(
        self,
        ctx: Context[Bot],
        user: User,
        days: Annotated[int, Option(description="Days of messages to delete", min_value=0, max_value=7)] = 0,
        *,
        reason: str = "",
    ) -> None:
        # "!ban @someone 3 posting spam" gives days=3 and reason="posting spam".
        _ = await ctx.send(f"Would ban {user.username} ({days} days): {reason or 'no reason'}")

    @hybrid_command(description="Pick a theme")
    async def theme(self, ctx: Context[Bot], color: Color, mode: Literal["light", "dark"] = "dark") -> None:
        # Enum and Literal parameters become choices in the slash command.
        _ = await ctx.send(f"{color.value} on {mode}")


# [/docs:parameters]


# [docs:converter]
class Duration(Converter[timedelta]):
    """Reads "90s", "15m" or "2h"."""

    units: dict[str, int] = {"s": 1, "m": 60, "h": 3600}  # noqa: RUF012 - read only

    @override
    async def from_text(self, ctx: Context[BotLike], text: str) -> timedelta:
        number, unit = text[:-1], text[-1:]
        if unit not in self.units or not number.isdigit():
            raise BadArgument("duration", f"{text!r} is not like 90s, 15m or 2h")
        return timedelta(seconds=int(number) * self.units[unit])


class Timers(Cog[Bot]):
    @hybrid_command(description="Start a timer")
    async def timer(self, ctx: Context[Bot], length: Annotated[timedelta, Duration()]) -> None:
        _ = await ctx.send(f"Timer set for {length}.")


# [/docs:converter]


# [docs:groups]
class Settings(Cog[Bot]):
    @hybrid_group(description="Server settings", guild_only=True)
    async def settings(self, ctx: Context[Bot]) -> None:
        # Runs for "!settings" alone. Discord never runs a group itself for slash commands.
        _ = await ctx.send("Subcommands: prefix, welcome channel")

    @has_permissions(Permissions.MANAGE_GUILD)
    @settings.command(description="Change the prefix")
    async def prefix(self, ctx: Context[Bot], value: Annotated[str, Option(max_length=5)]) -> None:
        # !settings prefix ? or /settings prefix value:?
        _ = await ctx.send(f"Prefix is now {value}")

    @settings.group(description="Welcome messages")
    async def welcome(self, ctx: Context[Bot]) -> None:
        _ = await ctx.send("Subcommands: channel")

    @welcome.command(description="Where to welcome new members")
    async def channel(self, ctx: Context[Bot]) -> None:
        # !settings welcome channel or /settings welcome channel
        _ = await ctx.send(f"Welcoming in <#{ctx.channel_id}>")


# [/docs:groups]


# [docs:autocomplete]
ITEMS = ("apple", "apricot", "banana", "cherry")


class Shop(Cog[Bot]):
    @hybrid_command(description="Buy something")
    async def buy(self, ctx: Context[Bot], item: str, amount: Annotated[int, Option(min_value=1)] = 1) -> None:
        _ = await ctx.send(f"Bought {amount} x {item}")

    @buy.autocomplete("item")
    async def item_names(self, ctx: Context[Bot], current: str) -> list[Choice]:
        del ctx
        return [Choice(name, name) for name in ITEMS if name.startswith(current.lower())]


# [/docs:autocomplete]


# [docs:checks]
STAFF_CHANNEL = 123456789012345678


def in_staff_channel(ctx: Context[BotLike]) -> bool:
    return ctx.channel_id == STAFF_CHANNEL


class Admin(Cog[Bot]):
    @is_owner()
    @command(description="Reload an extension")
    async def reload(self, ctx: Context[Bot], name: str) -> None:
        await ctx.bot.reload_extension(name)
        _ = await ctx.send(f"Reloaded {name}")

    @cooldown(2, 30, BucketType.GUILD)
    @has_permissions(Permissions.MANAGE_MESSAGES)
    @guild_only()
    @hybrid_command(description="Post an announcement")
    async def announce(self, ctx: Context[Bot], *, text: str) -> None:
        _ = await ctx.send(text)

    @check(in_staff_channel)
    @command(description="Only in the staff channel")
    async def staff(self, ctx: Context[Bot]) -> None:
        _ = await ctx.send("Hello, staff.")

    @override
    async def cog_check(self, ctx: Context[Bot]) -> bool:
        # Runs before every command in this cog.
        return ctx.guild_id is not None


# [/docs:checks]


# [docs:errors]
def add_divide(bot: Bot) -> None:
    @bot.hybrid_command(description="Divide two numbers")
    async def divide(ctx: Context[Bot], a: int, b: int) -> None:
        _ = await ctx.send(str(a / b))

    @divide.error
    async def divide_error(ctx: Context[BotLike], error: CommandError) -> None:
        _ = await ctx.send(f"Can't do that: {error}", ephemeral=True)


class Errors(Cog[Bot]):
    @override
    async def cog_command_error(self, ctx: Context[Bot], error: CommandError) -> bool:
        if isinstance(error, CommandOnCooldown):
            _ = await ctx.send(f"Slow down, try again in {error.retry_after:.0f}s.", ephemeral=True)
            return True  # handled: the bot's handler is not called
        return False


class MyBot(Bot):
    @override
    async def on_command_error(self, ctx: Context[Bot], error: CommandError) -> None:
        if isinstance(error, MissingPermissions):
            _ = await ctx.send(f"You need {error.missing!r}.", ephemeral=True)
        elif isinstance(error, CommandInvokeError):
            log.error("%s raised", ctx.command.qualified_name, exc_info=error.original)
        else:
            _ = await ctx.send(str(error), ephemeral=True)


# [/docs:errors]
