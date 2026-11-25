"""Code shown in docs/views.md; tests/test_docs_snippets.py checks it."""

from __future__ import annotations

from typing import override

from luna import Bot, Cog, Context
from luna.commands import hybrid_command
from luna.models import Button, Container, Section, SelectOption, TextDisplay
from luna.views import ButtonStyle, ComponentContext, MenuItemStyle, View, button, menu_item, select

TICKETS: dict[int, str] = {}


# [docs:view]
class Tickets(View[Bot]):
    @button("Open ticket", style=ButtonStyle.SUCCESS)
    async def open(self, ctx: ComponentContext[Bot]) -> None:
        # custom_id defaults to "Tickets.open".
        _ = await ctx.interaction.respond("Opened.", ephemeral=True)

    @button("Close", style=ButtonStyle.DANGER, custom_id="tickets:close:{ticket}")
    async def close(self, ctx: ComponentContext[Bot]) -> None:
        # "{ticket}" is filled in when the message is sent and comes back in ctx.params.
        _ = TICKETS.pop(int(ctx.params["ticket"]), None)
        _ = await ctx.interaction.update_message(components=[])

    @select(
        options=[SelectOption(label="Billing", value="billing"), SelectOption(label="Bug", value="bug")],
        placeholder="Topic",
        custom_id="tickets:topic:{ticket}",
    )
    async def topic(self, ctx: ComponentContext[Bot]) -> None:
        TICKETS[int(ctx.params["ticket"])] = ctx.values[0]
        await ctx.interaction.defer_update()


class Support(Cog[Bot]):
    def __init__(self, bot: Bot) -> None:
        self.bot: Bot = bot

    @override
    async def cog_load(self) -> None:
        # Register before events arrive, so clicks on messages sent before a restart still work.
        self.bot.add_view(Tickets())

    @hybrid_command(description="Open the support panel")
    async def support(self, ctx: Context[Bot]) -> None:
        _ = await ctx.send("Need help?", components=Tickets().rows(ticket=42))


class MyBot(Bot):
    @override
    async def setup_hook(self) -> None:
        await self.add_cog(Support(self))


# [/docs:view]


# [docs:checks]
class StaffOnly(View[Bot]):
    @button("Approve", style=ButtonStyle.PRIMARY, custom_id="staff:approve:{request}")
    async def approve(self, ctx: ComponentContext[Bot]) -> None:
        _ = await ctx.interaction.respond(f"Approved request {ctx.params['request']}.")

    @override
    async def interaction_check(self, ctx: ComponentContext[Bot]) -> bool:
        if ctx.author.id in ctx.bot.owner_ids:
            return True
        _ = await ctx.interaction.respond("Only the owners can do that.", ephemeral=True)
        return False


# [/docs:checks]


# [docs:layout]
def ticket_card(ticket: int) -> Container:
    close = Tickets().component("close", ticket=ticket)
    assert isinstance(close, Button)
    return Container(
        components=[
            Section(components=[TextDisplay(content=f"Ticket #{ticket}")], accessory=close),
            TextDisplay(content="A moderator will be with you shortly."),
        ],
    )


class Cards(Cog[Bot]):
    @hybrid_command(description="Show a ticket")
    async def ticket(self, ctx: Context[Bot], number: int) -> None:
        # A layout component sets the IS_COMPONENTS_V2 flag; such a message can't also have content.
        _ = await ctx.send(components=[ticket_card(number)])


# [/docs:layout]


# [docs:menu]
class ServerCard(View[Bot]):
    @button("Join", style=ButtonStyle.PRIMARY, custom_id="server:join:{server}")
    async def join(self, ctx: ComponentContext[Bot]) -> None:
        _ = await ctx.interaction.respond(f"Joining server {ctx.params['server']}.", ephemeral=True)

    @menu_item("Rename", menu="manage", group="Edit", custom_id="server:rename:{server}")
    async def rename(self, ctx: ComponentContext[Bot]) -> None:
        _ = await ctx.interaction.respond("What should it be called?", ephemeral=True)

    @menu_item("Delete", menu="manage", group="Edit", style=MenuItemStyle.DANGER, custom_id="server:delete:{server}")
    async def delete(self, ctx: ComponentContext[Bot]) -> None:
        _ = await ctx.interaction.update_message(components=[TextDisplay(content="Deleted.")])

    @menu_item("Report", menu="manage", description="Tell the moderators", custom_id="server:report:{server}")
    async def report(self, ctx: ComponentContext[Bot]) -> None:
        _ = await ctx.interaction.respond("Reported.", ephemeral=True)


class Servers(Cog[Bot]):
    @hybrid_command(description="Show a server")
    async def server(self, ctx: Context[Bot], number: int) -> None:
        # The menu makes this a Components v2 message, so the text goes in a TextDisplay.
        _ = await ctx.send(components=[TextDisplay(content=f"Server #{number}"), *ServerCard().rows(server=number)])


# [/docs:menu]
