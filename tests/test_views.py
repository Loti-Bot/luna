from __future__ import annotations

import asyncio
from typing import override

import msgspec
import pytest

from luna import Bot
from luna.errors import LunaError
from luna.models import Interaction, InteractionData, SelectOption
from luna.views import ButtonStyle, ComponentContext, View, ViewItem, ViewStore, button, select
from tests.fakes import AUTHOR, FakeBot, message


class Tickets(View[FakeBot]):
    def __init__(self) -> None:
        self.calls: list[tuple[str, dict[str, str], list[str]]] = []

    @button("Open", style=ButtonStyle.SUCCESS)
    async def open(self, ctx: ComponentContext[FakeBot]) -> None:
        self.calls.append(("open", ctx.params, ctx.values))

    @button("Close", style=ButtonStyle.DANGER, custom_id="tickets:close:{ticket}")
    async def close(self, ctx: ComponentContext[FakeBot]) -> None:
        self.calls.append(("close", ctx.params, ctx.values))

    @select(options=[SelectOption(label="Bug", value="bug"), SelectOption(label="Other", value="other")])
    async def topic(self, ctx: ComponentContext[FakeBot]) -> None:
        self.calls.append(("topic", ctx.params, ctx.values))


def click(custom_id: str, *, values: list[str] | None = None, message_id: int | None = None) -> Interaction:
    msg = message("") if message_id is None else msgspec.structs.replace(message(""), id=message_id)
    return Interaction(
        id=1,
        application_id=1,
        type=Interaction.MESSAGE_COMPONENT,
        token="token",
        data=InteractionData(custom_id=custom_id, component_type=2, values=values or []),
        channel_id=msg.channel_id,
        user=AUTHOR,
        message=msg,
    )


def test_rows_lay_out_items_and_fill_placeholders() -> None:
    assert msgspec.json.decode(msgspec.json.encode(Tickets().rows(ticket=42))) == [
        {
            "type": 1,
            "components": [
                {"type": 2, "style": 3, "label": "Open", "custom_id": "Tickets.open"},
                {"type": 2, "style": 4, "label": "Close", "custom_id": "tickets:close:42"},
            ],
        },
        {
            "type": 1,
            "components": [
                {
                    "type": 3,
                    "custom_id": "Tickets.topic",
                    "options": [{"label": "Bug", "value": "bug"}, {"label": "Other", "value": "other"}],
                }
            ],
        },
    ]


def test_rendering_rejects_missing_params_and_long_ids() -> None:
    with pytest.raises(LunaError, match="ticket"):
        _ = Tickets().rows()
    with pytest.raises(LunaError, match="100"):
        _ = Tickets().rows(ticket="x" * 100)


def test_layout_errors_surface_when_the_class_is_defined() -> None:
    async def noop(view: View, ctx: ComponentContext[FakeBot]) -> None:
        del view, ctx

    with pytest.raises(ValueError, match="no room"):
        _ = type("Crowded", (View,), {"a": select("user", row=0)(noop), "b": button("b", row=0)(noop)})
    with pytest.raises(ValueError, match="more than one item"):
        _ = type("Same", (View,), {"a": button("a", custom_id="same")(noop), "b": button("b", custom_id="same")(noop)})


def test_dispatch_routes_exact_templated_and_select_ids() -> None:
    async def main() -> None:
        store: ViewStore[FakeBot] = ViewStore()
        view = Tickets()
        store.add(view)
        bot = FakeBot()
        assert await store.dispatch(bot, click("Tickets.open"))
        assert await store.dispatch(bot, click("tickets:close:7"))
        assert await store.dispatch(bot, click("Tickets.topic", values=["bug"]))
        assert not await store.dispatch(bot, click("someone-elses-button"))
        assert view.calls == [("open", {}, []), ("close", {"ticket": "7"}, []), ("topic", {}, ["bug"])]

    asyncio.run(main())


def test_message_scoped_views_win_and_foreign_classes_cannot_take_an_id() -> None:
    async def main() -> None:
        store: ViewStore[FakeBot] = ViewStore()
        everywhere, here = Tickets(), Tickets()
        store.add(everywhere)
        store.add(here, message_id=99)
        _ = await store.dispatch(FakeBot(), click("Tickets.open", message_id=99))
        _ = await store.dispatch(FakeBot(), click("Tickets.open", message_id=98))
        assert [c[0] for c in here.calls] == ["open"]
        assert [c[0] for c in everywhere.calls] == ["open"]

        class Impostor(View[FakeBot]):
            @button("Open", custom_id="Tickets.open")
            async def open(self, ctx: ComponentContext[FakeBot]) -> None:
                del ctx

        with pytest.raises(LunaError, match="already handled"):
            store.add(Impostor())
        store.remove(here, message_id=99)
        _ = await store.dispatch(FakeBot(), click("Tickets.open", message_id=99))
        assert len(everywhere.calls) == 2

    asyncio.run(main())


def test_check_and_errors_go_to_the_view() -> None:
    class Guarded(View[FakeBot]):
        def __init__(self) -> None:
            self.errors: list[Exception] = []

        @override
        async def interaction_check(self, ctx: ComponentContext[FakeBot]) -> bool:
            return ctx.custom_id == "Guarded.boom"

        @override
        async def on_error(
            self, ctx: ComponentContext[FakeBot], item: ViewItem[object, FakeBot], error: Exception
        ) -> None:
            del ctx, item
            self.errors.append(error)

        @button("boom")
        async def boom(self, ctx: ComponentContext[FakeBot]) -> None:
            raise RuntimeError(ctx.author.username)

        @button("never")
        async def never(self, ctx: ComponentContext[FakeBot]) -> None:
            raise AssertionError(ctx.custom_id)

    async def main() -> None:
        store: ViewStore[FakeBot] = ViewStore()
        view = Guarded()
        store.add(view)
        _ = await store.dispatch(FakeBot(), click("Guarded.never"))
        _ = await store.dispatch(FakeBot(), click("Guarded.boom"))
        assert [str(e) for e in view.errors] == ["author"]

    asyncio.run(main())


def test_bot_routes_component_interactions_to_views() -> None:
    class Panel(View[Bot]):
        def __init__(self) -> None:
            self.clicked: list[str] = []

        @button("Go")
        async def go(self, ctx: ComponentContext[Bot]) -> None:
            self.clicked.append(ctx.custom_id)

    async def main() -> None:
        bot = Bot("token")
        panel = Panel()
        bot.add_view(panel)
        await bot.process_interaction(click("Panel.go"))
        bot.remove_view(panel)
        await bot.process_interaction(click("Panel.go"))
        assert panel.clicked == ["Panel.go"]

    asyncio.run(main())


class Broad(View[FakeBot]):
    @button("Any", custom_id="t:{rest}")
    async def any(self, ctx: ComponentContext[FakeBot]) -> None:
        del ctx


class Narrow(View[FakeBot]):
    @button("Close", custom_id="t:{id}:close")
    async def close(self, ctx: ComponentContext[FakeBot]) -> None:
        del ctx

    @button("Bare", custom_id="{kind}-bare")
    async def bare(self, ctx: ComponentContext[FakeBot]) -> None:
        del ctx


def test_overlapping_templates_match_in_registration_order() -> None:
    store: ViewStore[FakeBot] = ViewStore()
    narrow, broad = Narrow(), Broad()
    store.add(narrow)
    store.add(broad)
    found = store.find("t:5:close", None)
    assert found is not None
    assert found[0] is narrow
    assert found[2] == {"id": "5"}
    found = store.find("x-bare", None)
    assert found is not None
    assert found[2] == {"kind": "x"}
    store.remove(narrow)
    found = store.find("t:5:close", None)
    assert found is not None
    assert found[0] is broad
    assert found[2] == {"rest": "5:close"}
    assert store.find("x-bare", None) is None
    assert store.find("u:5", None) is None


def test_message_scoped_templates() -> None:
    store: ViewStore[FakeBot] = ViewStore()
    here = Tickets()
    store.add(here, message_id=99)
    found = store.find("tickets:close:3", 99)
    assert found is not None
    assert found[0] is here
    assert store.find("tickets:close:3", 98) is None
    store.remove(here, message_id=99)
    assert len(store) == 0
    assert store.find("tickets:close:3", 99) is None
