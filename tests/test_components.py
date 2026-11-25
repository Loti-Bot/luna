from __future__ import annotations

import msgspec

from luna.models import (
    ActionRow,
    Button,
    Container,
    FileDisplay,
    Label,
    MediaGallery,
    MediaGalleryItem,
    MenuActionItem,
    OverflowMenu,
    OverflowMenuGroup,
    RadioGroup,
    Section,
    Separator,
    TextDisplay,
    Thumbnail,
    UnfurledMedia,
    needs_components_v2,
)
from luna.models.components import ChoiceOption


def test_layout_components_encode_with_their_type_tags() -> None:
    container = Container(
        accent_color=0x5865F2,
        components=[
            Section(
                components=[TextDisplay(content="**Now playing**")],
                accessory=Thumbnail(media=UnfurledMedia(url="attachment://cover.png")),
            ),
            Separator(spacing=2),
            MediaGallery(items=[MediaGalleryItem(media=UnfurledMedia(url="https://example.com/a.png"))]),
            FileDisplay(file=UnfurledMedia(url="attachment://track.mp3")),
            ActionRow(components=[Button(style=1, label="Skip", custom_id="skip")]),
        ],
    )
    assert msgspec.json.decode(msgspec.json.encode(container)) == {
        "type": 17,
        "accent_color": 0x5865F2,
        "components": [
            {
                "type": 9,
                "components": [{"type": 10, "content": "**Now playing**"}],
                "accessory": {"type": 11, "media": {"url": "attachment://cover.png"}},
            },
            {"type": 14, "spacing": 2},
            {"type": 12, "items": [{"media": {"url": "https://example.com/a.png"}}]},
            {"type": 13, "file": {"url": "attachment://track.mp3"}},
            {"type": 1, "components": [{"type": 2, "style": 1, "label": "Skip", "custom_id": "skip"}]},
        ],
    }


def test_modal_label_wraps_an_input() -> None:
    label = Label(
        label="Favourite colour",
        component=RadioGroup(
            custom_id="colour", options=[ChoiceOption(value="r", label="Red"), ChoiceOption(value="b", label="Blue")]
        ),
    )
    encoded = msgspec.json.encode(label)
    assert encoded.startswith(b'{"type":18,')
    assert b'"component":{"type":21,' in encoded


def test_only_layout_components_need_the_v2_flag() -> None:
    row = ActionRow(components=[Button(style=1, label="ok", custom_id="ok")])
    assert not needs_components_v2([row])
    assert needs_components_v2([row, TextDisplay(content="hi")])


def test_overflow_menu_encodes_and_needs_the_v2_flag() -> None:
    menu = OverflowMenu(
        groups=[
            OverflowMenuGroup(
                label="Manage",
                components=[
                    MenuActionItem(label="Rename", style=1, custom_id="rename", description="Pick a new name"),
                    MenuActionItem(label="Delete", custom_id="delete", style=2),
                ],
            ),
            OverflowMenuGroup(components=[MenuActionItem(label="Docs", style=3, url="https://example.com")]),
        ]
    )
    assert msgspec.json.decode(msgspec.json.encode(menu)) == {
        "type": 25,
        "groups": [
            {
                "label": "Manage",
                "components": [
                    {
                        "type": 26,
                        "label": "Rename",
                        "style": 1,
                        "custom_id": "rename",
                        "description": "Pick a new name",
                    },
                    {"type": 26, "label": "Delete", "style": 2, "custom_id": "delete"},
                ],
            },
            {"components": [{"type": 26, "label": "Docs", "style": 3, "url": "https://example.com"}]},
        ],
    }
    assert needs_components_v2([ActionRow(components=[Button(style=1, label="ok", custom_id="ok"), menu])])
    section = Section(components=[TextDisplay(content="Server")], accessory=menu)
    assert msgspec.json.decode(msgspec.json.encode(section))["accessory"]["type"] == 25
