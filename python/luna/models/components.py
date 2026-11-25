"""Message and modal components, including the Components v2 layout components.

Layout components (:class:`Container`, :class:`Section`, :class:`TextDisplay`,
:class:`MediaGallery`, :class:`FileDisplay`, :class:`Separator`) and :class:`OverflowMenu` need the
``IS_COMPONENTS_V2`` message flag, and a message with that flag can carry no ``content``,
``embeds``, ``poll`` or stickers; :func:`needs_components_v2` tells whether a list of
components requires it. Media refer to uploads as ``attachment://<filename>``.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Literal

import msgspec
from msgspec import UNSET, UnsetType

from luna.models.base import Payload
from luna.models.expressions import PartialEmoji

__all__ = (
    "IS_COMPONENTS_V2",
    "ActionRow",
    "Button",
    "ChannelSelect",
    "Checkbox",
    "CheckboxGroup",
    "ChoiceOption",
    "Component",
    "Container",
    "FileDisplay",
    "FileUpload",
    "Label",
    "LayoutComponent",
    "MediaGallery",
    "MediaGalleryItem",
    "MentionableSelect",
    "MenuActionItem",
    "OverflowMenu",
    "OverflowMenuGroup",
    "RadioGroup",
    "RoleSelect",
    "Section",
    "SelectDefaultValue",
    "SelectOption",
    "Separator",
    "StringSelect",
    "TextDisplay",
    "TextInput",
    "Thumbnail",
    "UnfurledMedia",
    "UserSelect",
    "needs_components_v2",
)

IS_COMPONENTS_V2 = 1 << 15
"""Message flag that switches a message to layout components."""


class Button(Payload, tag_field="type", tag=2, kw_only=True):
    style: int
    label: str | UnsetType = UNSET
    emoji: PartialEmoji | UnsetType = UNSET
    custom_id: str | UnsetType = UNSET
    url: str | UnsetType = UNSET
    sku_id: int | UnsetType = UNSET
    disabled: bool = False
    id: int | UnsetType = UNSET


class MenuActionItem(Payload, tag_field="type", tag=26, kw_only=True):
    """One entry of an :class:`OverflowMenu`. ``style`` is 1 (default), 2 (danger) or 3 (link);
    a link item has a ``url`` and no ``custom_id``, and its clicks never reach the bot."""

    label: str
    style: int
    custom_id: str | UnsetType = UNSET
    description: str | UnsetType = UNSET
    url: str | UnsetType = UNSET
    emoji: PartialEmoji | UnsetType = UNSET
    disabled: bool = False
    id: int | UnsetType = UNSET


class OverflowMenuGroup(Payload, kw_only=True):
    components: list[MenuActionItem]
    label: str | UnsetType = UNSET


class OverflowMenu(Payload, tag_field="type", tag=25, kw_only=True):
    """A button that opens a menu of grouped :class:`MenuActionItem` entries. It sits in an
    :class:`ActionRow` like a button, or beside a :class:`Section`, and needs
    :data:`IS_COMPONENTS_V2`. Its items count towards the message's component limit."""

    groups: list[OverflowMenuGroup]
    id: int | UnsetType = UNSET


class SelectOption(Payload, kw_only=True):
    label: str
    value: str
    description: str | UnsetType = UNSET
    emoji: PartialEmoji | UnsetType = UNSET
    default: bool = False


class SelectDefaultValue(Payload, kw_only=True):
    id: int
    type: Literal["user", "role", "channel"]


class StringSelect(Payload, tag_field="type", tag=3, kw_only=True):
    custom_id: str
    options: list[SelectOption]
    placeholder: str | UnsetType = UNSET
    min_values: int = 1
    max_values: int = 1
    required: bool | UnsetType = UNSET
    """Only in modals."""
    disabled: bool = False
    id: int | UnsetType = UNSET


class TextInput(Payload, tag_field="type", tag=4, kw_only=True):
    custom_id: str
    style: int
    label: str | UnsetType = UNSET
    """Deprecated inside a :class:`Label`, which carries the label instead."""
    min_length: int | UnsetType = UNSET
    max_length: int | UnsetType = UNSET
    required: bool = True
    value: str | UnsetType = UNSET
    placeholder: str | UnsetType = UNSET
    id: int | UnsetType = UNSET


class _EntitySelect(Payload, kw_only=True):
    custom_id: str
    placeholder: str | UnsetType = UNSET
    default_values: list[SelectDefaultValue] | UnsetType = UNSET
    min_values: int = 1
    max_values: int = 1
    required: bool | UnsetType = UNSET
    disabled: bool = False
    id: int | UnsetType = UNSET


class UserSelect(_EntitySelect, tag_field="type", tag=5, kw_only=True): ...


class RoleSelect(_EntitySelect, tag_field="type", tag=6, kw_only=True): ...


class MentionableSelect(_EntitySelect, tag_field="type", tag=7, kw_only=True): ...


class ChannelSelect(_EntitySelect, tag_field="type", tag=8, kw_only=True):
    channel_types: list[int] | UnsetType = UNSET


class UnfurledMedia(Payload, kw_only=True):
    """A URL, or ``attachment://<filename>`` for a file sent with the message. The other
    fields are filled in by Discord on received messages."""

    url: str
    proxy_url: str | UnsetType = UNSET
    width: int | UnsetType | None = UNSET
    height: int | UnsetType | None = UNSET
    content_type: str | UnsetType = UNSET
    attachment_id: int | UnsetType = UNSET


class TextDisplay(Payload, tag_field="type", tag=10, kw_only=True):
    content: str
    id: int | UnsetType = UNSET


class Thumbnail(Payload, tag_field="type", tag=11, kw_only=True):
    media: UnfurledMedia
    description: str | UnsetType | None = UNSET
    spoiler: bool = False
    id: int | UnsetType = UNSET


class Section(Payload, tag_field="type", tag=9, kw_only=True):
    """One to three text displays with a button or thumbnail beside them."""

    components: list[TextDisplay]
    accessory: Button | Thumbnail | OverflowMenu
    id: int | UnsetType = UNSET


class MediaGalleryItem(Payload, kw_only=True):
    media: UnfurledMedia
    description: str | UnsetType | None = UNSET
    spoiler: bool = False


class MediaGallery(Payload, tag_field="type", tag=12, kw_only=True):
    items: list[MediaGalleryItem]
    """One to ten items."""
    id: int | UnsetType = UNSET


class FileDisplay(Payload, tag_field="type", tag=13, kw_only=True):
    """Discord's "File" component. ``file.url`` must be an ``attachment://`` reference."""

    file: UnfurledMedia
    spoiler: bool = False
    id: int | UnsetType = UNSET


class Separator(Payload, tag_field="type", tag=14, kw_only=True):
    divider: bool = True
    spacing: Literal[1, 2] = 1
    """1 for small padding, 2 for large."""
    id: int | UnsetType = UNSET


class ActionRow(Payload, tag_field="type", tag=1, kw_only=True):
    components: list[
        Button | OverflowMenu | StringSelect | TextInput | UserSelect | RoleSelect | MentionableSelect | ChannelSelect
    ]
    id: int | UnsetType = UNSET


class Container(Payload, tag_field="type", tag=17, kw_only=True):
    components: list[ActionRow | TextDisplay | Section | MediaGallery | Separator | FileDisplay]
    accent_color: int | UnsetType | None = UNSET
    spoiler: bool = False
    id: int | UnsetType = UNSET


class FileUpload(Payload, tag_field="type", tag=19, kw_only=True):
    """Modal only. ``file_types`` filters by ``image``, ``video``, ``audio`` or ``.ext``."""

    custom_id: str
    min_values: int = 1
    max_values: int = 1
    required: bool = True
    file_types: list[str] | UnsetType = UNSET
    id: int | UnsetType = UNSET


class ChoiceOption(Payload, kw_only=True):
    """An option of a :class:`RadioGroup` or :class:`CheckboxGroup`."""

    value: str
    label: str
    description: str | UnsetType = UNSET
    default: bool = False


class RadioGroup(Payload, tag_field="type", tag=21, kw_only=True):
    custom_id: str
    options: list[ChoiceOption] = msgspec.field(default_factory=list[ChoiceOption])
    """Two to ten options."""
    required: bool = True
    id: int | UnsetType = UNSET


class CheckboxGroup(Payload, tag_field="type", tag=22, kw_only=True):
    custom_id: str
    options: list[ChoiceOption] = msgspec.field(default_factory=list[ChoiceOption])
    min_values: int | UnsetType = UNSET
    max_values: int | UnsetType = UNSET
    required: bool = True
    id: int | UnsetType = UNSET


class Checkbox(Payload, tag_field="type", tag=23, kw_only=True):
    custom_id: str
    default: bool = False
    id: int | UnsetType = UNSET


class Label(Payload, tag_field="type", tag=18, kw_only=True):
    """Modal only: a label and description around one input."""

    label: str
    component: (
        TextInput
        | StringSelect
        | UserSelect
        | RoleSelect
        | MentionableSelect
        | ChannelSelect
        | FileUpload
        | RadioGroup
        | CheckboxGroup
        | Checkbox
    )
    description: str | UnsetType = UNSET
    id: int | UnsetType = UNSET


type Component = ActionRow | Container | Section | TextDisplay | MediaGallery | FileDisplay | Separator | Label
"""A top-level component of a message or modal."""

type LayoutComponent = ActionRow | Container | Section | TextDisplay | MediaGallery | FileDisplay | Separator
"""A top-level component of a Components v2 message. Such a message has no ``content`` or embeds."""

_V2_LAYOUT = (Container, Section, TextDisplay, MediaGallery, FileDisplay, Separator)


def needs_components_v2(components: Sequence[Component]) -> bool:
    """Whether a message with these components must set :data:`IS_COMPONENTS_V2`: any layout
    component, or an action row holding an :class:`OverflowMenu`."""
    return any(
        isinstance(c, _V2_LAYOUT)
        or (isinstance(c, ActionRow) and any(isinstance(i, OverflowMenu) for i in c.components))
        for c in components
    )
