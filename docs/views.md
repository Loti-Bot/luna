# Views and components

A `View` routes button and select clicks to its methods by `custom_id` alone. Nothing about a
sent message has to be stored, so its components keep working across restarts, rolling deploys
and clusters.

## Persistent views

```{literalinclude} snippets/views.py
:language: python
:start-after: "# [docs:view]"
:end-before: "# [/docs:view]"
```

- An item's id defaults to `ClassName.method`. Renaming either one breaks the buttons on
  messages that were already sent, so set `custom_id=` on anything you might rename.
- `{name}` placeholders carry per-message state into `ctx.params`. Rendered ids are capped at
  100 characters.
- Items fill rows in declaration order: five buttons, or one select, per row; `row=` pins an
  item to a row. A layout that cannot fit fails when the class is defined.
- `view.rows(**params)` renders the action rows for a message, and
  `view.component("close", ticket=42)` renders one item.
- `bot.add_view(view, message_id=...)` binds a view to one message. That view takes precedence
  over views registered for every message.
- Adding a view of the same class again replaces it, so extension reloads just call `add_view`
  again. A different class that claims the same id raises `LunaError`.
- One instance handles every click, concurrently, so keep per-click state in the context or the
  `custom_id`, not on the view.

Each click must be answered within three seconds through `ctx.interaction`: `respond`,
`update_message`, `defer_update` (acknowledge and edit later), `defer`, or `show_modal`.
Selects deliver the chosen values in `ctx.values`; `select("user")`, `"role"`, `"mentionable"`
and `"channel"` are filled by Discord instead of `options`.

## Overflow menus

An overflow menu is a button that opens a list of actions. Declare each action with
`menu_item`; entries that share a `menu=` name render as one menu, which takes a button's place
in a row.

```{literalinclude} snippets/views.py
:language: python
:start-after: "# [docs:menu]"
:end-before: "# [/docs:menu]"
```

- `group=` puts entries under a labelled heading. Groups appear in order of first use, and
  entries without a group share an unlabelled one.
- `row=` on any entry pins the whole menu; entries of one menu cannot pin different rows.
- `view.component("manage", server=7)` renders the whole menu by its `menu=` name, for use as a
  `Section` accessory.
- Overflow menus need Components v2, so a message with one carries no `content`: send a
  `TextDisplay` alongside the rows. Each entry counts towards Discord's 40-component limit.
- {mod}`luna.models` has `OverflowMenu`, `OverflowMenuGroup` and `MenuActionItem` for building
  menus by hand, including link entries (`style=3` with a `url`), which never reach the bot.

## Checks and errors

```{literalinclude} snippets/views.py
:language: python
:start-after: "# [docs:checks]"
:end-before: "# [/docs:checks]"
```

Override `interaction_check` to drop clicks (respond in it to tell the user why), and `on_error`
to handle exceptions from callbacks. By default errors are logged.

## Components v2

{mod}`luna.models` has the layout components (`Container`, `Section`, `TextDisplay`,
`MediaGallery`, `FileDisplay`, `Separator`, `Thumbnail`, `OverflowMenu`) and the modal ones
(`Label`, the user/role/channel selects, `FileUpload`, `RadioGroup`, `CheckboxGroup`,
`Checkbox`). Pass them as `components=` to `ctx.send`, `channel.send`, `message.reply`,
`message.edit` and the other send methods: a layout sets the `IS_COMPONENTS_V2` flag by itself.

```{literalinclude} snippets/views.py
:language: python
:start-after: "# [docs:layout]"
:end-before: "# [/docs:layout]"
```

Discord rejects such a message if it also has `content` or embeds, so the send methods are
overloaded to make passing both a type error (and a `ValueError` at runtime). Put the text in a
`TextDisplay` instead.
