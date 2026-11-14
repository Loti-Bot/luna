# Voice

The bot can join voice channels and play audio files. The voice connection, encryption
(including Discord's DAVE end-to-end encryption) and Opus encoding run in Rust through songbird;
Luna does the gateway handshake and follows moves, server changes and disconnects.

Voice needs the `GUILD_VOICE_STATES` intent:

```{literalinclude} snippets/voice.py
:language: python
:start-after: "# [docs:intents]"
:end-before: "# [/docs:intents]"
:dedent:
```

## Playing

```{literalinclude} snippets/voice.py
:language: python
:start-after: "# [docs:play]"
:end-before: "# [/docs:play]"
:dedent:
```

- `bot.voice.join(guild_id, channel_id)` connects, or moves if the bot is already connected in
  that guild. It joins deafened unless `self_deaf=False`, and raises `TimeoutError` if Discord
  does not answer within `handshake_timeout` seconds. The guild must be on a shard this process
  runs.
- `client.play(source)` takes a file path or the file's bytes and replaces whatever was playing.
- `track.ended()` resolves to `"finished"`, `"stopped"` or `"failed"`. A `Track` can also
  `pause()`, `resume()`, `stop()` and `set_volume(...)`.
- `client.stop()` stops the current track, `client.set_mute(True)` stops sending audio without
  leaving, `client.move(channel_id)` switches channel, and `client.leave()` disconnects.
- `bot.voice.get(guild_id)` returns the guild's client or `None`.

In a cog:

```{literalinclude} snippets/voice.py
:language: python
:start-after: "# [docs:cog]"
:end-before: "# [/docs:cog]"
```

## Limits

A voice connection belongs to one process: a rolling restart, handoff or close leaves every
channel, and the new worker has to join again.

## Listening

```{literalinclude} snippets/voice.py
:language: python
:start-after: "# [docs:listen]"
:end-before: "# [/docs:listen]"
:dedent:
```

- Nobody is heard until `listener.allow(...)` names them. It replaces the list each time, and
  audio from anyone not on it is dropped before it is decoded. Speech in progress from someone
  taken off the list is discarded.
- An utterance ends when the speaker pauses for 0.6 seconds, or after 15 seconds without a pause.
  Anything shorter than 0.3 seconds is dropped.
- Audio is held in memory only. If utterances are not taken, the newest are dropped once 64 wait.
- A deafened bot is sent no audio, so join with `self_deaf=False`.

Listening to people is regulated nearly everywhere. Tell the channel's members and get the
consent your users' laws ask for before you allow anyone.
