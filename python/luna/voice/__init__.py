"""Voice: join a channel and play audio.

``client = await bot.voice.join(guild_id, channel_id)`` connects, ``track = await
client.play("song.mp3")`` plays a file (or ``bytes``), and ``await track.ended()`` waits for
it to finish. Encryption, including Discord's end-to-end DAVE protocol, and Opus encoding run
in Rust through songbird.

A voice connection lives in one process: a rolling restart or handoff disconnects it, and the
new worker has to join again.
"""

from luna._native import Track, VoiceListener
from luna.voice.client import AudioSource, VoiceClient
from luna.voice.manager import VoiceManager

__all__ = ("AudioSource", "Track", "VoiceClient", "VoiceListener", "VoiceManager")
