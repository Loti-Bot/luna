//! Voice connections through songbird's driver.
//!
//! The driver owns the voice websocket, UDP, encryption (including DAVE end-to-end
//! encryption) and Opus encoding. The main gateway half stays with the caller: send a voice
//! state update (opcode 4) on the guild's shard, wait for the `VOICE_STATE_UPDATE` carrying
//! this bot's `session_id` and the `VOICE_SERVER_UPDATE` carrying `token` and `endpoint`,
//! then pass all three to [`VoiceCall::connect`].

mod listen;

use std::num::NonZeroU64;
use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use songbird::events::{CoreEvent, Event, EventContext, EventHandler, TrackEvent};
use songbird::input::{File, Input};
use songbird::tracks::{PlayMode, TrackHandle};
use songbird::{Config, ConnectionInfo, Driver};
use tokio::sync::{Mutex, watch};

use listen::Names;
pub use listen::{Listener, SAMPLE_RATE, Utterance};

#[derive(Debug, thiserror::Error)]
pub enum VoiceError {
    #[error("{0} must be a non-zero snowflake")]
    InvalidId(&'static str),
    #[error("voice connection failed: {0}")]
    Connect(String),
    #[error("the track is no longer playing")]
    TrackGone,
}

/// What the gateway sent for one voice connection. `Debug` hides the token.
#[derive(Clone)]
pub struct VoiceServer {
    pub guild_id: u64,
    pub channel_id: u64,
    pub user_id: u64,
    pub session_id: String,
    pub endpoint: String,
    pub token: String,
}

impl std::fmt::Debug for VoiceServer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VoiceServer")
            .field("guild_id", &self.guild_id)
            .field("channel_id", &self.channel_id)
            .field("endpoint", &self.endpoint)
            .finish_non_exhaustive()
    }
}

fn id(value: u64, name: &'static str) -> Result<NonZeroU64, VoiceError> {
    NonZeroU64::new(value).ok_or(VoiceError::InvalidId(name))
}

/// Audio to play. The format is probed: MP3, AAC in MP4, FLAC, WAV, Vorbis and Opus.
#[derive(Debug)]
pub enum Source {
    File(PathBuf),
    Bytes(Vec<u8>),
}

/// How a track stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrackEnd {
    Finished,
    Stopped,
    Failed,
}

/// One voice connection. Created inside a Tokio runtime: the driver spawns its tasks there.
#[derive(Debug)]
pub struct VoiceCall {
    driver: Mutex<Driver>,
    listener: Mutex<Option<Arc<Listener>>>,
    /// Which member each audio stream belongs to, kept from the moment the call exists.
    names: Names,
}

impl Default for VoiceCall {
    fn default() -> Self {
        Self::new()
    }
}

impl VoiceCall {
    #[must_use]
    pub fn new() -> Self {
        crate::install_crypto_provider();
        let names = Names::default();
        let mut driver = Driver::new(Config::default());
        // Discord names the streams of everyone already in a channel as the bot joins, before
        // anyone has had the chance to start listening. A listener that only learnt names from
        // then on never found out who those members were and dropped all they said.
        for event in [CoreEvent::SpeakingStateUpdate, CoreEvent::ClientDisconnect] {
            driver.add_global_event(Event::Core(event), names.clone());
        }
        Self { driver: Mutex::new(driver), listener: Mutex::new(None), names }
    }

    /// Connects, or moves the connection to a new server or channel.
    pub async fn connect(&self, server: VoiceServer) -> Result<(), VoiceError> {
        let info = ConnectionInfo {
            channel_id: id(server.channel_id, "channel_id")?.into(),
            guild_id: id(server.guild_id, "guild_id")?.into(),
            user_id: id(server.user_id, "user_id")?.into(),
            endpoint: server.endpoint,
            session_id: server.session_id,
            token: server.token,
        };
        // Hold the lock only to submit; the handshake itself is awaited unlocked.
        let pending = self.driver.lock().await.connect(info);
        pending.await.map_err(|e| VoiceError::Connect(e.to_string()))
    }

    /// Replaces whatever is playing.
    pub async fn play(&self, source: Source) -> Result<Track, VoiceError> {
        let input: Input = match source {
            Source::File(path) => File::new(path).into(),
            Source::Bytes(bytes) => bytes.into(),
        };
        let handle = self.driver.lock().await.play_only_input(input);
        Track::watch(handle)
    }

    /// Starts hearing the channel. Nobody is heard until [`Listener::allow`] names them, and
    /// the bot must not have joined deafened. Every call returns the same listener.
    pub async fn listen(&self) -> Arc<Listener> {
        let mut listener = self.listener.lock().await;
        if let Some(listener) = listener.as_ref() {
            return Arc::clone(listener);
        }

        let (created, ear) = Listener::start();
        for (ssrc, user_id) in self.names.known() {
            created.identify(ssrc, user_id);
        }
        let mut driver = self.driver.lock().await;
        for event in [CoreEvent::SpeakingStateUpdate, CoreEvent::ClientDisconnect, CoreEvent::RtpPacket] {
            driver.add_global_event(Event::Core(event), ear.clone());
        }
        Arc::clone(listener.insert(Arc::new(created)))
    }

    pub async fn stop(&self) {
        self.driver.lock().await.stop();
    }

    pub async fn set_mute(&self, mute: bool) {
        self.driver.lock().await.mute(mute);
    }

    /// Disconnects from voice. The caller also sends opcode 4 with a null channel.
    pub async fn leave(&self) {
        let mut driver = self.driver.lock().await;
        driver.stop();
        driver.leave();
    }
}

/// A playing track.
#[derive(Debug, Clone)]
pub struct Track {
    handle: TrackHandle,
    ended: watch::Receiver<Option<TrackEnd>>,
}

struct EndNotifier(watch::Sender<Option<TrackEnd>>);

#[async_trait]
impl EventHandler for EndNotifier {
    async fn act(&self, ctx: &EventContext<'_>) -> Option<Event> {
        if let EventContext::Track(tracks) = ctx {
            let outcome = match tracks.first().map(|(state, _)| &state.playing) {
                Some(PlayMode::Errored(_)) => TrackEnd::Failed,
                Some(PlayMode::Stop) => TrackEnd::Stopped,
                _ => TrackEnd::Finished,
            };
            let _ = self.0.send(Some(outcome));
        }
        None
    }
}

impl Track {
    fn watch(handle: TrackHandle) -> Result<Self, VoiceError> {
        let (tx, ended) = watch::channel(None);
        for event in [TrackEvent::End, TrackEvent::Error] {
            handle.add_event(Event::Track(event), EndNotifier(tx.clone())).map_err(|_| VoiceError::TrackGone)?;
        }
        Ok(Self { handle, ended })
    }

    pub fn pause(&self) -> Result<(), VoiceError> {
        self.handle.pause().map_err(|_| VoiceError::TrackGone)
    }

    pub fn resume(&self) -> Result<(), VoiceError> {
        self.handle.play().map_err(|_| VoiceError::TrackGone)
    }

    pub fn stop(&self) -> Result<(), VoiceError> {
        self.handle.stop().map_err(|_| VoiceError::TrackGone)
    }

    /// 1.0 is the original volume.
    pub fn set_volume(&self, volume: f32) -> Result<(), VoiceError> {
        self.handle.set_volume(volume).map_err(|_| VoiceError::TrackGone)
    }

    /// Resolves once the track finished, was stopped or replaced, or failed to decode.
    pub async fn ended(&self) -> TrackEnd {
        let mut ended = self.ended.clone();
        match ended.wait_for(Option::is_some).await {
            Ok(outcome) => outcome.unwrap_or(TrackEnd::Stopped),
            // The driver dropped the track without an event: it is gone either way.
            Err(_) => TrackEnd::Stopped,
        }
    }
}
