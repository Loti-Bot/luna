//! A single gateway connection and its reconnect loop.

use std::borrow::Cow;
use std::collections::VecDeque;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, sleep, sleep_until, timeout};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, WebSocketConfig};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

use super::close::{CloseAction, action_for, describe};
use super::counts::EventCounts;
use super::filter::EventFilter;
use super::identify::{GateError, IdentifyGate};
use super::inflate::{Compression, TransportInflater};
use crate::cache::Cache;

const SEND_LIMIT: usize = 120;
const SEND_WINDOW: Duration = Duration::from_secs(60);
/// Sends kept back from user commands so heartbeats never trip the gateway limit.
const SEND_RESERVED: usize = 4;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
/// Client close code used when the session must stay resumable. 1000 and 1001 end it.
const RESUMABLE_CLOSE: u16 = 4000;
/// A resume Discord refuses costs one of the day's 1000 session starts, and running out resets
/// the token, so a late ACK on a briefly lossy network gets one more interval.
const MAX_MISSED_ACKS: u32 = 2;
const BACKOFF_BASE: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(60);
/// How long a connection must stay up after READY or RESUMED before it resets the backoff.
const STABLE_CONNECTION: Duration = Duration::from_secs(30);
/// Wait after the identify coordinator itself failed, as opposed to refusing.
const GATE_RETRY: Duration = Duration::from_secs(5);
/// The shared counter can be raised by hand (or by another process learning Discord's real
/// count), so a refused shard asks again instead of sleeping until the daily reset.
const REFUSED_RETRY: Duration = Duration::from_secs(60);
/// User commands kept while the shard is disconnected or rate limited.
const MAX_QUEUED: usize = 1024;

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Everything needed to resume a shard's session, possibly from another process.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SessionState {
    pub shard_id: u32,
    pub shard_count: u32,
    pub session_id: String,
    pub resume_url: String,
    pub sequence: u64,
}

#[derive(Clone)]
pub struct ShardConfig {
    pub token: Arc<str>,
    pub intents: u64,
    pub shard_id: u32,
    pub shard_count: u32,
    pub gateway_url: Arc<str>,
    pub large_threshold: u8,
    /// Raw JSON for the identify `presence` field.
    pub presence: Option<Arc<str>>,
    pub compression: Compression,
    pub max_message_size: usize,
}

impl std::fmt::Debug for ShardConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardConfig")
            .field("shard", &[self.shard_id, self.shard_count])
            .field("intents", &self.intents)
            .field("gateway_url", &self.gateway_url)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ShardStatus {
    Idle = 0,
    WaitingToIdentify = 1,
    Connecting = 2,
    Identifying = 3,
    Resuming = 4,
    Ready = 5,
    Resumed = 6,
    Reconnecting = 7,
    Frozen = 8,
    Stopped = 9,
    Fatal = 10,
    /// Refused by the daily session-start limit; it asks again every minute.
    IdentifyRefused = 11,
}

impl ShardStatus {
    #[must_use]
    pub fn from_u8(status: u8) -> Self {
        match status {
            1 => Self::WaitingToIdentify,
            2 => Self::Connecting,
            3 => Self::Identifying,
            4 => Self::Resuming,
            5 => Self::Ready,
            6 => Self::Resumed,
            7 => Self::Reconnecting,
            8 => Self::Frozen,
            9 => Self::Stopped,
            10 => Self::Fatal,
            11 => Self::IdentifyRefused,
            _ => Self::Idle,
        }
    }

    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::WaitingToIdentify => "waiting_to_identify",
            Self::Connecting => "connecting",
            Self::Identifying => "identifying",
            Self::Resuming => "resuming",
            Self::Ready => "ready",
            Self::Resumed => "resumed",
            Self::Reconnecting => "reconnecting",
            Self::Frozen => "frozen",
            Self::Stopped => "stopped",
            Self::Fatal => "fatal",
            Self::IdentifyRefused => "identify_refused",
        }
    }
}

#[derive(Debug)]
pub enum ShardEvent {
    Dispatch { shard_id: u32, name: Box<str>, seq: u64, data: Box<RawValue> },
    Status { shard_id: u32, status: ShardStatus, detail: Option<String> },
}

#[derive(Debug)]
pub enum ShardCommand {
    Send(String),
    /// Stop without ending the session and reply with the state another process can resume.
    Freeze(oneshot::Sender<Option<SessionState>>),
    /// Close with 1000, ending the session.
    Shutdown(oneshot::Sender<()>),
}

#[derive(Debug)]
pub struct ShardInfo {
    status: AtomicU8,
    latency_ms: AtomicU64,
    pub(crate) session: Mutex<Option<SessionState>>,
}

impl Default for ShardInfo {
    fn default() -> Self {
        Self { status: AtomicU8::new(0), latency_ms: AtomicU64::new(u64::MAX), session: Mutex::new(None) }
    }
}

impl ShardInfo {
    #[must_use]
    pub fn status(&self) -> ShardStatus {
        ShardStatus::from_u8(self.status.load(Ordering::Relaxed))
    }

    #[must_use]
    pub fn latency(&self) -> Option<Duration> {
        match self.latency_ms.load(Ordering::Relaxed) {
            u64::MAX => None,
            latency_ms => Some(Duration::from_millis(latency_ms)),
        }
    }

    #[must_use]
    pub fn session(&self) -> Option<SessionState> {
        self.session.lock().clone()
    }
}

pub struct ShardContext {
    pub events: mpsc::Sender<ShardEvent>,
    pub commands: mpsc::UnboundedReceiver<ShardCommand>,
    pub cache: Option<Arc<Cache>>,
    pub filter: Arc<EventFilter>,
    pub counts: Arc<EventCounts>,
    pub info: Arc<ShardInfo>,
    pub gate: Arc<dyn IdentifyGate>,
}

impl std::fmt::Debug for ShardContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardContext").finish_non_exhaustive()
    }
}

impl ShardContext {
    fn status(&self, shard_id: u32, status: ShardStatus, detail: Option<String>) {
        self.info.status.store(status as u8, Ordering::Relaxed);

        let event = ShardEvent::Status { shard_id, status, detail };
        if let Err(mpsc::error::TrySendError::Full(event)) = self.events.try_send(event) {
            let events = self.events.clone();
            tokio::spawn(async move {
                let _ = events.send(event).await;
            });
        }
    }
}

#[derive(Debug)]
enum Exit {
    Reconnect {
        resume: bool,
        delay: Duration,
    },
    /// The identify gate refused after the connection opened.
    Refused(GateError),
    Fatal(String),
    Frozen(oneshot::Sender<Option<SessionState>>),
    Shutdown(Option<oneshot::Sender<()>>),
}

impl Exit {
    fn resume_now() -> Self {
        Self::Reconnect { resume: true, delay: Duration::ZERO }
    }

    fn reidentify_now() -> Self {
        Self::Reconnect { resume: false, delay: Duration::ZERO }
    }
}

/// Delay before reconnecting after `failures` unhealthy connections in a row. The first is
/// immediate, as Discord asks after opcode 7 or a dropped connection. Later ones are jittered so
/// shards that lost the gateway together do not come back together.
fn backoff(failures: u32) -> Duration {
    if failures <= 1 {
        return Duration::ZERO;
    }

    let cap = BACKOFF_BASE.saturating_mul(1 << (failures - 1).min(16)).min(BACKOFF_MAX);
    cap / 2 + (cap / 2).mul_f64(rand::random::<f64>())
}

/// Queues a user command for the current or next connection.
fn enqueue(queue: &mut VecDeque<String>, payload: String, shard: u32) {
    if payload.len() > 4096 {
        tracing::error!(
            shard,
            len = payload.len(),
            "gateway payload over 4096 bytes dropped; sending it would close the connection"
        );
        return;
    }

    // A shard refused identifies for hours would otherwise grow this without bound.
    if queue.len() >= MAX_QUEUED {
        tracing::warn!(shard, "gateway command queue full; dropping command");
        return;
    }

    queue.push_back(payload);
}

/// Runs `future` while still answering commands, so freeze and shutdown never wait out a
/// backoff, an identify refusal or a stalled handshake.
async fn or_command<F: Future>(
    future: F,
    context: &mut ShardContext,
    queue: &mut VecDeque<String>,
    shard_id: u32,
) -> Result<F::Output, Exit> {
    tokio::pin!(future);

    loop {
        tokio::select! {
            output = &mut future => return Ok(output),
            command = context.commands.recv() => match command {
                Some(ShardCommand::Send(payload)) => enqueue(queue, payload, shard_id),
                Some(ShardCommand::Freeze(reply)) => return Err(Exit::Frozen(reply)),
                Some(ShardCommand::Shutdown(reply)) => return Err(Exit::Shutdown(Some(reply))),
                None => return Err(Exit::Shutdown(None)),
            },
        }
    }
}

pub async fn run(config: ShardConfig, mut session: Option<SessionState>, mut context: ShardContext) {
    let shard_id = config.shard_id;
    let mut failures: u32 = 0;
    // Outlives each connection so commands queued during a reconnect are sent on the next one.
    let mut queue: VecDeque<String> = VecDeque::new();

    let terminal = loop {
        let (exit, established_at) = Box::pin(connect(&config, &mut session, &mut context, &mut queue)).await;

        // A connection that reaches READY and drops at once is as unhealthy as one that never
        // connects; counting it as success would let a flapping gateway spin the shard.
        if established_at.is_some_and(|at| at.elapsed() >= STABLE_CONNECTION) {
            failures = 0;
        }

        let wait = match exit {
            Exit::Reconnect { resume, delay } => {
                if !resume {
                    session = None;
                }
                failures = failures.saturating_add(1);
                context.status(shard_id, ShardStatus::Reconnecting, None);
                delay + backoff(failures)
            }
            Exit::Refused(error) => {
                tracing::error!(shard = shard_id, error = %error, "identify refused");
                let (status, wait) = match &error {
                    GateError::DailyLimit { reset_in, .. } => {
                        (ShardStatus::IdentifyRefused, (*reset_in).min(REFUSED_RETRY))
                    }
                    GateError::Backend(_) => (ShardStatus::WaitingToIdentify, GATE_RETRY),
                };
                context.status(shard_id, status, Some(error.to_string()));
                wait
            }
            terminal => break terminal,
        };

        if let Err(exit) = or_command(sleep(wait), &mut context, &mut queue, shard_id).await {
            break exit;
        }
    };

    match terminal {
        Exit::Fatal(reason) => {
            tracing::error!(shard = shard_id, %reason, "shard stopped permanently");
            context.status(shard_id, ShardStatus::Fatal, Some(reason));
        }
        Exit::Frozen(reply) => {
            context.info.session.lock().clone_from(&session);
            let _ = reply.send(session.take());
            context.status(shard_id, ShardStatus::Frozen, None);
        }
        Exit::Shutdown(reply) => {
            if let Some(reply) = reply {
                let _ = reply.send(());
            }
            context.status(shard_id, ShardStatus::Stopped, None);
        }
        Exit::Reconnect { .. } | Exit::Refused(_) => unreachable!("handled by the reconnect loop"),
    }
}

#[derive(Deserialize)]
struct Frame<'a> {
    op: u8,
    #[serde(borrow, default)]
    d: Option<&'a RawValue>,
    #[serde(default)]
    s: Option<u64>,
    #[serde(borrow, default)]
    t: Option<Cow<'a, str>>,
}

#[derive(Deserialize)]
struct Hello {
    heartbeat_interval: u64,
}

#[derive(Deserialize)]
struct Ready {
    session_id: String,
    resume_gateway_url: String,
    #[serde(default)]
    user: Option<ReadyUser>,
}

#[derive(Deserialize)]
struct ReadyUser {
    id: String,
}

#[derive(Debug, Default)]
struct SendLimiter {
    sent_at: VecDeque<Instant>,
}

impl SendLimiter {
    fn prune(&mut self, now: Instant) {
        while self.sent_at.front().is_some_and(|sent_at| now.duration_since(*sent_at) >= SEND_WINDOW) {
            self.sent_at.pop_front();
        }
    }

    fn try_take(&mut self, now: Instant) -> bool {
        self.prune(now);
        if self.sent_at.len() >= SEND_LIMIT - SEND_RESERVED {
            return false;
        }

        self.sent_at.push_back(now);
        true
    }

    fn force(&mut self, now: Instant) {
        self.prune(now);
        self.sent_at.push_back(now);
    }

    fn next_free(&self) -> Option<Instant> {
        self.sent_at.front().map(|sent_at| *sent_at + SEND_WINDOW)
    }
}

fn gateway_url(base: &str, compression: Compression) -> Result<String, String> {
    let parsed = url::Url::parse(base).map_err(|error| format!("invalid gateway url: {error}"))?;
    let is_loopback = matches!(parsed.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
    if !(parsed.scheme() == "wss" || (parsed.scheme() == "ws" && is_loopback)) {
        return Err("gateway url must use wss".into());
    }

    let compress = compression.query();
    Ok(format!("{}/?v=10&encoding=json{compress}", base.trim_end_matches('/')))
}

fn lowercase_host(url: &url::Url) -> Option<String> {
    url.host_str().map(str::to_ascii_lowercase)
}

/// Whether a stored session may be resumed at `resume`. RESUME carries the bot token, and the
/// session may come from Redis or a snapshot that other processes can write, so the address must
/// be Discord's over TLS or the very host this shard uses as its gateway. A local address is not
/// accepted on its own: that is where another process would listen for the token.
fn resume_host_allowed(resume: &str, gateway: &str) -> bool {
    let Ok(resume) = url::Url::parse(resume) else { return false };
    let Some(resume_host) = lowercase_host(&resume) else { return false };
    if resume_host == "discord.gg" || resume_host.ends_with(".discord.gg") {
        return resume.scheme() == "wss";
    }

    let Ok(gateway) = url::Url::parse(gateway) else { return false };
    gateway.scheme() == resume.scheme() && lowercase_host(&gateway) == Some(resume_host)
}

/// The address to dial, or a fresh start when the session's own address cannot be used.
fn dial_url(config: &ShardConfig, session: Option<&SessionState>) -> Result<String, Exit> {
    let Some(session) = session else {
        return gateway_url(&config.gateway_url, config.compression).map_err(Exit::Fatal);
    };

    let url = gateway_url(&session.resume_url, config.compression).map_err(|error| {
        tracing::warn!(shard = config.shard_id, error = %error, "discarding session with unusable resume url");
        Exit::reidentify_now()
    })?;
    if !resume_host_allowed(&session.resume_url, &config.gateway_url) {
        tracing::warn!(shard = config.shard_id, "discarding session whose resume url is not a Discord gateway host");
        return Err(Exit::reidentify_now());
    }

    Ok(url)
}

/// A dispatch waiting for room in the event channel.
struct PendingEvent {
    event: ShardEvent,
    sequence: u64,
    since: Instant,
}

struct Connection<'a> {
    config: &'a ShardConfig,
    socket: Socket,
    limiter: SendLimiter,
    received_seq: Option<u64>,
    handled_seq: Option<u64>,
    acked: bool,
    missed_acks: u32,
    heartbeat_sent: Option<Instant>,
    last_frame_at: Instant,
    established_at: Option<Instant>,
}

impl Connection<'_> {
    async fn send_raw(&mut self, payload: String) -> Result<(), Exit> {
        self.socket.send(Message::Text(payload.into())).await.map_err(|error| {
            tracing::debug!(shard = self.config.shard_id, error = %error, "send failed");
            Exit::resume_now()
        })
    }

    async fn heartbeat(&mut self) -> Result<(), Exit> {
        let now = Instant::now();
        self.limiter.force(now);
        self.heartbeat_sent = Some(now);

        let sequence = self.received_seq.map_or_else(|| "null".to_owned(), |sequence| sequence.to_string());
        self.send_raw(format!(r#"{{"op":1,"d":{sequence}}}"#)).await
    }

    /// Sends the heartbeat that is due, unless too many before it went unacknowledged.
    ///
    /// The socket, ACKs included, is not read while an event is pending, so the warning carries
    /// both times to tell Discord going quiet from the bot falling behind.
    async fn scheduled_heartbeat(&mut self, pending: Option<&PendingEvent>) -> Result<(), Exit> {
        let shard_id = self.config.shard_id;

        if !self.acked {
            self.missed_acks += 1;
            if self.missed_acks >= MAX_MISSED_ACKS {
                let silent_s = self.last_frame_at.elapsed().as_secs();
                let backed_up_s = pending.map_or(0, |pending| pending.since.elapsed().as_secs());
                tracing::warn!(
                    shard = shard_id,
                    missed = self.missed_acks,
                    silent_s,
                    backed_up_s,
                    "heartbeat not acknowledged; reconnecting"
                );
                self.close(RESUMABLE_CLOSE).await;
                return Err(Exit::resume_now());
            }
            tracing::info!(shard = shard_id, "heartbeat not acknowledged yet; beating again before reconnecting");
        }

        self.acked = false;
        self.heartbeat().await
    }

    /// Sends queued user commands for as long as the limiter allows.
    async fn flush(&mut self, queue: &mut VecDeque<String>) -> Result<(), Exit> {
        while let Some(payload) = queue.front()
            && self.limiter.try_take(Instant::now())
        {
            // Popped only once sent, so a command that hit a dead socket goes out on the next one.
            self.send_raw(payload.clone()).await?;
            queue.pop_front();
        }

        Ok(())
    }

    async fn close(&mut self, code: u16) {
        let frame = CloseFrame { code: CloseCode::from(code), reason: "".into() };
        let _ = timeout(Duration::from_secs(2), self.socket.close(Some(frame))).await;
    }
}

fn identify_payload(config: &ShardConfig) -> String {
    let presence =
        config.presence.as_deref().and_then(|presence| serde_json::from_str::<serde_json::Value>(presence).ok());
    let mut identify = serde_json::json!({
        "token": &*config.token,
        "intents": config.intents,
        "properties": { "os": std::env::consts::OS, "browser": "luna", "device": "luna" },
        "shard": [config.shard_id, config.shard_count],
        "large_threshold": config.large_threshold,
        "compress": false,
    });
    if let (Some(presence), Some(fields)) = (presence, identify.as_object_mut()) {
        fields.insert("presence".into(), presence);
    }

    serde_json::json!({ "op": 2, "d": identify }).to_string()
}

fn resume_payload(config: &ShardConfig, session: &SessionState) -> String {
    serde_json::json!({
        "op": 6,
        "d": { "token": &*config.token, "session_id": session.session_id, "seq": session.sequence },
    })
    .to_string()
}

async fn read_hello(socket: &mut Socket, inflater: &mut Option<TransportInflater>) -> Result<Duration, String> {
    loop {
        let message = socket.next().await.ok_or("closed before hello")?.map_err(|error| error.to_string())?;
        let bytes: Vec<u8> = match (&message, inflater.as_mut()) {
            (Message::Text(text), _) => text.as_bytes().to_vec(),
            (Message::Binary(compressed), Some(inflater)) => {
                match inflater.push(compressed).map_err(|error| error.to_string())? {
                    Some(payload) => payload.to_vec(),
                    None => continue,
                }
            }
            (Message::Close(frame), _) => return Err(format!("closed before hello: {frame:?}")),
            _ => continue,
        };

        let frame: Frame<'_> = serde_json::from_slice(&bytes).map_err(|error| error.to_string())?;
        if frame.op != 10 {
            continue;
        }

        let hello: Hello =
            serde_json::from_str(frame.d.ok_or("hello without data")?.get()).map_err(|error| error.to_string())?;
        return Ok(Duration::from_millis(hello.heartbeat_interval.max(1000)));
    }
}

/// Opens the websocket and waits for HELLO. `None` means the attempt failed and was logged.
async fn handshake(
    config: &ShardConfig,
    url: String,
    inflater: &mut Option<TransportInflater>,
) -> Option<(Socket, Duration)> {
    let shard_id = config.shard_id;
    let socket_config = WebSocketConfig::default()
        .max_message_size(Some(config.max_message_size))
        .max_frame_size(Some(config.max_message_size));

    // Nagle is off: a heartbeat or command written just after another frame would otherwise wait
    // for the gateway's delayed acknowledgement of the first.
    let dial = tokio_tungstenite::connect_async_with_config(url, Some(socket_config), true);
    let mut socket = match timeout(CONNECT_TIMEOUT, dial).await {
        Ok(Ok((socket, _))) => socket,
        Ok(Err(error)) => {
            tracing::warn!(shard = shard_id, error = %error, "gateway connect failed");
            return None;
        }
        Err(_) => {
            tracing::warn!(shard = shard_id, "gateway connect timed out");
            return None;
        }
    };

    match timeout(CONNECT_TIMEOUT, read_hello(&mut socket, inflater)).await {
        Ok(Ok(interval)) => Some((socket, interval)),
        Ok(Err(error)) => {
            tracing::warn!(shard = shard_id, error = %error, "no hello from gateway");
            None
        }
        Err(_) => {
            tracing::warn!(shard = shard_id, "timed out waiting for hello");
            None
        }
    }
}

/// The JSON a websocket message carries, or `None` when there is nothing to handle yet.
fn message_payload<'a>(
    shard_id: u32,
    message: &'a Message,
    inflater: Option<&'a mut TransportInflater>,
) -> Result<Option<&'a [u8]>, Exit> {
    match message {
        Message::Text(text) => Ok(Some(text.as_bytes())),
        Message::Binary(bytes) => {
            let Some(inflater) = inflater else { return Ok(Some(bytes)) };
            inflater.push(bytes).map_err(|error| {
                tracing::error!(shard = shard_id, error = %error, "decompression failed");
                Exit::resume_now()
            })
        }
        Message::Close(frame) => Err(closed_by_gateway(shard_id, frame.as_ref())),
        _ => Ok(None),
    }
}

fn closed_by_gateway(shard_id: u32, frame: Option<&CloseFrame>) -> Exit {
    let code = frame.map_or(1006, |frame| u16::from(frame.code));
    tracing::warn!(shard = shard_id, code, reason = describe(code), "gateway closed the connection");

    match action_for(code) {
        CloseAction::Resume => Exit::resume_now(),
        CloseAction::Reidentify => Exit::reidentify_now(),
        CloseAction::Fatal => Exit::Fatal(format!("{code}: {}", describe(code))),
    }
}

/// One connection, from dialing to the exit that ends it. Also returns when the connection
/// reached READY or RESUMED, if it did.
#[expect(clippy::too_many_lines, reason = "one select loop over state its branches share")]
async fn connect(
    config: &ShardConfig,
    session: &mut Option<SessionState>,
    context: &mut ShardContext,
    queue: &mut VecDeque<String>,
) -> (Exit, Option<Instant>) {
    let shard_id = config.shard_id;
    let url = match dial_url(config, session.as_ref()) {
        Ok(url) => url,
        Err(exit) => return (exit, None),
    };
    context.status(shard_id, ShardStatus::Connecting, None);

    let mut inflater = match TransportInflater::new(config.compression, config.max_message_size) {
        Ok(inflater) => inflater,
        Err(error) => return (Exit::Fatal(error.to_string()), None),
    };

    // Dropping a half-open socket sends no close frame, which leaves the session resumable.
    let opening = Box::pin(handshake(config, url, &mut inflater));
    let (socket, interval) = match or_command(opening, context, queue, shard_id).await {
        Ok(Some(opened)) => opened,
        Ok(None) => {
            return (Exit::Reconnect { resume: session.is_some(), delay: Duration::from_secs(1) }, None);
        }
        Err(exit) => return (exit, None),
    };

    let mut connection = Connection {
        config,
        socket,
        limiter: SendLimiter::default(),
        received_seq: session.as_ref().map(|session| session.sequence),
        handled_seq: session.as_ref().map(|session| session.sequence),
        acked: true,
        missed_acks: 0,
        heartbeat_sent: None,
        last_frame_at: Instant::now(),
        established_at: None,
    };
    let mut next_beat = Instant::now() + interval.mul_f64(rand::random::<f64>());

    // The identify slot is taken only now, right before Identify is sent, because the 5 second
    // buckets limit identifies as Discord receives them. A slot taken before dialing would be
    // stale by the time a slow handshake finished. Heartbeats keep the socket alive meanwhile.
    let gate = Arc::clone(&context.gate);
    let mut identify_slot = None;
    if let Some(session) = session.as_ref() {
        context.status(shard_id, ShardStatus::Resuming, None);
        connection.limiter.force(Instant::now());
        if let Err(exit) = connection.send_raw(resume_payload(config, session)).await {
            return (exit, None);
        }
    } else {
        context.status(shard_id, ShardStatus::WaitingToIdentify, None);
        identify_slot = Some(gate.acquire(shard_id));
    }

    // The socket is not read while this is set, so a slow consumer slows the shard down.
    let mut pending: Option<PendingEvent> = None;

    let exit = loop {
        // User commands wait until Identify or Resume is out; anything earlier closes with 4003.
        let queue_wake =
            if queue.is_empty() || identify_slot.is_some() { None } else { connection.limiter.next_free() };

        tokio::select! {
            biased;
            () = sleep_until(next_beat) => {
                next_beat += interval;
                if let Err(exit) = connection.scheduled_heartbeat(pending.as_ref()).await {
                    break exit;
                }
            }
            command = context.commands.recv() => match command {
                Some(ShardCommand::Send(payload)) => enqueue(queue, payload, shard_id),
                Some(ShardCommand::Freeze(reply)) => {
                    if let Some(session) = session.as_mut() {
                        session.sequence = connection.handled_seq.unwrap_or(session.sequence);
                    }
                    connection.close(RESUMABLE_CLOSE).await;
                    context.info.session.lock().clone_from(session);
                    return (Exit::Frozen(reply), connection.established_at);
                }
                Some(ShardCommand::Shutdown(reply)) => {
                    connection.close(1000).await;
                    return (Exit::Shutdown(Some(reply)), connection.established_at);
                }
                None => {
                    connection.close(1000).await;
                    return (Exit::Shutdown(None), connection.established_at);
                }
            },
            acquired = async { if let Some(slot) = identify_slot.as_mut() { slot.await } else { Ok(()) } }, if identify_slot.is_some() => {
                identify_slot = None;
                if let Err(error) = acquired {
                    connection.close(1000).await;
                    break Exit::Refused(error);
                }

                context.status(shard_id, ShardStatus::Identifying, None);
                connection.limiter.force(Instant::now());
                if let Err(exit) = connection.send_raw(identify_payload(config)).await {
                    break exit;
                }
            }
            permit = context.events.reserve(), if pending.is_some() => {
                let Ok(permit) = permit else { break Exit::Shutdown(None) };
                if let Some(delivered) = pending.take() {
                    permit.send(delivered.event);
                    connection.handled_seq = Some(delivered.sequence);

                    let waited = delivered.since.elapsed();
                    if waited >= Duration::from_secs(2) {
                        tracing::warn!(
                            shard = shard_id,
                            waited_ms = u64::try_from(waited.as_millis()).unwrap_or(u64::MAX),
                            "events backed up; the gateway was not read meanwhile"
                        );
                    }
                }
            }
            () = async { if let Some(wake_at) = queue_wake { sleep_until(wake_at).await } }, if queue_wake.is_some() => {}
            message = connection.socket.next(), if pending.is_none() => {
                let message = match message {
                    Some(Ok(message)) => message,
                    Some(Err(error)) => {
                        tracing::warn!(shard = shard_id, error = %error, "gateway read failed");
                        break Exit::resume_now();
                    }
                    None => break Exit::resume_now(),
                };
                connection.last_frame_at = Instant::now();

                let payload = match message_payload(shard_id, &message, inflater.as_mut()) {
                    Ok(Some(payload)) => payload,
                    Ok(None) => continue,
                    Err(exit) => break exit,
                };
                match handle(&mut connection, session, context, payload).await {
                    Ok(event) => pending = event,
                    Err(exit) => break exit,
                }
            }
        }

        if identify_slot.is_some() {
            continue;
        }
        // Breaking rather than returning still delivers `pending` and records its sequence.
        if let Err(exit) = connection.flush(queue).await {
            break exit;
        }
    };

    // The connection is gone but the event was already read: deliver it so that resuming from
    // `handled_seq` does not skip it.
    if let Some(unsent) = pending.take()
        && context.events.send(unsent.event).await.is_ok()
    {
        connection.handled_seq = Some(unsent.sequence);
    }
    if let (Some(session), Some(sequence)) = (session.as_mut(), connection.handled_seq) {
        session.sequence = sequence;
    }
    context.info.session.lock().clone_from(session);

    (exit, connection.established_at)
}

async fn handle(
    connection: &mut Connection<'_>,
    session: &mut Option<SessionState>,
    context: &ShardContext,
    payload: &[u8],
) -> Result<Option<PendingEvent>, Exit> {
    let shard_id = connection.config.shard_id;
    let frame: Frame<'_> = serde_json::from_slice(payload).map_err(|error| {
        tracing::error!(shard = shard_id, error = %error, "undecodable gateway payload");
        Exit::resume_now()
    })?;

    match frame.op {
        0 => {
            let (Some(sequence), Some(name), Some(data)) = (frame.s, frame.t, frame.d) else { return Ok(None) };
            return Ok(dispatch(connection, session, context, sequence, &name, data));
        }
        1 => connection.heartbeat().await?,
        7 => {
            tracing::info!(shard = shard_id, "gateway requested reconnect");
            connection.close(RESUMABLE_CLOSE).await;
            return Err(Exit::resume_now());
        }
        9 => {
            let resumable = frame.d.is_some_and(|resumable| resumable.get() == "true");
            tracing::warn!(shard = shard_id, resumable, "invalid session");
            connection.close(RESUMABLE_CLOSE).await;
            if !resumable {
                *session = None;
            }

            let delay = Duration::from_millis(rand::random_range(1000..5000));
            return Err(Exit::Reconnect { resume: resumable, delay });
        }
        11 => {
            connection.acked = true;
            connection.missed_acks = 0;
            if let Some(sent_at) = connection.heartbeat_sent {
                // `u64::MAX` stands for no latency measured yet.
                let latency_ms = u64::try_from(sent_at.elapsed().as_millis()).unwrap_or(u64::MAX - 1);
                context.info.latency_ms.store(latency_ms, Ordering::Relaxed);
            }
        }
        _ => {}
    }

    Ok(None)
}

/// Applies a dispatch to the session and cache, and returns it when the consumer wants it.
fn dispatch(
    connection: &mut Connection<'_>,
    session: &mut Option<SessionState>,
    context: &ShardContext,
    sequence: u64,
    name: &str,
    data: &RawValue,
) -> Option<PendingEvent> {
    let shard_id = connection.config.shard_id;
    connection.received_seq = Some(sequence);

    match name {
        "READY" => {
            if let Ok(ready) = serde_json::from_str::<Ready>(data.get()) {
                store_session(connection.config, session, context, ready, sequence);
            }
            connection.established_at.get_or_insert_with(Instant::now);
            context.status(shard_id, ShardStatus::Ready, None);
        }
        "RESUMED" => {
            connection.established_at.get_or_insert_with(Instant::now);
            context.status(shard_id, ShardStatus::Resumed, None);
        }
        _ => {}
    }
    if let Some(session) = session.as_mut() {
        session.sequence = sequence;
    }
    if let Some(cache) = &context.cache {
        cache.apply(name, data);
    }

    let is_forwarded = context.filter.forwards(name, data);
    context.counts.record(name, is_forwarded);
    if !is_forwarded {
        connection.handled_seq = Some(sequence);
        return None;
    }

    let event = ShardEvent::Dispatch { shard_id, name: name.into(), seq: sequence, data: data.to_owned() };
    Some(PendingEvent { event, sequence, since: Instant::now() })
}

fn store_session(
    config: &ShardConfig,
    session: &mut Option<SessionState>,
    context: &ShardContext,
    ready: Ready,
    sequence: u64,
) {
    if let Some(user_id) = ready.user.and_then(|user| user.id.parse().ok()) {
        context.filter.set_self_id(user_id);
    }

    *session = Some(SessionState {
        shard_id: config.shard_id,
        shard_count: config.shard_count,
        session_id: ready.session_id,
        resume_url: ready.resume_gateway_url,
        sequence,
    });
    context.info.session.lock().clone_from(session);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_gateway_url() {
        assert_eq!(
            gateway_url("wss://gateway.discord.gg", Compression::Zlib).unwrap(),
            "wss://gateway.discord.gg/?v=10&encoding=json&compress=zlib-stream"
        );
        assert_eq!(
            gateway_url("wss://x.discord.gg/", Compression::None).unwrap(),
            "wss://x.discord.gg/?v=10&encoding=json"
        );
        assert!(gateway_url("ws://gateway.discord.gg", Compression::None).is_err());
        assert!(gateway_url("ws://127.0.0.1:9000", Compression::None).is_ok());
    }

    #[test]
    fn resume_urls_must_point_at_discord() {
        let gateway = "wss://gateway.discord.gg";
        assert!(resume_host_allowed("wss://gateway-us-east1-b.discord.gg", gateway));
        assert!(resume_host_allowed("wss://proxy.internal", "wss://proxy.internal"));
        assert!(resume_host_allowed("ws://127.0.0.1:9000", "ws://127.0.0.1:9000"));
        // A local listener is where another process on the machine would wait for the token.
        assert!(!resume_host_allowed("ws://127.0.0.1:9000", gateway));
        assert!(!resume_host_allowed("ws://localhost:9000", gateway));
        assert!(resume_host_allowed("ws://127.0.0.1:9001", "ws://127.0.0.1:9000"));
        assert!(!resume_host_allowed("ws://proxy.internal", "wss://proxy.internal"));
        assert!(!resume_host_allowed("ws://gateway.discord.gg", gateway));
        assert!(!resume_host_allowed("wss://evil.example", gateway));
        assert!(!resume_host_allowed("wss://discord.gg.evil.example", gateway));
        assert!(!resume_host_allowed("wss://evildiscord.gg", gateway));
        assert!(!resume_host_allowed("not a url", gateway));
    }

    #[test]
    fn send_limiter_reserves_heartbeats() {
        let mut limiter = SendLimiter::default();
        let now = Instant::now();
        for _ in 0..SEND_LIMIT - SEND_RESERVED {
            assert!(limiter.try_take(now));
        }
        assert!(!limiter.try_take(now));
        limiter.force(now);
        assert_eq!(limiter.next_free(), Some(now + SEND_WINDOW));
        assert!(limiter.try_take(now + SEND_WINDOW));
    }

    #[test]
    fn backoff_is_bounded_and_jittered() {
        assert_eq!(backoff(0), Duration::ZERO);
        assert_eq!(backoff(1), Duration::ZERO);
        for failures in 2..100 {
            let cap = BACKOFF_BASE.saturating_mul(1 << (failures - 1).min(16)).min(BACKOFF_MAX);
            let samples: Vec<Duration> = (0..50).map(|_| backoff(failures)).collect();
            assert!(samples.iter().all(|delay| *delay >= cap / 2 && *delay <= cap), "{failures}: {samples:?}");
            assert!(samples.windows(2).any(|pair| pair[0] != pair[1]), "{failures}: no jitter");
        }
        assert!(backoff(u32::MAX) <= BACKOFF_MAX);
    }

    #[test]
    fn identify_contains_shard_and_presence() {
        let config = ShardConfig {
            token: "t".into(),
            intents: 513,
            shard_id: 3,
            shard_count: 8,
            gateway_url: "wss://gateway.discord.gg".into(),
            large_threshold: 250,
            presence: Some(r#"{"status":"idle","activities":[],"afk":false,"since":null}"#.into()),
            compression: Compression::Zlib,
            max_message_size: 1 << 20,
        };
        let payload: serde_json::Value = serde_json::from_str(&identify_payload(&config)).unwrap();
        assert_eq!(payload["op"], 2);
        assert_eq!(payload["d"]["shard"], serde_json::json!([3, 8]));
        assert_eq!(payload["d"]["presence"]["status"], "idle");
        assert!(!format!("{config:?}").contains("token: \"t\""));
    }

    #[test]
    fn frame_parses_null_data() {
        let frame: Frame<'_> = serde_json::from_str(r#"{"op":11,"d":null,"s":null,"t":null}"#).unwrap();
        assert_eq!(frame.op, 11);
        assert!(frame.d.is_none());
    }
}
