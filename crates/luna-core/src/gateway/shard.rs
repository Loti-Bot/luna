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

const API_VERSION: u8 = 10;
const SEND_LIMIT: usize = 120;
const SEND_WINDOW: Duration = Duration::from_secs(60);
/// Sends kept back from user commands so heartbeats never trip the gateway limit.
const SEND_RESERVED: usize = 4;
const MAX_OUTGOING: usize = 4096;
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
const BACKLOG_WARN: Duration = Duration::from_secs(2);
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
    pub fn from_u8(v: u8) -> Self {
        match v {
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
            ms => Some(Duration::from_millis(ms)),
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
            let tx = self.events.clone();
            tokio::spawn(async move {
                let _ = tx.send(event).await;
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
    /// The identify gate refused after the connection opened; wait this long and try again.
    Refused(GateError),
    Fatal(String),
    Frozen(oneshot::Sender<Option<SessionState>>),
    Shutdown(Option<oneshot::Sender<()>>),
}

/// Delay before reconnecting after `failures` unhealthy connections in a row. The first is
/// immediate, as Discord asks after opcode 7 or a dropped connection; later ones grow
/// exponentially up to `BACKOFF_MAX` with equal jitter, so shards that lost the gateway
/// together do not come back together.
fn backoff(failures: u32) -> Duration {
    if failures <= 1 {
        return Duration::ZERO;
    }
    let cap = BACKOFF_BASE.saturating_mul(1 << (failures - 1).min(16)).min(BACKOFF_MAX);
    cap / 2 + (cap / 2).mul_f64(rand::random::<f64>())
}

/// Queues a user command for the current or next connection.
fn enqueue(queue: &mut VecDeque<String>, payload: String, shard: u32) {
    if payload.len() > MAX_OUTGOING {
        tracing::error!(
            shard,
            len = payload.len(),
            "gateway payload over 4096 bytes dropped; sending it would close the connection"
        );
    } else if queue.len() >= MAX_QUEUED {
        // A shard refused identifies for hours would otherwise grow this without bound.
        tracing::warn!(shard, "gateway command queue full; dropping command");
    } else {
        queue.push_back(payload);
    }
}

/// Runs `fut` while still answering commands, so freeze and shutdown never wait out a
/// backoff, an identify refusal or a stalled handshake.
async fn or_command<F: Future>(
    fut: F,
    ctx: &mut ShardContext,
    queue: &mut VecDeque<String>,
    shard: u32,
) -> Result<F::Output, Exit> {
    tokio::pin!(fut);
    loop {
        tokio::select! {
            out = &mut fut => return Ok(out),
            cmd = ctx.commands.recv() => match cmd {
                Some(ShardCommand::Send(payload)) => enqueue(queue, payload, shard),
                Some(ShardCommand::Freeze(reply)) => return Err(Exit::Frozen(reply)),
                Some(ShardCommand::Shutdown(reply)) => return Err(Exit::Shutdown(Some(reply))),
                None => return Err(Exit::Shutdown(None)),
            },
        }
    }
}

pub async fn run(cfg: ShardConfig, mut session: Option<SessionState>, mut ctx: ShardContext) {
    let id = cfg.shard_id;
    let mut failures: u32 = 0;
    // Outlives each connection so commands queued during a reconnect are sent on the next one.
    let mut queue: VecDeque<String> = VecDeque::new();
    let terminal = loop {
        let (exit, established_at) = Box::pin(connect(&cfg, &mut session, &mut ctx, &mut queue)).await;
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
                ctx.status(id, ShardStatus::Reconnecting, None);
                delay + backoff(failures)
            }
            Exit::Refused(e) => {
                tracing::error!(shard = id, error = %e, "identify refused");
                let status = match e {
                    GateError::DailyLimit { .. } => ShardStatus::IdentifyRefused,
                    GateError::Backend(_) => ShardStatus::WaitingToIdentify,
                };
                ctx.status(id, status, Some(e.to_string()));
                match e {
                    GateError::DailyLimit { reset_in, .. } => reset_in.min(REFUSED_RETRY),
                    GateError::Backend(_) => GATE_RETRY,
                }
            }
            terminal => break terminal,
        };
        if let Err(exit) = or_command(sleep(wait), &mut ctx, &mut queue, id).await {
            break exit;
        }
    };
    match terminal {
        Exit::Fatal(reason) => {
            tracing::error!(shard = id, %reason, "shard stopped permanently");
            ctx.status(id, ShardStatus::Fatal, Some(reason));
        }
        Exit::Frozen(reply) => {
            ctx.info.session.lock().clone_from(&session);
            let _ = reply.send(session.take());
            ctx.status(id, ShardStatus::Frozen, None);
        }
        Exit::Shutdown(reply) => {
            if let Some(reply) = reply {
                let _ = reply.send(());
            }
            ctx.status(id, ShardStatus::Stopped, None);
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
    stamps: VecDeque<Instant>,
}

impl SendLimiter {
    fn prune(&mut self, now: Instant) {
        while self.stamps.front().is_some_and(|t| now.duration_since(*t) >= SEND_WINDOW) {
            self.stamps.pop_front();
        }
    }

    fn try_take(&mut self, now: Instant) -> bool {
        self.prune(now);
        if self.stamps.len() < SEND_LIMIT - SEND_RESERVED {
            self.stamps.push_back(now);
            true
        } else {
            false
        }
    }

    fn force(&mut self, now: Instant) {
        self.prune(now);
        self.stamps.push_back(now);
    }

    fn next_free(&self) -> Option<Instant> {
        self.stamps.front().map(|t| *t + SEND_WINDOW)
    }
}

fn gateway_url(base: &str, compression: Compression) -> Result<String, String> {
    let parsed = url::Url::parse(base).map_err(|e| format!("invalid gateway url: {e}"))?;
    let loopback = matches!(parsed.host_str(), Some("localhost" | "127.0.0.1" | "[::1]"));
    if !(parsed.scheme() == "wss" || (parsed.scheme() == "ws" && loopback)) {
        return Err("gateway url must use wss".into());
    }
    let compress = compression.query();
    Ok(format!("{}/?v={API_VERSION}&encoding=json{compress}", base.trim_end_matches('/')))
}

/// Whether a stored session may be resumed at `resume`. RESUME carries the bot token, and the
/// stored session comes from Redis or a snapshot, which other processes on the machine may be
/// able to write. So the address has to be Discord's over TLS, or the very host this shard was
/// told to use as its gateway (a proxy, or a local test server). A local address is not accepted
/// on its own: that is exactly where another process would listen for the token.
fn resume_host_allowed(resume: &str, gateway: &str) -> bool {
    let parsed = |raw: &str| url::Url::parse(raw).ok();
    let host = |url: &url::Url| url.host_str().map(str::to_ascii_lowercase);
    let Some(resume) = parsed(resume) else { return false };
    let Some(resume_host) = host(&resume) else { return false };
    let discord = resume_host == "discord.gg" || resume_host.ends_with(".discord.gg");
    if discord {
        return resume.scheme() == "wss";
    }
    parsed(gateway)
        .is_some_and(|gateway| host(&gateway).is_some_and(|g| g == resume_host) && gateway.scheme() == resume.scheme())
}

struct Conn<'a> {
    cfg: &'a ShardConfig,
    ws: Socket,
    limiter: SendLimiter,
    received_seq: Option<u64>,
    handled_seq: Option<u64>,
    acked: bool,
    missed_acks: u32,
    heartbeat_sent: Option<Instant>,
    established_at: Option<Instant>,
}

impl Conn<'_> {
    async fn send_raw(&mut self, payload: String) -> Result<(), Exit> {
        self.ws.send(Message::Text(payload.into())).await.map_err(|e| {
            tracing::debug!(shard = self.cfg.shard_id, error = %e, "send failed");
            Exit::Reconnect { resume: true, delay: Duration::ZERO }
        })
    }

    async fn heartbeat(&mut self) -> Result<(), Exit> {
        let now = Instant::now();
        self.limiter.force(now);
        self.heartbeat_sent = Some(now);
        let d = self.received_seq.map_or_else(|| "null".to_owned(), |s| s.to_string());
        self.send_raw(format!(r#"{{"op":1,"d":{d}}}"#)).await
    }

    async fn close(&mut self, code: u16) {
        let frame = CloseFrame { code: CloseCode::from(code), reason: "".into() };
        let _ = timeout(Duration::from_secs(2), self.ws.close(Some(frame))).await;
    }
}

fn identify_payload(cfg: &ShardConfig) -> String {
    let presence = cfg.presence.as_deref().and_then(|p| serde_json::from_str::<serde_json::Value>(p).ok());
    let mut d = serde_json::json!({
        "token": &*cfg.token,
        "intents": cfg.intents,
        "properties": { "os": std::env::consts::OS, "browser": "luna", "device": "luna" },
        "shard": [cfg.shard_id, cfg.shard_count],
        "large_threshold": cfg.large_threshold,
        "compress": false,
    });
    if let (Some(p), Some(map)) = (presence, d.as_object_mut()) {
        map.insert("presence".into(), p);
    }
    serde_json::json!({ "op": 2, "d": d }).to_string()
}

fn resume_payload(cfg: &ShardConfig, s: &SessionState) -> String {
    serde_json::json!({ "op": 6, "d": { "token": &*cfg.token, "session_id": s.session_id, "seq": s.sequence } })
        .to_string()
}

async fn read_hello(ws: &mut Socket, inflater: &mut Option<TransportInflater>) -> Result<Duration, String> {
    loop {
        let msg = ws.next().await.ok_or("closed before hello")?.map_err(|e| e.to_string())?;
        let bytes: Vec<u8> = match (&msg, inflater.as_mut()) {
            (Message::Text(t), _) => t.as_bytes().to_vec(),
            (Message::Binary(b), Some(inf)) => match inf.push(b).map_err(|e| e.to_string())? {
                Some(out) => out.to_vec(),
                None => continue,
            },
            (Message::Close(frame), _) => return Err(format!("closed before hello: {frame:?}")),
            _ => continue,
        };
        let frame: Frame<'_> = serde_json::from_slice(&bytes).map_err(|e| e.to_string())?;
        if frame.op == 10 {
            let hello: Hello =
                serde_json::from_str(frame.d.ok_or("hello without data")?.get()).map_err(|e| e.to_string())?;
            return Ok(Duration::from_millis(hello.heartbeat_interval.max(1000)));
        }
    }
}

/// Opens the websocket and waits for HELLO. `None` means the attempt failed and was logged.
async fn handshake(
    cfg: &ShardConfig,
    url: String,
    inflater: &mut Option<TransportInflater>,
) -> Option<(Socket, Duration)> {
    let id = cfg.shard_id;
    let ws_config = WebSocketConfig::default()
        .max_message_size(Some(cfg.max_message_size))
        .max_frame_size(Some(cfg.max_message_size));
    // Nagle is off: a heartbeat or command written just after another frame would otherwise wait
    // for the gateway's delayed acknowledgement of the first.
    let mut ws = match timeout(
        CONNECT_TIMEOUT,
        tokio_tungstenite::connect_async_with_config(url, Some(ws_config), true),
    )
    .await
    {
        Ok(Ok((ws, _))) => ws,
        Ok(Err(e)) => {
            tracing::warn!(shard = id, error = %e, "gateway connect failed");
            return None;
        }
        Err(_) => {
            tracing::warn!(shard = id, "gateway connect timed out");
            return None;
        }
    };
    match timeout(CONNECT_TIMEOUT, read_hello(&mut ws, inflater)).await {
        Ok(Ok(interval)) => Some((ws, interval)),
        Ok(Err(e)) => {
            tracing::warn!(shard = id, error = %e, "no hello from gateway");
            None
        }
        Err(_) => {
            tracing::warn!(shard = id, "timed out waiting for hello");
            None
        }
    }
}

/// One connection, from dialing to the exit that ends it. Also returns when the connection
/// reached READY or RESUMED, if it did.
#[expect(clippy::too_many_lines)]
async fn connect(
    cfg: &ShardConfig,
    session: &mut Option<SessionState>,
    ctx: &mut ShardContext,
    queue: &mut VecDeque<String>,
) -> (Exit, Option<Instant>) {
    let id = cfg.shard_id;
    let retry = |s: &Option<SessionState>| Exit::Reconnect { resume: s.is_some(), delay: Duration::from_secs(1) };
    let base = session.as_ref().map_or(&*cfg.gateway_url, |s| s.resume_url.as_str());
    let url = match gateway_url(base, cfg.compression) {
        // Resuming sends the token, and sessions can come from snapshots, Redis or another
        // process, so a resume url must point at Discord (or wherever the gateway url does).
        Ok(_) if session.is_some() && !resume_host_allowed(base, &cfg.gateway_url) => {
            tracing::warn!(shard = id, "discarding session whose resume url is not a Discord gateway host");
            return (Exit::Reconnect { resume: false, delay: Duration::ZERO }, None);
        }
        Ok(u) => u,
        Err(e) if session.is_some() => {
            tracing::warn!(shard = id, error = %e, "discarding session with unusable resume url");
            return (Exit::Reconnect { resume: false, delay: Duration::ZERO }, None);
        }
        Err(e) => return (Exit::Fatal(e), None),
    };
    ctx.status(id, ShardStatus::Connecting, None);

    let mut inflater = match TransportInflater::new(cfg.compression, cfg.max_message_size) {
        Ok(inflater) => inflater,
        Err(error) => return (Exit::Fatal(error.to_string()), None),
    };
    // Dropping a half-open socket sends no close frame, which leaves the session resumable.
    let (ws, interval) = match or_command(Box::pin(handshake(cfg, url, &mut inflater)), ctx, queue, id).await {
        Ok(Some(opened)) => opened,
        Ok(None) => return (retry(session), None),
        Err(exit) => return (exit, None),
    };
    let mut conn = Conn {
        cfg,
        ws,
        limiter: SendLimiter::default(),
        received_seq: session.as_ref().map(|s| s.sequence),
        handled_seq: session.as_ref().map(|s| s.sequence),
        acked: true,
        missed_acks: 0,
        heartbeat_sent: None,
        established_at: None,
    };
    let mut next_beat = Instant::now() + interval.mul_f64(rand::random::<f64>());

    // The identify slot is taken only now, right before Identify is sent, because the 5 second
    // buckets limit identifies as Discord receives them. A slot taken before dialing would be
    // stale by the time a slow handshake finished. Heartbeats keep the socket alive meanwhile.
    let gate = Arc::clone(&ctx.gate);
    let mut identify_slot = None;
    if let Some(s) = session.as_ref() {
        ctx.status(id, ShardStatus::Resuming, None);
        conn.limiter.force(Instant::now());
        if let Err(exit) = conn.send_raw(resume_payload(cfg, s)).await {
            return (exit, None);
        }
    } else {
        ctx.status(id, ShardStatus::WaitingToIdentify, None);
        identify_slot = Some(gate.acquire(id));
    }

    let mut pending: Option<(ShardEvent, u64)> = None;
    // While an event waits for room in the channel the socket is not read, ACKs included, so a
    // missed heartbeat is either Discord going quiet or the bot falling behind: these tell which.
    let mut pending_at = Instant::now();
    let mut last_frame = Instant::now();

    let exit = loop {
        // User commands wait until Identify or Resume is out; anything earlier closes with 4003.
        let queue_wake = if queue.is_empty() || identify_slot.is_some() { None } else { conn.limiter.next_free() };
        tokio::select! {
            biased;
            () = sleep_until(next_beat) => {
                if !conn.acked {
                    conn.missed_acks += 1;
                    if conn.missed_acks >= MAX_MISSED_ACKS {
                        let silent_s = last_frame.elapsed().as_secs();
                        let backed_up_s = pending.as_ref().map_or(0, |_| pending_at.elapsed().as_secs());
                        tracing::warn!(shard = id, missed = conn.missed_acks, silent_s, backed_up_s, "heartbeat not acknowledged; reconnecting");
                        conn.close(RESUMABLE_CLOSE).await;
                        break Exit::Reconnect { resume: true, delay: Duration::ZERO };
                    }
                    tracing::info!(shard = id, "heartbeat not acknowledged yet; beating again before reconnecting");
                }
                conn.acked = false;
                next_beat += interval;
                if let Err(exit) = conn.heartbeat().await { break exit; }
            }
            cmd = ctx.commands.recv() => match cmd {
                Some(ShardCommand::Send(payload)) => enqueue(queue, payload, id),
                Some(ShardCommand::Freeze(reply)) => {
                    if let Some(s) = session.as_mut() {
                        s.sequence = conn.handled_seq.unwrap_or(s.sequence);
                    }
                    conn.close(RESUMABLE_CLOSE).await;
                    ctx.info.session.lock().clone_from(session);
                    return (Exit::Frozen(reply), conn.established_at);
                }
                Some(ShardCommand::Shutdown(reply)) => {
                    conn.close(1000).await;
                    return (Exit::Shutdown(Some(reply)), conn.established_at);
                }
                None => {
                    conn.close(1000).await;
                    return (Exit::Shutdown(None), conn.established_at);
                }
            },
            acquired = async { if let Some(slot) = identify_slot.as_mut() { slot.await } else { Ok(()) } }, if identify_slot.is_some() => {
                identify_slot = None;
                if let Err(e) = acquired {
                    conn.close(1000).await;
                    break Exit::Refused(e);
                }
                ctx.status(id, ShardStatus::Identifying, None);
                conn.limiter.force(Instant::now());
                if let Err(exit) = conn.send_raw(identify_payload(cfg)).await { break exit; }
            }
            permit = ctx.events.reserve(), if pending.is_some() => {
                let Ok(permit) = permit else { break Exit::Shutdown(None) };
                if let Some((event, seq)) = pending.take() {
                    permit.send(event);
                    conn.handled_seq = Some(seq);
                    let waited = pending_at.elapsed();
                    if waited >= BACKLOG_WARN {
                        tracing::warn!(shard = id, waited_ms = u64::try_from(waited.as_millis()).unwrap_or(u64::MAX), "events backed up; the gateway was not read meanwhile");
                    }
                }
            }
            () = async { if let Some(w) = queue_wake { sleep_until(w).await } }, if queue_wake.is_some() => {}
            msg = conn.ws.next(), if pending.is_none() => {
                let msg = match msg {
                    None => break Exit::Reconnect { resume: true, delay: Duration::ZERO },
                    Some(Err(e)) => {
                        tracing::warn!(shard = id, error = %e, "gateway read failed");
                        break Exit::Reconnect { resume: true, delay: Duration::ZERO };
                    }
                    Some(Ok(m)) => m,
                };
                last_frame = Instant::now();
                let bytes: &[u8] = match &msg {
                    Message::Close(frame) => {
                        let code = frame.as_ref().map_or(1006, |f| u16::from(f.code));
                        tracing::warn!(shard = id, code, reason = describe(code), "gateway closed the connection");
                        break match action_for(code) {
                            CloseAction::Resume => Exit::Reconnect { resume: true, delay: Duration::ZERO },
                            CloseAction::Reidentify => Exit::Reconnect { resume: false, delay: Duration::ZERO },
                            CloseAction::Fatal => Exit::Fatal(format!("{code}: {}", describe(code))),
                        };
                    }
                    Message::Text(t) => t.as_bytes(),
                    Message::Binary(b) => match inflater.as_mut() {
                        Some(inf) => match inf.push(b) {
                            Ok(Some(out)) => out,
                            Ok(None) => continue,
                            Err(e) => {
                                tracing::error!(shard = id, error = %e, "decompression failed");
                                break Exit::Reconnect { resume: true, delay: Duration::ZERO };
                            }
                        },
                        None => b,
                    },
                    _ => continue,
                };
                match handle(&mut conn, session, ctx, bytes).await {
                    Ok(Some(ev)) => {
                        pending = Some(ev);
                        pending_at = Instant::now();
                    }
                    Ok(None) => {}
                    Err(exit) => break exit,
                }
            }
        }

        if identify_slot.is_some() {
            continue;
        }
        let mut failed = None;
        while let Some(front) = queue.front() {
            if !conn.limiter.try_take(Instant::now()) {
                break;
            }
            // Popped only once sent, so a command that hit a dead socket goes out on the next one.
            if let Err(exit) = conn.send_raw(front.clone()).await {
                failed = Some(exit);
                break;
            }
            queue.pop_front();
        }
        // Breaking rather than returning still delivers `pending` and records its sequence.
        if let Some(exit) = failed {
            break exit;
        }
    };

    // The connection is gone but the event was already read: deliver it so that resuming from
    // `handled_seq` does not skip it.
    if let Some((event, seq)) = pending.take()
        && ctx.events.send(event).await.is_ok()
    {
        conn.handled_seq = Some(seq);
    }
    if let (Some(s), Some(seq)) = (session.as_mut(), conn.handled_seq) {
        s.sequence = seq;
    }
    ctx.info.session.lock().clone_from(session);
    (exit, conn.established_at)
}

async fn handle(
    conn: &mut Conn<'_>,
    session: &mut Option<SessionState>,
    ctx: &ShardContext,
    bytes: &[u8],
) -> Result<Option<(ShardEvent, u64)>, Exit> {
    let id = conn.cfg.shard_id;
    let frame: Frame<'_> = serde_json::from_slice(bytes).map_err(|e| {
        tracing::error!(shard = id, error = %e, "undecodable gateway payload");
        Exit::Reconnect { resume: true, delay: Duration::ZERO }
    })?;
    match frame.op {
        0 => {
            let (Some(seq), Some(name), Some(data)) = (frame.s, frame.t, frame.d) else { return Ok(None) };
            conn.received_seq = Some(seq);
            match &*name {
                "READY" => {
                    if let Ok(ready) = serde_json::from_str::<Ready>(data.get()) {
                        if let Some(user_id) = ready.user.and_then(|u| u.id.parse().ok()) {
                            ctx.filter.set_self_id(user_id);
                        }
                        *session = Some(SessionState {
                            shard_id: id,
                            shard_count: conn.cfg.shard_count,
                            session_id: ready.session_id,
                            resume_url: ready.resume_gateway_url,
                            sequence: seq,
                        });
                        ctx.info.session.lock().clone_from(session);
                    }
                    conn.established_at.get_or_insert_with(Instant::now);
                    ctx.status(id, ShardStatus::Ready, None);
                }
                "RESUMED" => {
                    conn.established_at.get_or_insert_with(Instant::now);
                    ctx.status(id, ShardStatus::Resumed, None);
                }
                _ => {}
            }
            if let Some(s) = session.as_mut() {
                s.sequence = seq;
            }
            if let Some(cache) = &ctx.cache {
                cache.apply(&name, data);
            }
            let forwarded = ctx.filter.forwards(&name, data);
            ctx.counts.record(&name, forwarded);
            if forwarded {
                let event = ShardEvent::Dispatch { shard_id: id, name: name.into(), seq, data: data.to_owned() };
                return Ok(Some((event, seq)));
            }
            conn.handled_seq = Some(seq);
        }
        1 => conn.heartbeat().await?,
        7 => {
            tracing::info!(shard = id, "gateway requested reconnect");
            conn.close(RESUMABLE_CLOSE).await;
            return Err(Exit::Reconnect { resume: true, delay: Duration::ZERO });
        }
        9 => {
            let resumable = frame.d.is_some_and(|d| d.get() == "true");
            tracing::warn!(shard = id, resumable, "invalid session");
            conn.close(RESUMABLE_CLOSE).await;
            if !resumable {
                *session = None;
            }
            let delay = Duration::from_millis(rand::random_range(1000..5000));
            return Err(Exit::Reconnect { resume: resumable, delay });
        }
        11 => {
            conn.acked = true;
            conn.missed_acks = 0;
            if let Some(sent) = conn.heartbeat_sent {
                let ms = u64::try_from(sent.elapsed().as_millis()).unwrap_or(u64::MAX - 1);
                ctx.info.latency_ms.store(ms, Ordering::Relaxed);
            }
        }
        _ => {}
    }
    Ok(None)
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
        let mut l = SendLimiter::default();
        let now = Instant::now();
        for _ in 0..SEND_LIMIT - SEND_RESERVED {
            assert!(l.try_take(now));
        }
        assert!(!l.try_take(now));
        l.force(now);
        assert_eq!(l.next_free(), Some(now + SEND_WINDOW));
        assert!(l.try_take(now + SEND_WINDOW));
    }

    #[test]
    fn backoff_is_bounded_and_jittered() {
        assert_eq!(backoff(0), Duration::ZERO);
        assert_eq!(backoff(1), Duration::ZERO);
        for failures in 2..100 {
            let cap = BACKOFF_BASE.saturating_mul(1 << (failures - 1).min(16)).min(BACKOFF_MAX);
            let samples: Vec<Duration> = (0..50).map(|_| backoff(failures)).collect();
            assert!(samples.iter().all(|d| *d >= cap / 2 && *d <= cap), "{failures}: {samples:?}");
            assert!(samples.windows(2).any(|w| w[0] != w[1]), "{failures}: no jitter");
        }
        assert!(backoff(u32::MAX) <= BACKOFF_MAX);
    }

    #[test]
    fn identify_contains_shard_and_presence() {
        let cfg = ShardConfig {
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
        let v: serde_json::Value = serde_json::from_str(&identify_payload(&cfg)).unwrap();
        assert_eq!(v["op"], 2);
        assert_eq!(v["d"]["shard"], serde_json::json!([3, 8]));
        assert_eq!(v["d"]["presence"]["status"], "idle");
        assert!(!format!("{cfg:?}").contains("token: \"t\""));
    }

    #[test]
    fn frame_parses_null_data() {
        let f: Frame<'_> = serde_json::from_str(r#"{"op":11,"d":null,"s":null,"t":null}"#).unwrap();
        assert_eq!(f.op, 11);
        assert!(f.d.is_none());
    }
}
