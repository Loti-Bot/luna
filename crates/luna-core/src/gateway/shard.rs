//! A single gateway connection and its reconnect loop.

use std::borrow::Cow;
use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use parking_lot::{Mutex, RwLock};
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

/// Which dispatches reach Python. Everything still updates the cache.
#[derive(Debug)]
pub struct EventFilter {
    names: RwLock<Option<HashSet<Box<str>>>>,
    dispatch: AtomicBool,
}

impl Default for EventFilter {
    fn default() -> Self {
        Self { names: RwLock::new(None), dispatch: AtomicBool::new(true) }
    }
}

impl EventFilter {
    pub fn set_names(&self, names: Option<HashSet<Box<str>>>) {
        *self.names.write() = names;
    }

    /// While disabled, shards keep the cache current but deliver nothing. Used to warm up a
    /// new generation of shards before it takes over from the old one.
    pub fn set_dispatch(&self, enabled: bool) {
        self.dispatch.store(enabled, Ordering::Release);
    }

    #[must_use]
    pub fn dispatch_enabled(&self) -> bool {
        self.dispatch.load(Ordering::Acquire)
    }

    #[must_use]
    pub fn forwards(&self, name: &str) -> bool {
        self.dispatch_enabled() && self.names.read().as_ref().is_none_or(|n| n.contains(name))
    }
}

pub struct ShardContext {
    pub events: mpsc::Sender<ShardEvent>,
    pub commands: mpsc::UnboundedReceiver<ShardCommand>,
    pub cache: Option<Arc<Cache>>,
    pub filter: Arc<EventFilter>,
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
    Reconnect { resume: bool, delay: Duration },
    Fatal(String),
    Frozen(oneshot::Sender<Option<SessionState>>),
    Shutdown(Option<oneshot::Sender<()>>),
}

pub async fn run(cfg: ShardConfig, mut session: Option<SessionState>, mut ctx: ShardContext) {
    let id = cfg.shard_id;
    let mut failures: u32 = 0;
    loop {
        if session.is_none() {
            ctx.status(id, ShardStatus::WaitingToIdentify, None);
            let gate = Arc::clone(&ctx.gate);
            let acquired = tokio::select! {
                r = gate.acquire(id) => r,
                cmd = ctx.commands.recv() => match cmd {
                    Some(ShardCommand::Freeze(reply)) => { let _ = reply.send(None); ctx.status(id, ShardStatus::Frozen, None); return; }
                    Some(ShardCommand::Shutdown(reply)) => { let _ = reply.send(()); ctx.status(id, ShardStatus::Stopped, None); return; }
                    None => return,
                    Some(ShardCommand::Send(_)) => { tracing::warn!(shard = id, "dropping gateway command sent before the shard connected"); continue; }
                },
            };
            if let Err(e) = acquired {
                let wait = match &e {
                    GateError::DailyLimit { reset_in, .. } => *reset_in,
                    GateError::Backend(_) => Duration::from_secs(5),
                };
                tracing::error!(shard = id, error = %e, "identify refused");
                ctx.status(id, ShardStatus::WaitingToIdentify, Some(e.to_string()));
                sleep(wait).await;
                continue;
            }
        }

        let (exit, established) = connect(&cfg, &mut session, &mut ctx).await;
        if established {
            failures = 0;
        }
        match exit {
            Exit::Reconnect { resume, delay } => {
                if !resume {
                    session = None;
                }
                failures = failures.saturating_add(1);
                let backoff = if failures <= 1 { Duration::ZERO } else { Duration::from_secs(1 << failures.min(6)) };
                ctx.status(id, ShardStatus::Reconnecting, None);
                sleep(delay + backoff).await;
            }
            Exit::Fatal(reason) => {
                tracing::error!(shard = id, %reason, "shard stopped permanently");
                ctx.status(id, ShardStatus::Fatal, Some(reason));
                return;
            }
            Exit::Frozen(reply) => {
                let _ = reply.send(session.take());
                ctx.status(id, ShardStatus::Frozen, None);
                return;
            }
            Exit::Shutdown(reply) => {
                if let Some(reply) = reply {
                    let _ = reply.send(());
                }
                ctx.status(id, ShardStatus::Stopped, None);
                return;
            }
        }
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

fn resume_host_allowed(resume: &str, gateway: &str) -> bool {
    let host = |raw: &str| url::Url::parse(raw).ok().and_then(|u| u.host_str().map(str::to_ascii_lowercase));
    let Some(resume) = host(resume) else { return false };
    resume == "discord.gg"
        || resume.ends_with(".discord.gg")
        || matches!(resume.as_str(), "localhost" | "127.0.0.1" | "[::1]")
        || host(gateway).is_some_and(|g| g == resume)
}

struct Conn<'a> {
    cfg: &'a ShardConfig,
    ws: Socket,
    limiter: SendLimiter,
    received_seq: Option<u64>,
    handled_seq: Option<u64>,
    acked: bool,
    heartbeat_sent: Option<Instant>,
    established: bool,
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
    serde_json::json!({ "op": 6, "d": { "token": &*cfg.token, "session_id": s.session_id, "seq": s.sequence } }).to_string()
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
            let hello: Hello = serde_json::from_str(frame.d.ok_or("hello without data")?.get()).map_err(|e| e.to_string())?;
            return Ok(Duration::from_millis(hello.heartbeat_interval.max(1000)));
        }
    }
}

#[expect(clippy::too_many_lines)]
async fn connect(cfg: &ShardConfig, session: &mut Option<SessionState>, ctx: &mut ShardContext) -> (Exit, bool) {
    let id = cfg.shard_id;
    let retry = |s: &Option<SessionState>| Exit::Reconnect { resume: s.is_some(), delay: Duration::from_secs(1) };
    let base = session.as_ref().map_or(&*cfg.gateway_url, |s| s.resume_url.as_str());
    let url = match gateway_url(base, cfg.compression) {
        // Resuming sends the token, and sessions can come from snapshots, Redis or another
        // process, so a resume url must point at Discord (or wherever the gateway url does).
        Ok(_) if session.is_some() && !resume_host_allowed(base, &cfg.gateway_url) => {
            tracing::warn!(shard = id, "discarding session whose resume url is not a Discord gateway host");
            return (Exit::Reconnect { resume: false, delay: Duration::ZERO }, false);
        }
        Ok(u) => u,
        Err(e) if session.is_some() => {
            tracing::warn!(shard = id, error = %e, "discarding session with unusable resume url");
            return (Exit::Reconnect { resume: false, delay: Duration::ZERO }, false);
        }
        Err(e) => return (Exit::Fatal(e), false),
    };
    ctx.status(id, ShardStatus::Connecting, None);

    let ws_config = WebSocketConfig::default().max_message_size(Some(cfg.max_message_size)).max_frame_size(Some(cfg.max_message_size));
    let ws = match timeout(CONNECT_TIMEOUT, tokio_tungstenite::connect_async_with_config(url, Some(ws_config), false)).await {
        Ok(Ok((ws, _))) => ws,
        Ok(Err(e)) => {
            tracing::warn!(shard = id, error = %e, "gateway connect failed");
            return (retry(session), false);
        }
        Err(_) => return (retry(session), false),
    };
    let mut inflater = match TransportInflater::new(cfg.compression, cfg.max_message_size) {
        Ok(inflater) => inflater,
        Err(error) => return (Exit::Fatal(error.to_string()), false),
    };
    let mut conn = Conn {
        cfg,
        ws,
        limiter: SendLimiter::default(),
        received_seq: session.as_ref().map(|s| s.sequence),
        handled_seq: session.as_ref().map(|s| s.sequence),
        acked: true,
        heartbeat_sent: None,
        established: false,
    };

    let interval = match timeout(CONNECT_TIMEOUT, read_hello(&mut conn.ws, &mut inflater)).await {
        Ok(Ok(i)) => i,
        Ok(Err(e)) => {
            tracing::warn!(shard = id, error = %e, "no hello from gateway");
            return (retry(session), false);
        }
        Err(_) => return (retry(session), false),
    };
    let mut next_beat = Instant::now() + interval.mul_f64(rand::random::<f64>());

    let opening = if let Some(s) = session.as_ref() {
        ctx.status(id, ShardStatus::Resuming, None);
        resume_payload(cfg, s)
    } else {
        ctx.status(id, ShardStatus::Identifying, None);
        identify_payload(cfg)
    };
    conn.limiter.force(Instant::now());
    if let Err(exit) = conn.send_raw(opening).await {
        return (exit, false);
    }

    let mut pending: Option<(ShardEvent, u64)> = None;
    let mut queue: VecDeque<String> = VecDeque::new();

    let exit = loop {
        let queue_wake = if queue.is_empty() { None } else { conn.limiter.next_free() };
        tokio::select! {
            biased;
            () = sleep_until(next_beat) => {
                if !conn.acked {
                    tracing::warn!(shard = id, "heartbeat not acknowledged; reconnecting");
                    conn.close(RESUMABLE_CLOSE).await;
                    break Exit::Reconnect { resume: true, delay: Duration::ZERO };
                }
                conn.acked = false;
                next_beat += interval;
                if let Err(exit) = conn.heartbeat().await { break exit; }
            }
            cmd = ctx.commands.recv() => match cmd {
                Some(ShardCommand::Send(payload)) => {
                    if payload.len() > MAX_OUTGOING {
                        tracing::error!(shard = id, len = payload.len(), "gateway payload over 4096 bytes dropped; sending it would close the connection");
                    } else {
                        queue.push_back(payload);
                    }
                }
                Some(ShardCommand::Freeze(reply)) => {
                    if let Some(s) = session.as_mut() {
                        s.sequence = conn.handled_seq.unwrap_or(s.sequence);
                    }
                    conn.close(RESUMABLE_CLOSE).await;
                    ctx.info.session.lock().clone_from(session);
                    return (Exit::Frozen(reply), conn.established);
                }
                Some(ShardCommand::Shutdown(reply)) => {
                    conn.close(1000).await;
                    return (Exit::Shutdown(Some(reply)), conn.established);
                }
                None => {
                    conn.close(1000).await;
                    return (Exit::Shutdown(None), conn.established);
                }
            },
            permit = ctx.events.reserve(), if pending.is_some() => {
                let Ok(permit) = permit else { break Exit::Shutdown(None) };
                if let Some((event, seq)) = pending.take() {
                    permit.send(event);
                    conn.handled_seq = Some(seq);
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
                    Ok(Some(ev)) => pending = Some(ev),
                    Ok(None) => {}
                    Err(exit) => break exit,
                }
            }
        }

        while let Some(front) = queue.front() {
            if !conn.limiter.try_take(Instant::now()) {
                break;
            }
            let payload = front.clone();
            queue.pop_front();
            if let Err(exit) = conn.send_raw(payload).await {
                return (exit, conn.established);
            }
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
    (exit, conn.established)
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
                        *session = Some(SessionState {
                            shard_id: id,
                            shard_count: conn.cfg.shard_count,
                            session_id: ready.session_id,
                            resume_url: ready.resume_gateway_url,
                            sequence: seq,
                        });
                        ctx.info.session.lock().clone_from(session);
                    }
                    conn.established = true;
                    ctx.status(id, ShardStatus::Ready, None);
                }
                "RESUMED" => {
                    conn.established = true;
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
            if ctx.filter.forwards(&name) {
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
        assert_eq!(gateway_url("wss://gateway.discord.gg", Compression::Zlib).unwrap(), "wss://gateway.discord.gg/?v=10&encoding=json&compress=zlib-stream");
        assert_eq!(gateway_url("wss://x.discord.gg/", Compression::None).unwrap(), "wss://x.discord.gg/?v=10&encoding=json");
        assert!(gateway_url("ws://gateway.discord.gg", Compression::None).is_err());
        assert!(gateway_url("ws://127.0.0.1:9000", Compression::None).is_ok());
    }

    #[test]
    fn resume_urls_must_point_at_discord() {
        let gateway = "wss://gateway.discord.gg";
        assert!(resume_host_allowed("wss://gateway-us-east1-b.discord.gg", gateway));
        assert!(resume_host_allowed("ws://127.0.0.1:9000", gateway));
        assert!(resume_host_allowed("wss://proxy.internal", "wss://proxy.internal"));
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
