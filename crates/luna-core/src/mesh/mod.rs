//! Direct, authenticated links between cluster workers, on one host or many.
//!
//! Each worker binds one listener and dials a peer the first time it sends to it, so any two
//! workers talk over a single hop with no broker in between. Requests are pipelined over the
//! link with correlation ids, frames queued while the socket is busy are written with one
//! flush, and a full inbound queue stops reading the socket, which pushes back on the sender
//! instead of growing memory.
//!
//! Replies travel back on the link the request arrived on, so a request still gets its answer
//! while the peer table changes underneath it (rolling restarts move a cluster to a new port).

mod frame;
mod handshake;
mod tls;

/// The mesh wire parsers, reachable from property tests and fuzz targets. Not a stable API.
#[cfg(feature = "fuzzing")]
#[doc(hidden)]
pub mod fuzzing {
    pub use super::frame::{Frame, HEADER, Kind, MAX_TOPIC, encode, read};
    pub use super::handshake::{accept, dial};
}

pub use tls::TlsFiles;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufReader, BufWriter};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex as AsyncMutex, Semaphore, mpsc, oneshot, watch};

use frame::Kind;
use tls::Tls;

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// A peer that just refused a connection is not dialed again for this long; callers fail fast.
const REDIAL_BACKOFF: Duration = Duration::from_millis(500);
const MAX_PENDING_HANDSHAKES: usize = 64;
const MAX_FAILURE_TEXT: usize = 4096;
const MIN_SECRET: usize = 16;

#[derive(Debug, thiserror::Error)]
pub enum MeshError {
    #[error("mesh i/o: {0}")]
    Io(#[from] std::io::Error),
    #[error("mesh TLS: {0}")]
    Tls(String),
    #[error("mesh authentication failed: {0}")]
    Auth(&'static str),
    #[error("mesh protocol violation: {0}")]
    Protocol(&'static str),
    #[error("frame of {size} bytes exceeds the {max} byte limit")]
    TooLarge { size: usize, max: usize },
    #[error("{0}")]
    Config(String),
    #[error("cluster {0} is not in the peer table")]
    UnknownPeer(u32),
    #[error("cluster {0} is unreachable: {1}")]
    Unreachable(u32, String),
    #[error("timed out")]
    Timeout,
    #[error("the link to cluster {0} closed before it replied")]
    LinkClosed(u32),
    #[error("cluster {cluster}: {message}")]
    Remote { cluster: u32, message: String },
    #[error("the mesh is closed")]
    Closed,
}

#[derive(Debug, Clone)]
pub struct MeshConfig {
    pub cluster_id: u32,
    /// Shared by every worker of the bot; at least 16 bytes.
    pub secret: Vec<u8>,
    pub bind_host: String,
    /// Inclusive range tried in order; `(0, 0)` lets the OS pick.
    pub ports: (u16, u16),
    pub tls: Option<TlsFiles>,
    pub max_frame: usize,
    /// Frames queued per link before senders wait.
    pub link_buffer: usize,
    /// Received messages queued for the application before links stop reading.
    pub inbound_buffer: usize,
    /// How often an idle link sends a ping so the peer knows it is still there.
    pub ping_every: Duration,
    /// A link that receives nothing for this long is treated as dead: its peer vanished
    /// without closing (host lost, network partition) and its pending requests fail.
    /// Must be longer than `ping_every`.
    pub idle_limit: Duration,
}

impl MeshConfig {
    #[must_use]
    pub fn new(cluster_id: u32, secret: Vec<u8>) -> Self {
        Self {
            cluster_id,
            secret,
            bind_host: "127.0.0.1".into(),
            ports: (0, 0),
            tls: None,
            max_frame: 16 * 1024 * 1024,
            link_buffer: 1024,
            inbound_buffer: 4096,
            ping_every: Duration::from_secs(15),
            idle_limit: Duration::from_secs(45),
        }
    }
}

trait Io: AsyncRead + AsyncWrite + Unpin + Send + 'static {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send + 'static> Io for T {}

struct Link {
    id: u64,
    peer: u32,
    tx: mpsc::Sender<Bytes>,
    closed: watch::Sender<bool>,
}

impl Link {
    fn is_open(&self) -> bool {
        !*self.closed.borrow() && !self.tx.is_closed()
    }

    fn close(&self) {
        self.closed.send_replace(true);
    }

    async fn send(&self, frame: Bytes) -> Result<(), MeshError> {
        self.tx.send(frame).await.map_err(|_| MeshError::LinkClosed(self.peer))
    }
}

#[derive(Default)]
struct Dial {
    link: Option<Arc<Link>>,
    failed: Option<(Instant, String)>,
}

struct PeerSlot {
    addr: String,
    dial: Arc<AsyncMutex<Dial>>,
}

struct Pending {
    link: u64,
    tx: oneshot::Sender<Result<Bytes, MeshError>>,
}

struct Shared {
    me: u32,
    secret: Vec<u8>,
    max_frame: usize,
    link_buffer: usize,
    ping_every: Duration,
    idle_limit: Duration,
    tls: Option<Tls>,
    peers: Mutex<HashMap<u32, PeerSlot>>,
    pending: Mutex<HashMap<u64, Pending>>,
    links: Mutex<HashMap<u64, Arc<Link>>>,
    next_id: AtomicU64,
    next_link: AtomicU64,
    inbound: mpsc::Sender<Inbound>,
    shutdown: watch::Sender<bool>,
    handshakes: Semaphore,
}

/// A message or request from a peer (or from this worker to itself).
pub struct Inbound {
    pub source: u32,
    pub topic: String,
    pub body: Bytes,
    replier: Option<Replier>,
}

impl std::fmt::Debug for Inbound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Inbound")
            .field("source", &self.source)
            .field("topic", &self.topic)
            .field("len", &self.body.len())
            .finish_non_exhaustive()
    }
}

impl Inbound {
    #[must_use]
    pub fn is_request(&self) -> bool {
        self.replier.is_some()
    }

    /// The handle that answers this request; `None` for plain messages or once taken.
    pub fn take_replier(&mut self) -> Option<Replier> {
        self.replier.take()
    }
}

enum ReplyTo {
    Link(Arc<Link>),
    Local(oneshot::Sender<Result<Bytes, MeshError>>),
}

pub struct Replier {
    to: ReplyTo,
    id: u64,
    source: u32,
    max_frame: usize,
}

impl std::fmt::Debug for Replier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Replier").field("id", &self.id).field("source", &self.source).finish_non_exhaustive()
    }
}

fn truncate(mut text: String) -> String {
    if text.len() > MAX_FAILURE_TEXT {
        let mut end = MAX_FAILURE_TEXT;
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
    }
    text
}

impl Replier {
    /// Answers the request. `Err` reaches the requester as [`MeshError::Remote`]. A reply too
    /// large for one frame is turned into a failure so the requester is not left waiting.
    pub async fn send(self, result: Result<Bytes, String>) {
        match self.to {
            ReplyTo::Local(tx) => {
                let _ = tx.send(
                    result.map_err(|message| MeshError::Remote { cluster: self.source, message: truncate(message) }),
                );
            }
            ReplyTo::Link(link) => {
                let frame = match result {
                    Ok(body) => frame::encode(Kind::Reply, self.id, "", &body, self.max_frame).or_else(|e| {
                        frame::encode(Kind::Failure, self.id, "", e.to_string().as_bytes(), self.max_frame)
                    }),
                    Err(message) => {
                        frame::encode(Kind::Failure, self.id, "", truncate(message).as_bytes(), self.max_frame)
                    }
                };
                if let Ok(frame) = frame {
                    let _ = link.send(frame).await;
                }
            }
        }
    }
}

/// Removes a request's pending entry however the request ends, including cancellation.
struct PendingGuard<'a> {
    shared: &'a Shared,
    id: u64,
}

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        self.shared.pending.lock().remove(&self.id);
    }
}

pub struct Mesh {
    shared: Arc<Shared>,
    inbound: AsyncMutex<mpsc::Receiver<Inbound>>,
    local: SocketAddr,
}

impl std::fmt::Debug for Mesh {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Mesh").field("cluster_id", &self.shared.me).field("local", &self.local).finish_non_exhaustive()
    }
}

impl Mesh {
    /// Binds the listener and starts accepting peers. Must run inside a Tokio runtime.
    pub async fn bind(cfg: MeshConfig) -> Result<Self, MeshError> {
        if cfg.secret.len() < MIN_SECRET {
            return Err(MeshError::Config(format!("the mesh secret must be at least {MIN_SECRET} bytes")));
        }
        if !(1024..=u32::MAX as usize).contains(&cfg.max_frame) {
            return Err(MeshError::Config("max_frame must be between 1 KiB and 4 GiB".into()));
        }
        if cfg.ping_every.is_zero() || cfg.idle_limit <= cfg.ping_every {
            return Err(MeshError::Config("idle_limit must be longer than a non-zero ping_every".into()));
        }
        if cfg.ports.0 > cfg.ports.1 {
            return Err(MeshError::Config("the port range is empty".into()));
        }
        let tls = cfg.tls.as_ref().map(Tls::load).transpose()?;
        let mut listener = None;
        let mut last_err = None;
        for port in cfg.ports.0..=cfg.ports.1 {
            match TcpListener::bind((cfg.bind_host.as_str(), port)).await {
                Ok(l) => {
                    listener = Some(l);
                    break;
                }
                Err(e) => last_err = Some(e),
            }
        }
        let Some(listener) = listener else {
            return Err(last_err.map_or_else(|| MeshError::Config("no port to bind".into()), MeshError::Io));
        };
        let local = listener.local_addr()?;
        let (inbound_tx, inbound_rx) = mpsc::channel(cfg.inbound_buffer.max(1));
        let shared = Arc::new(Shared {
            me: cfg.cluster_id,
            secret: cfg.secret,
            max_frame: cfg.max_frame,
            link_buffer: cfg.link_buffer.max(1),
            ping_every: cfg.ping_every,
            idle_limit: cfg.idle_limit,
            tls,
            peers: Mutex::new(HashMap::new()),
            pending: Mutex::new(HashMap::new()),
            links: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
            next_link: AtomicU64::new(1),
            inbound: inbound_tx,
            shutdown: watch::Sender::new(false),
            handshakes: Semaphore::new(MAX_PENDING_HANDSHAKES),
        });
        tokio::spawn(accept_loop(Arc::clone(&shared), listener));
        Ok(Self { shared, inbound: AsyncMutex::new(inbound_rx), local })
    }

    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.local
    }

    #[must_use]
    pub fn cluster_id(&self) -> u32 {
        self.shared.me
    }

    /// Replaces the peer table (`cluster id -> "host:port"`). Links to a peer whose address
    /// is unchanged are kept; links to old addresses close when that process exits.
    pub fn set_peers(&self, peers: HashMap<u32, String>) {
        let mut table = self.shared.peers.lock();
        let mut next = HashMap::with_capacity(peers.len());
        for (id, addr) in peers {
            let slot = match table.remove(&id) {
                Some(slot) if slot.addr == addr => slot,
                _ => PeerSlot { addr, dial: Arc::default() },
            };
            next.insert(id, slot);
        }
        *table = next;
    }

    #[must_use]
    pub fn peers(&self) -> Vec<(u32, String)> {
        let mut out: Vec<_> = self.shared.peers.lock().iter().map(|(id, s)| (*id, s.addr.clone())).collect();
        out.sort_unstable();
        out
    }

    /// Delivers `body` to `to` without waiting for it to be handled.
    pub async fn send(&self, to: u32, topic: &str, body: &[u8]) -> Result<(), MeshError> {
        self.ensure_open()?;
        if to == self.shared.me {
            let inbound =
                Inbound { source: to, topic: topic.to_owned(), body: Bytes::copy_from_slice(body), replier: None };
            return self.shared.inbound.send(inbound).await.map_err(|_| MeshError::Closed);
        }
        let frame = frame::encode(Kind::Message, 0, topic, body, self.shared.max_frame)?;
        self.link_to(to).await?.send(frame).await
    }

    /// Sends a request and waits up to `timeout` (connecting included) for its reply.
    pub async fn request(&self, to: u32, topic: &str, body: &[u8], timeout: Duration) -> Result<Bytes, MeshError> {
        tokio::time::timeout(timeout, self.request_inner(to, topic, body)).await.unwrap_or(Err(MeshError::Timeout))
    }

    /// Sends the same request to every cluster in `to` at once and collects each outcome.
    pub async fn request_many(
        &self,
        to: &[u32],
        topic: &str,
        body: &[u8],
        timeout: Duration,
    ) -> Vec<(u32, Result<Bytes, MeshError>)> {
        let calls = to.iter().map(|&id| async move { (id, self.request(id, topic, body, timeout).await) });
        futures_util::future::join_all(calls).await
    }

    async fn request_inner(&self, to: u32, topic: &str, body: &[u8]) -> Result<Bytes, MeshError> {
        self.ensure_open()?;
        let shared = &*self.shared;
        let id = shared.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        if to == shared.me {
            let replier = Replier { to: ReplyTo::Local(tx), id, source: to, max_frame: shared.max_frame };
            let inbound = Inbound {
                source: to,
                topic: topic.to_owned(),
                body: Bytes::copy_from_slice(body),
                replier: Some(replier),
            };
            shared.inbound.send(inbound).await.map_err(|_| MeshError::Closed)?;
            return rx.await.unwrap_or(Err(MeshError::LinkClosed(to)));
        }
        let frame = frame::encode(Kind::Request, id, topic, body, shared.max_frame)?;
        let link = self.link_to(to).await?;
        shared.pending.lock().insert(id, Pending { link: link.id, tx });
        let _guard = PendingGuard { shared, id };
        // The reader marks a link closed before failing its pending requests, so a request
        // registered on a link that is still open here is always resolved one way or another.
        if !link.is_open() {
            return Err(MeshError::LinkClosed(to));
        }
        link.send(frame).await?;
        rx.await.unwrap_or(Err(MeshError::LinkClosed(to)))
    }

    /// Waits for at least one inbound message and returns up to `max`. Empty once closed.
    pub async fn recv_batch(&self, max: usize) -> Vec<Inbound> {
        let mut rx = self.inbound.lock().await;
        let mut shutdown = self.shared.shutdown.subscribe();
        let first = tokio::select! {
            m = rx.recv() => m,
            _ = shutdown.wait_for(|c| *c) => None,
        };
        let Some(first) = first else { return Vec::new() };
        let mut out = Vec::with_capacity(max.clamp(1, 64));
        out.push(first);
        while out.len() < max {
            match rx.try_recv() {
                Ok(m) => out.push(m),
                Err(_) => break,
            }
        }
        out
    }

    /// Stops accepting, closes every link and fails outstanding requests with [`MeshError::Closed`].
    pub fn close(&self) {
        let shared = &self.shared;
        shared.shutdown.send_replace(true);
        for link in shared.links.lock().drain().map(|(_, l)| l) {
            link.close();
        }
        for (_, p) in shared.pending.lock().drain() {
            let _ = p.tx.send(Err(MeshError::Closed));
        }
    }

    fn ensure_open(&self) -> Result<(), MeshError> {
        if *self.shared.shutdown.borrow() { Err(MeshError::Closed) } else { Ok(()) }
    }

    async fn link_to(&self, to: u32) -> Result<Arc<Link>, MeshError> {
        let (addr, dial) = {
            let peers = self.shared.peers.lock();
            let slot = peers.get(&to).ok_or(MeshError::UnknownPeer(to))?;
            (slot.addr.clone(), Arc::clone(&slot.dial))
        };
        let mut d = dial.lock().await;
        if let Some(link) = d.link.as_ref().filter(|l| l.is_open()) {
            return Ok(Arc::clone(link));
        }
        if let Some((at, why)) = &d.failed
            && at.elapsed() < REDIAL_BACKOFF
        {
            return Err(MeshError::Unreachable(to, why.clone()));
        }
        match dial_peer(&self.shared, to, &addr).await {
            Ok(link) => {
                d.link = Some(Arc::clone(&link));
                d.failed = None;
                Ok(link)
            }
            Err(e) => {
                let why = e.to_string();
                d.failed = Some((Instant::now(), why.clone()));
                Err(MeshError::Unreachable(to, why))
            }
        }
    }
}

impl Drop for Mesh {
    fn drop(&mut self) {
        self.close();
    }
}

async fn dial_peer(shared: &Arc<Shared>, peer: u32, addr: &str) -> Result<Arc<Link>, MeshError> {
    let connect = async {
        let sock = TcpStream::connect(addr).await?;
        sock.set_nodelay(true)?;
        let mut io: Box<dyn Io> = match &shared.tls {
            Some(tls) => Box::new(
                tls.connector
                    .connect(tls::server_name(addr)?, sock)
                    .await
                    .map_err(|e| MeshError::Tls(e.to_string()))?,
            ),
            None => Box::new(sock),
        };
        handshake::dial(&mut io, &shared.secret, shared.me, peer).await?;
        Ok::<_, MeshError>(io)
    };
    let io = tokio::time::timeout(HANDSHAKE_TIMEOUT, connect).await.map_err(|_| MeshError::Timeout)??;
    spawn_link(shared, peer, io).ok_or(MeshError::Closed)
}

async fn accept_loop(shared: Arc<Shared>, listener: TcpListener) {
    let mut shutdown = shared.shutdown.subscribe();
    loop {
        let accepted = tokio::select! {
            r = listener.accept() => r,
            _ = shutdown.wait_for(|c| *c) => return,
        };
        let sock = match accepted {
            Ok((sock, _)) => sock,
            Err(e) => {
                tracing::warn!(error = %e, "mesh accept failed");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        // Unauthenticated connections are cheap to open; cap how many can be mid-handshake.
        let Ok(permit) = shared.handshakes.try_acquire() else { continue };
        permit.forget();
        let shared = Arc::clone(&shared);
        tokio::spawn(async move {
            let result = tokio::time::timeout(HANDSHAKE_TIMEOUT, accept_one(&shared, sock)).await;
            shared.handshakes.add_permits(1);
            match result {
                Ok(Ok((peer, io))) => {
                    let _ = spawn_link(&shared, peer, io);
                }
                Ok(Err(e)) => tracing::debug!(error = %e, "mesh peer rejected"),
                Err(_) => tracing::debug!("mesh handshake timed out"),
            }
        });
    }
}

async fn accept_one(shared: &Shared, sock: TcpStream) -> Result<(u32, Box<dyn Io>), MeshError> {
    sock.set_nodelay(true)?;
    let mut io: Box<dyn Io> = match &shared.tls {
        Some(tls) => Box::new(tls.acceptor.accept(sock).await.map_err(|e| MeshError::Tls(e.to_string()))?),
        None => Box::new(sock),
    };
    let peer = handshake::accept(&mut io, &shared.secret, shared.me).await?;
    Ok((peer, io))
}

fn spawn_link(shared: &Arc<Shared>, peer: u32, io: Box<dyn Io>) -> Option<Arc<Link>> {
    if *shared.shutdown.borrow() {
        return None;
    }
    let (rd, wr) = tokio::io::split(io);
    let (tx, rx) = mpsc::channel(shared.link_buffer);
    let link = Arc::new(Link {
        id: shared.next_link.fetch_add(1, Ordering::Relaxed),
        peer,
        tx,
        closed: watch::Sender::new(false),
    });
    shared.links.lock().insert(link.id, Arc::clone(&link));
    tokio::spawn(write_loop(Arc::clone(&link), shared.shutdown.subscribe(), shared.ping_every, rx, wr));
    tokio::spawn(read_loop(Arc::clone(shared), Arc::clone(&link), rd));
    Some(link)
}

async fn write_loop<W: AsyncWrite + Unpin>(
    link: Arc<Link>,
    mut shutdown: watch::Receiver<bool>,
    ping_every: Duration,
    mut rx: mpsc::Receiver<Bytes>,
    wr: W,
) {
    let ping = frame::encode(Kind::Ping, 0, "", &[], usize::MAX).unwrap_or_default();
    let mut closed = link.closed.subscribe();
    let mut w = BufWriter::with_capacity(64 * 1024, wr);
    loop {
        let first = tokio::select! {
            biased;
            _ = closed.wait_for(|c| *c) => break,
            _ = shutdown.wait_for(|c| *c) => break,
            f = tokio::time::timeout(ping_every, rx.recv()) => match f {
                Ok(Some(f)) => f,
                Ok(None) => break,
                Err(_) => ping.clone(),
            },
        };
        if w.write_all(&first).await.is_err() {
            break;
        }
        // Everything queued meanwhile goes out with the same flush.
        let mut ok = true;
        while let Ok(f) = rx.try_recv() {
            if w.write_all(&f).await.is_err() {
                ok = false;
                break;
            }
        }
        if !ok || w.flush().await.is_err() {
            break;
        }
    }
    let _ = w.shutdown().await;
    link.close();
}

async fn read_loop<R: AsyncRead + Unpin>(shared: Arc<Shared>, link: Arc<Link>, rd: R) {
    let mut r = BufReader::with_capacity(64 * 1024, rd);
    let mut shutdown = shared.shutdown.subscribe();
    let mut closed = link.closed.subscribe();
    loop {
        let read = tokio::select! {
            _ = closed.wait_for(|c| *c) => break,
            _ = shutdown.wait_for(|c| *c) => break,
            f = tokio::time::timeout(shared.idle_limit, frame::read(&mut r, shared.max_frame)) => f,
        };
        let frame = match read {
            Ok(Ok(Some(f))) => f,
            Ok(Ok(None)) => break,
            Ok(Err(e)) => {
                tracing::warn!(peer = link.peer, error = %e, "mesh link dropped");
                break;
            }
            Err(_) => {
                tracing::warn!(peer = link.peer, "mesh link idle for too long");
                break;
            }
        };
        if !on_frame(&shared, &link, frame).await {
            break;
        }
    }
    link.close();
    shared.links.lock().remove(&link.id);
    let failed: Vec<_> = {
        let mut pending = shared.pending.lock();
        let ids: Vec<u64> = pending.iter().filter(|(_, p)| p.link == link.id).map(|(id, _)| *id).collect();
        ids.into_iter().filter_map(|id| pending.remove(&id)).collect()
    };
    for p in failed {
        let _ = p.tx.send(Err(MeshError::LinkClosed(link.peer)));
    }
}

async fn on_frame(shared: &Shared, link: &Arc<Link>, f: frame::Frame) -> bool {
    match f.kind {
        Kind::Ping => true,
        Kind::Message | Kind::Request => {
            let replier = (f.kind == Kind::Request).then(|| Replier {
                to: ReplyTo::Link(Arc::clone(link)),
                id: f.id,
                source: shared.me,
                max_frame: shared.max_frame,
            });
            shared.inbound.send(Inbound { source: link.peer, topic: f.topic, body: f.body, replier }).await.is_ok()
        }
        Kind::Reply | Kind::Failure => {
            let pending = {
                let mut pending = shared.pending.lock();
                // Only the link a request went out on may answer it.
                if pending.get(&f.id).is_some_and(|p| p.link == link.id) { pending.remove(&f.id) } else { None }
            };
            if let Some(p) = pending {
                let result = if f.kind == Kind::Reply {
                    Ok(f.body)
                } else {
                    Err(MeshError::Remote {
                        cluster: link.peer,
                        message: String::from_utf8_lossy(&f.body).into_owned(),
                    })
                };
                let _ = p.tx.send(result);
            }
            true
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &[u8] = b"a shared test secret";

    async fn node(id: u32, secret: &[u8]) -> Arc<Mesh> {
        Arc::new(Mesh::bind(MeshConfig::new(id, secret.to_vec())).await.unwrap())
    }

    fn connect(nodes: &[&Arc<Mesh>]) {
        let table: HashMap<u32, String> = nodes.iter().map(|n| (n.cluster_id(), n.local_addr().to_string())).collect();
        for n in nodes {
            n.set_peers(table.clone());
        }
    }

    /// Answers every request with `"<topic>:<body>@<cluster>"`, or fails on topic `fail`.
    fn serve(node: &Arc<Mesh>) -> tokio::task::JoinHandle<Vec<(u32, String)>> {
        let node = Arc::clone(node);
        tokio::spawn(async move {
            let mut messages = Vec::new();
            loop {
                let batch = node.recv_batch(64).await;
                if batch.is_empty() {
                    return messages;
                }
                for mut m in batch {
                    let Some(r) = m.take_replier() else {
                        messages.push((m.source, String::from_utf8_lossy(&m.body).into_owned()));
                        continue;
                    };
                    let body = String::from_utf8_lossy(&m.body).into_owned();
                    let out = if m.topic == "fail" {
                        Err("boom".to_owned())
                    } else {
                        Ok(Bytes::from(format!("{}:{body}@{}", m.topic, node.cluster_id())))
                    };
                    r.send(out).await;
                }
            }
        })
    }

    #[tokio::test]
    async fn request_reply_between_and_within_workers() {
        let (a, b) = (node(0, SECRET).await, node(1, SECRET).await);
        connect(&[&a, &b]);
        let (_sa, _sb) = (serve(&a), serve(&b));
        let t = Duration::from_secs(5);
        assert_eq!(&a.request(1, "echo", b"hi", t).await.unwrap()[..], b"echo:hi@1");
        assert_eq!(&b.request(0, "echo", b"yo", t).await.unwrap()[..], b"echo:yo@0");
        assert_eq!(&a.request(0, "self", b"me", t).await.unwrap()[..], b"self:me@0");
        match a.request(1, "fail", b"", t).await {
            Err(MeshError::Remote { cluster: 1, message }) => assert_eq!(message, "boom"),
            other => panic!("{other:?}"),
        }
        assert!(matches!(a.request(7, "x", b"", t).await, Err(MeshError::UnknownPeer(7))));
    }

    #[tokio::test]
    async fn pipelined_requests_and_fan_out() {
        let nodes = [node(0, SECRET).await, node(1, SECRET).await, node(2, SECRET).await];
        connect(&nodes.iter().collect::<Vec<_>>());
        let _servers: Vec<_> = nodes.iter().map(serve).collect();
        let t = Duration::from_secs(5);
        let calls = (0..500).map(|i| {
            let a = Arc::clone(&nodes[0]);
            async move { a.request(1 + i % 2, "n", i.to_string().as_bytes(), t).await.unwrap() }
        });
        let replies = futures_util::future::join_all(calls).await;
        for (i, r) in replies.iter().enumerate() {
            assert_eq!(std::str::from_utf8(r).unwrap(), format!("n:{i}@{}", 1 + i % 2));
        }
        let all = nodes[1].request_many(&[0, 1, 2], "who", b"", t).await;
        let got: Vec<_> =
            all.into_iter().map(|(id, r)| (id, String::from_utf8(r.unwrap().to_vec()).unwrap())).collect();
        assert_eq!(got, vec![(0, "who:@0".into()), (1, "who:@1".into()), (2, "who:@2".into())]);
    }

    #[tokio::test]
    async fn messages_keep_order() {
        let (a, b) = (node(0, SECRET).await, node(1, SECRET).await);
        connect(&[&a, &b]);
        let sb = serve(&b);
        for i in 0..200 {
            a.send(1, "m", i.to_string().as_bytes()).await.unwrap();
        }
        // A request after the messages is answered only once they have all been read.
        let _sa = serve(&a);
        b.request(0, "sync", b"", Duration::from_secs(5)).await.unwrap();
        a.request(1, "sync", b"", Duration::from_secs(5)).await.unwrap();
        b.close();
        let got = sb.await.unwrap();
        assert_eq!(got, (0..200).map(|i| (0, i.to_string())).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn wrong_secret_never_reaches_the_application() {
        let a = node(0, SECRET).await;
        let intruder = node(1, b"a different secret!!").await;
        connect(&[&a, &intruder]);
        let err = intruder.request(0, "x", b"", Duration::from_secs(5)).await.unwrap_err();
        assert!(matches!(err, MeshError::Unreachable(0, _)), "{err:?}");
        let quiet = tokio::time::timeout(Duration::from_millis(200), a.recv_batch(1)).await;
        assert!(quiet.is_err(), "an unauthenticated peer delivered a message");
    }

    #[tokio::test]
    async fn timeouts_and_peer_exit_fail_pending_requests() {
        let (a, b) = (node(0, SECRET).await, node(1, SECRET).await);
        connect(&[&a, &b]);
        // b never answers.
        assert!(matches!(a.request(1, "x", b"", Duration::from_millis(200)).await, Err(MeshError::Timeout)));
        let pending = {
            let a = Arc::clone(&a);
            tokio::spawn(async move { a.request(1, "x", b"", Duration::from_secs(30)).await })
        };
        tokio::time::sleep(Duration::from_millis(100)).await;
        b.close();
        drop(b);
        let r = tokio::time::timeout(Duration::from_secs(5), pending).await.unwrap().unwrap();
        assert!(matches!(r, Err(MeshError::LinkClosed(1))), "{r:?}");
        assert!(a.shared.pending.lock().is_empty());
    }

    #[tokio::test]
    async fn oversized_frames_are_refused_locally() {
        let mut cfg = MeshConfig::new(0, SECRET.to_vec());
        cfg.max_frame = 2048;
        let a = Mesh::bind(cfg).await.unwrap();
        a.set_peers(HashMap::from([(1, "127.0.0.1:9".to_owned())]));
        assert!(matches!(a.send(1, "x", &[0; 4096]).await, Err(MeshError::TooLarge { .. })));
    }

    #[tokio::test]
    async fn rejects_short_secret_and_closes_cleanly() {
        assert!(matches!(Mesh::bind(MeshConfig::new(0, b"short".to_vec())).await, Err(MeshError::Config(_))));
        let a = node(0, SECRET).await;
        a.close();
        assert!(a.recv_batch(8).await.is_empty());
        assert!(matches!(a.send(0, "x", b"").await, Err(MeshError::Closed)));
    }
}
