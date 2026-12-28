//! Direct, authenticated links between cluster workers. A peer is dialed the first time something is sent to it.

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
    pub ping_every: Duration,
    /// A link that receives nothing for this long is treated as dead and its pending requests
    /// fail. Must be longer than `ping_every`.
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
    outbound: mpsc::Sender<Bytes>,
    closed: watch::Sender<bool>,
}

impl Link {
    fn is_open(&self) -> bool {
        !*self.closed.borrow() && !self.outbound.is_closed()
    }

    fn close(&self) {
        self.closed.send_replace(true);
    }

    async fn send(&self, frame: Bytes) -> Result<(), MeshError> {
        self.outbound.send(frame).await.map_err(|_| MeshError::LinkClosed(self.peer))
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
    link_id: u64,
    reply: oneshot::Sender<Result<Bytes, MeshError>>,
}

struct Shared {
    cluster_id: u32,
    secret: Vec<u8>,
    max_frame: usize,
    link_buffer: usize,
    ping_every: Duration,
    idle_limit: Duration,
    tls: Option<Tls>,
    peers: Mutex<HashMap<u32, PeerSlot>>,
    pending: Mutex<HashMap<u64, Pending>>,
    links: Mutex<HashMap<u64, Arc<Link>>>,
    next_request_id: AtomicU64,
    next_link_id: AtomicU64,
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
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Inbound")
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
    /// The link the request arrived on, so an answer still gets back after the peer table changes.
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
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("Replier").field("id", &self.id).field("source", &self.source).finish_non_exhaustive()
    }
}

fn truncate(mut text: String) -> String {
    if text.len() <= MAX_FAILURE_TEXT {
        return text;
    }

    let mut end = MAX_FAILURE_TEXT;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text.truncate(end);

    text
}

impl Replier {
    /// `Err` reaches the requester as [`MeshError::Remote`]. A reply too large for one frame is
    /// turned into a failure so the requester is not left waiting.
    pub async fn send(self, result: Result<Bytes, String>) {
        match self.to {
            ReplyTo::Local(reply) => {
                let _ = reply.send(
                    result.map_err(|message| MeshError::Remote { cluster: self.source, message: truncate(message) }),
                );
            }
            ReplyTo::Link(link) => {
                if let Ok(frame) = encode_reply(self.id, result, self.max_frame) {
                    let _ = link.send(frame).await;
                }
            }
        }
    }
}

fn encode_reply(id: u64, result: Result<Bytes, String>, max_frame: usize) -> Result<Bytes, MeshError> {
    let encode_failure = |message: &str| frame::encode(Kind::Failure, id, "", message.as_bytes(), max_frame);

    match result {
        Ok(body) => {
            frame::encode(Kind::Reply, id, "", &body, max_frame).or_else(|error| encode_failure(&error.to_string()))
        }
        Err(message) => encode_failure(&truncate(message)),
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
    local_addr: SocketAddr,
}

impl std::fmt::Debug for Mesh {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Mesh")
            .field("cluster_id", &self.shared.cluster_id)
            .field("local", &self.local_addr)
            .finish_non_exhaustive()
    }
}

impl Mesh {
    /// Binds the listener and starts accepting peers. Must run inside a Tokio runtime.
    pub async fn bind(config: MeshConfig) -> Result<Self, MeshError> {
        validate(&config)?;
        let tls = config.tls.as_ref().map(Tls::load).transpose()?;
        let listener = bind_first_free(&config.bind_host, config.ports).await?;
        let local_addr = listener.local_addr()?;

        let (inbound_tx, inbound_rx) = mpsc::channel(config.inbound_buffer.max(1));
        let shared = Arc::new(Shared {
            cluster_id: config.cluster_id,
            secret: config.secret,
            max_frame: config.max_frame,
            link_buffer: config.link_buffer.max(1),
            ping_every: config.ping_every,
            idle_limit: config.idle_limit,
            tls,
            peers: Mutex::new(HashMap::new()),
            pending: Mutex::new(HashMap::new()),
            links: Mutex::new(HashMap::new()),
            next_request_id: AtomicU64::new(1),
            next_link_id: AtomicU64::new(1),
            inbound: inbound_tx,
            shutdown: watch::Sender::new(false),
            handshakes: Semaphore::new(64),
        });
        tokio::spawn(accept_loop(Arc::clone(&shared), listener));

        Ok(Self { shared, inbound: AsyncMutex::new(inbound_rx), local_addr })
    }

    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    #[must_use]
    pub fn cluster_id(&self) -> u32 {
        self.shared.cluster_id
    }

    /// Replaces the peer table (`cluster id -> "host:port"`). Links to a peer whose address
    /// is unchanged are kept; links to old addresses close when that process exits.
    pub fn set_peers(&self, peers: HashMap<u32, String>) {
        let mut table = self.shared.peers.lock();
        let mut next_table = HashMap::with_capacity(peers.len());

        for (id, addr) in peers {
            let slot = match table.remove(&id) {
                Some(slot) if slot.addr == addr => slot,
                _ => PeerSlot { addr, dial: Arc::default() },
            };
            next_table.insert(id, slot);
        }

        *table = next_table;
    }

    #[must_use]
    pub fn peers(&self) -> Vec<(u32, String)> {
        let mut peers: Vec<_> = self.shared.peers.lock().iter().map(|(id, slot)| (*id, slot.addr.clone())).collect();
        peers.sort_unstable();
        peers
    }

    /// Does not wait for the message to be handled.
    pub async fn send(&self, to: u32, topic: &str, body: &[u8]) -> Result<(), MeshError> {
        self.ensure_open()?;

        if to == self.shared.cluster_id {
            let inbound =
                Inbound { source: to, topic: topic.to_owned(), body: Bytes::copy_from_slice(body), replier: None };
            return self.shared.inbound.send(inbound).await.map_err(|_| MeshError::Closed);
        }

        let frame = frame::encode(Kind::Message, 0, topic, body, self.shared.max_frame)?;
        self.link_to(to).await?.send(frame).await
    }

    /// `timeout` covers connecting as well as the reply.
    pub async fn request(&self, to: u32, topic: &str, body: &[u8], timeout: Duration) -> Result<Bytes, MeshError> {
        tokio::time::timeout(timeout, self.request_inner(to, topic, body)).await.unwrap_or(Err(MeshError::Timeout))
    }

    pub async fn request_many(
        &self,
        to: &[u32],
        topic: &str,
        body: &[u8],
        timeout: Duration,
    ) -> Vec<(u32, Result<Bytes, MeshError>)> {
        let calls = to
            .iter()
            .map(|&cluster_id| async move { (cluster_id, self.request(cluster_id, topic, body, timeout).await) });
        futures_util::future::join_all(calls).await
    }

    async fn request_inner(&self, to: u32, topic: &str, body: &[u8]) -> Result<Bytes, MeshError> {
        self.ensure_open()?;
        let shared = &*self.shared;
        let id = shared.next_request_id.fetch_add(1, Ordering::Relaxed);
        let (reply_tx, reply_rx) = oneshot::channel();

        if to == shared.cluster_id {
            let replier = Replier { to: ReplyTo::Local(reply_tx), id, source: to, max_frame: shared.max_frame };
            let inbound = Inbound {
                source: to,
                topic: topic.to_owned(),
                body: Bytes::copy_from_slice(body),
                replier: Some(replier),
            };
            shared.inbound.send(inbound).await.map_err(|_| MeshError::Closed)?;
            return reply_rx.await.unwrap_or(Err(MeshError::LinkClosed(to)));
        }

        let frame = frame::encode(Kind::Request, id, topic, body, shared.max_frame)?;
        let link = self.link_to(to).await?;
        shared.pending.lock().insert(id, Pending { link_id: link.id, reply: reply_tx });
        let _guard = PendingGuard { shared, id };

        // The reader marks a link closed before failing its pending requests, so a request
        // registered on a link that is still open here is always resolved one way or another.
        if !link.is_open() {
            return Err(MeshError::LinkClosed(to));
        }

        link.send(frame).await?;
        reply_rx.await.unwrap_or(Err(MeshError::LinkClosed(to)))
    }

    /// Waits for at least one inbound message and returns up to `max`. Empty once closed.
    pub async fn recv_batch(&self, max: usize) -> Vec<Inbound> {
        let mut inbound = self.inbound.lock().await;
        let mut shutdown = self.shared.shutdown.subscribe();
        let first = tokio::select! {
            message = inbound.recv() => message,
            _ = shutdown.wait_for(|is_shut_down| *is_shut_down) => None,
        };
        let Some(first) = first else { return Vec::new() };

        let mut batch = Vec::with_capacity(max.clamp(1, 64));
        batch.push(first);
        while batch.len() < max
            && let Ok(message) = inbound.try_recv()
        {
            batch.push(message);
        }

        batch
    }

    /// Stops accepting, closes every link and fails outstanding requests with [`MeshError::Closed`].
    pub fn close(&self) {
        let shared = &self.shared;
        shared.shutdown.send_replace(true);
        for link in shared.links.lock().drain().map(|(_, link)| link) {
            link.close();
        }
        for (_, request) in shared.pending.lock().drain() {
            let _ = request.reply.send(Err(MeshError::Closed));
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

        let mut dial = dial.lock().await;
        if let Some(link) = dial.link.as_ref().filter(|link| link.is_open()) {
            return Ok(Arc::clone(link));
        }
        if let Some((failed_at, reason)) = &dial.failed
            && failed_at.elapsed() < REDIAL_BACKOFF
        {
            return Err(MeshError::Unreachable(to, reason.clone()));
        }

        match dial_peer(&self.shared, to, &addr).await {
            Ok(link) => {
                dial.link = Some(Arc::clone(&link));
                dial.failed = None;
                Ok(link)
            }
            Err(error) => {
                let reason = error.to_string();
                dial.failed = Some((Instant::now(), reason.clone()));
                Err(MeshError::Unreachable(to, reason))
            }
        }
    }
}

impl Drop for Mesh {
    fn drop(&mut self) {
        self.close();
    }
}

fn validate(config: &MeshConfig) -> Result<(), MeshError> {
    if config.secret.len() < MIN_SECRET {
        return Err(MeshError::Config(format!("the mesh secret must be at least {MIN_SECRET} bytes")));
    }
    if !(1024..=u32::MAX as usize).contains(&config.max_frame) {
        return Err(MeshError::Config("max_frame must be between 1 KiB and 4 GiB".into()));
    }
    if config.ping_every.is_zero() || config.idle_limit <= config.ping_every {
        return Err(MeshError::Config("idle_limit must be longer than a non-zero ping_every".into()));
    }
    if config.ports.0 > config.ports.1 {
        return Err(MeshError::Config("the port range is empty".into()));
    }

    Ok(())
}

async fn bind_first_free(host: &str, ports: (u16, u16)) -> Result<TcpListener, MeshError> {
    let mut last_error = None;
    for port in ports.0..=ports.1 {
        match TcpListener::bind((host, port)).await {
            Ok(listener) => return Ok(listener),
            Err(error) => last_error = Some(error),
        }
    }

    Err(last_error.map_or_else(|| MeshError::Config("no port to bind".into()), MeshError::Io))
}

async fn dial_peer(shared: &Arc<Shared>, peer: u32, addr: &str) -> Result<Arc<Link>, MeshError> {
    let connect = async {
        let socket = TcpStream::connect(addr).await?;
        socket.set_nodelay(true)?;

        let mut io: Box<dyn Io> = match &shared.tls {
            Some(tls) => Box::new(
                tls.connector
                    .connect(tls::server_name(addr)?, socket)
                    .await
                    .map_err(|error| MeshError::Tls(error.to_string()))?,
            ),
            None => Box::new(socket),
        };
        handshake::dial(&mut io, &shared.secret, shared.cluster_id, peer).await?;

        Ok::<_, MeshError>(io)
    };

    let io = tokio::time::timeout(HANDSHAKE_TIMEOUT, connect).await.map_err(|_| MeshError::Timeout)??;
    spawn_link(shared, peer, io).ok_or(MeshError::Closed)
}

async fn accept_loop(shared: Arc<Shared>, listener: TcpListener) {
    let mut shutdown = shared.shutdown.subscribe();
    loop {
        let accepted = tokio::select! {
            accepted = listener.accept() => accepted,
            _ = shutdown.wait_for(|is_shut_down| *is_shut_down) => return,
        };
        let socket = match accepted {
            Ok((socket, _)) => socket,
            Err(error) => {
                tracing::warn!(%error, "mesh accept failed");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };

        // Unauthenticated connections are cheap to open; cap how many can be mid-handshake.
        let Ok(permit) = shared.handshakes.try_acquire() else { continue };
        permit.forget();
        tokio::spawn(accept_link(Arc::clone(&shared), socket));
    }
}

/// Gives back the handshake permit that [`accept_loop`] forgot.
async fn accept_link(shared: Arc<Shared>, socket: TcpStream) {
    let result = tokio::time::timeout(HANDSHAKE_TIMEOUT, authenticate(&shared, socket)).await;
    shared.handshakes.add_permits(1);

    match result {
        Ok(Ok((peer, io))) => {
            let _ = spawn_link(&shared, peer, io);
        }
        Ok(Err(error)) => tracing::debug!(%error, "mesh peer rejected"),
        Err(_) => tracing::debug!("mesh handshake timed out"),
    }
}

async fn authenticate(shared: &Shared, socket: TcpStream) -> Result<(u32, Box<dyn Io>), MeshError> {
    socket.set_nodelay(true)?;

    let mut io: Box<dyn Io> = match &shared.tls {
        Some(tls) => Box::new(tls.acceptor.accept(socket).await.map_err(|error| MeshError::Tls(error.to_string()))?),
        None => Box::new(socket),
    };
    let peer = handshake::accept(&mut io, &shared.secret, shared.cluster_id).await?;

    Ok((peer, io))
}

fn spawn_link(shared: &Arc<Shared>, peer: u32, io: Box<dyn Io>) -> Option<Arc<Link>> {
    if *shared.shutdown.borrow() {
        return None;
    }

    let (read_half, write_half) = tokio::io::split(io);
    let (outbound_tx, outbound_rx) = mpsc::channel(shared.link_buffer);
    let link = Arc::new(Link {
        id: shared.next_link_id.fetch_add(1, Ordering::Relaxed),
        peer,
        outbound: outbound_tx,
        closed: watch::Sender::new(false),
    });
    shared.links.lock().insert(link.id, Arc::clone(&link));

    let shutdown = shared.shutdown.subscribe();
    tokio::spawn(write_loop(Arc::clone(&link), shutdown, shared.ping_every, outbound_rx, write_half));
    tokio::spawn(read_loop(Arc::clone(shared), Arc::clone(&link), read_half));
    Some(link)
}

async fn write_loop<W: AsyncWrite + Unpin>(
    link: Arc<Link>,
    mut shutdown: watch::Receiver<bool>,
    ping_every: Duration,
    mut outbound: mpsc::Receiver<Bytes>,
    write_half: W,
) {
    let ping = frame::encode(Kind::Ping, 0, "", &[], usize::MAX).unwrap_or_default();
    let mut closed = link.closed.subscribe();
    let mut writer = BufWriter::with_capacity(64 * 1024, write_half);

    loop {
        let first = tokio::select! {
            biased;
            _ = closed.wait_for(|is_closed| *is_closed) => break,
            _ = shutdown.wait_for(|is_shut_down| *is_shut_down) => break,
            next = tokio::time::timeout(ping_every, outbound.recv()) => match next {
                Ok(Some(frame)) => frame,
                Ok(None) => break,
                Err(_) => ping.clone(),
            },
        };
        if write_queued(&mut writer, &first, &mut outbound).await.is_err() {
            break;
        }
    }

    let _ = writer.shutdown().await;
    link.close();
}

/// Writes `first` and everything queued meanwhile with one flush.
async fn write_queued<W: AsyncWrite + Unpin>(
    writer: &mut W,
    first: &Bytes,
    outbound: &mut mpsc::Receiver<Bytes>,
) -> std::io::Result<()> {
    writer.write_all(first).await?;
    while let Ok(frame) = outbound.try_recv() {
        writer.write_all(&frame).await?;
    }
    writer.flush().await
}

async fn read_loop<R: AsyncRead + Unpin>(shared: Arc<Shared>, link: Arc<Link>, read_half: R) {
    let mut reader = BufReader::with_capacity(64 * 1024, read_half);
    let mut shutdown = shared.shutdown.subscribe();
    let mut closed = link.closed.subscribe();

    loop {
        let read = tokio::select! {
            _ = closed.wait_for(|is_closed| *is_closed) => break,
            _ = shutdown.wait_for(|is_shut_down| *is_shut_down) => break,
            read = tokio::time::timeout(shared.idle_limit, frame::read(&mut reader, shared.max_frame)) => read,
        };
        let frame = match read {
            Ok(Ok(Some(frame))) => frame,
            Ok(Ok(None)) => break,
            Ok(Err(error)) => {
                tracing::warn!(peer = link.peer, %error, "mesh link dropped");
                break;
            }
            Err(_) => {
                tracing::warn!(peer = link.peer, "mesh link idle for too long");
                break;
            }
        };
        if !handle_frame(&shared, &link, frame).await {
            break;
        }
    }

    // Closed before its requests fail; `Mesh::request_inner` relies on this order.
    link.close();
    shared.links.lock().remove(&link.id);
    fail_pending(&shared, &link);
}

fn fail_pending(shared: &Shared, link: &Link) {
    let failed: Vec<_> = {
        let mut pending = shared.pending.lock();
        let request_ids: Vec<u64> =
            pending.iter().filter(|(_, request)| request.link_id == link.id).map(|(id, _)| *id).collect();
        request_ids.into_iter().filter_map(|id| pending.remove(&id)).collect()
    };

    for request in failed {
        let _ = request.reply.send(Err(MeshError::LinkClosed(link.peer)));
    }
}

/// Returns `false` once the application stopped receiving. Waiting for room in the inbound
/// queue stops reading the socket, which pushes back on the sender instead of growing memory.
async fn handle_frame(shared: &Shared, link: &Arc<Link>, frame: frame::Frame) -> bool {
    match frame.kind {
        Kind::Ping => true,
        Kind::Message | Kind::Request => {
            let replier = (frame.kind == Kind::Request).then(|| Replier {
                to: ReplyTo::Link(Arc::clone(link)),
                id: frame.id,
                source: shared.cluster_id,
                max_frame: shared.max_frame,
            });
            let inbound = Inbound { source: link.peer, topic: frame.topic, body: frame.body, replier };
            shared.inbound.send(inbound).await.is_ok()
        }
        Kind::Reply => {
            resolve_pending(shared, link, frame.id, Ok(frame.body));
            true
        }
        Kind::Failure => {
            let message = String::from_utf8_lossy(&frame.body).into_owned();
            resolve_pending(shared, link, frame.id, Err(MeshError::Remote { cluster: link.peer, message }));
            true
        }
    }
}

fn resolve_pending(shared: &Shared, link: &Link, request_id: u64, result: Result<Bytes, MeshError>) {
    let request = {
        let mut pending = shared.pending.lock();
        // Only the link a request went out on may answer it.
        if pending.get(&request_id).is_none_or(|request| request.link_id != link.id) {
            return;
        }
        pending.remove(&request_id)
    };

    if let Some(request) = request {
        let _ = request.reply.send(result);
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
        let table: HashMap<u32, String> =
            nodes.iter().map(|node| (node.cluster_id(), node.local_addr().to_string())).collect();
        for node in nodes {
            node.set_peers(table.clone());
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
                for mut inbound in batch {
                    let Some(replier) = inbound.take_replier() else {
                        messages.push((inbound.source, String::from_utf8_lossy(&inbound.body).into_owned()));
                        continue;
                    };
                    let body = String::from_utf8_lossy(&inbound.body).into_owned();
                    let reply = if inbound.topic == "fail" {
                        Err("boom".to_owned())
                    } else {
                        Ok(Bytes::from(format!("{}:{body}@{}", inbound.topic, node.cluster_id())))
                    };
                    replier.send(reply).await;
                }
            }
        })
    }

    #[tokio::test]
    async fn request_reply_between_and_within_workers() {
        let (a, b) = (node(0, SECRET).await, node(1, SECRET).await);
        connect(&[&a, &b]);
        let (_server_a, _server_b) = (serve(&a), serve(&b));
        let timeout = Duration::from_secs(5);
        assert_eq!(&a.request(1, "echo", b"hi", timeout).await.unwrap()[..], b"echo:hi@1");
        assert_eq!(&b.request(0, "echo", b"yo", timeout).await.unwrap()[..], b"echo:yo@0");
        assert_eq!(&a.request(0, "self", b"me", timeout).await.unwrap()[..], b"self:me@0");
        match a.request(1, "fail", b"", timeout).await {
            Err(MeshError::Remote { cluster: 1, message }) => assert_eq!(message, "boom"),
            other => panic!("{other:?}"),
        }
        assert!(matches!(a.request(7, "x", b"", timeout).await, Err(MeshError::UnknownPeer(7))));
    }

    #[tokio::test]
    async fn pipelined_requests_and_fan_out() {
        let nodes = [node(0, SECRET).await, node(1, SECRET).await, node(2, SECRET).await];
        connect(&nodes.iter().collect::<Vec<_>>());
        let _servers: Vec<_> = nodes.iter().map(serve).collect();
        let timeout = Duration::from_secs(5);
        let calls = (0..500).map(|index| {
            let sender = Arc::clone(&nodes[0]);
            async move { sender.request(1 + index % 2, "n", index.to_string().as_bytes(), timeout).await.unwrap() }
        });
        let replies = futures_util::future::join_all(calls).await;
        for (index, reply) in replies.iter().enumerate() {
            assert_eq!(std::str::from_utf8(reply).unwrap(), format!("n:{index}@{}", 1 + index % 2));
        }
        let all = nodes[1].request_many(&[0, 1, 2], "who", b"", timeout).await;
        let got: Vec<_> =
            all.into_iter().map(|(id, reply)| (id, String::from_utf8(reply.unwrap().to_vec()).unwrap())).collect();
        assert_eq!(got, vec![(0, "who:@0".into()), (1, "who:@1".into()), (2, "who:@2".into())]);
    }

    #[tokio::test]
    async fn messages_keep_order() {
        let (a, b) = (node(0, SECRET).await, node(1, SECRET).await);
        connect(&[&a, &b]);
        let server_b = serve(&b);
        for index in 0..200 {
            a.send(1, "m", index.to_string().as_bytes()).await.unwrap();
        }
        // A request after the messages is answered only once they have all been read.
        let _server_a = serve(&a);
        b.request(0, "sync", b"", Duration::from_secs(5)).await.unwrap();
        a.request(1, "sync", b"", Duration::from_secs(5)).await.unwrap();
        b.close();
        let got = server_b.await.unwrap();
        assert_eq!(got, (0..200).map(|index| (0, index.to_string())).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn wrong_secret_never_reaches_the_application() {
        let a = node(0, SECRET).await;
        let intruder = node(1, b"a different secret!!").await;
        connect(&[&a, &intruder]);
        let error = intruder.request(0, "x", b"", Duration::from_secs(5)).await.unwrap_err();
        assert!(matches!(error, MeshError::Unreachable(0, _)), "{error:?}");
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
        let result = tokio::time::timeout(Duration::from_secs(5), pending).await.unwrap().unwrap();
        assert!(matches!(result, Err(MeshError::LinkClosed(1))), "{result:?}");
        assert!(a.shared.pending.lock().is_empty());
    }

    #[tokio::test]
    async fn oversized_frames_are_refused_locally() {
        let mut config = MeshConfig::new(0, SECRET.to_vec());
        config.max_frame = 2048;
        let a = Mesh::bind(config).await.unwrap();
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
