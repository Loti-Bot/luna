//! Drives real shards against a scripted local gateway to check the connection state machine
//! under failure. Time is paused, so minutes of backoff run instantly.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use luna_core::gateway::inflate::Compression;
use luna_core::gateway::{LocalIdentifyGate, ManagerConfig, SessionStartLimit, ShardEvent, ShardManager, ShardStatus};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::time::{Instant, sleep, timeout};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

const TOKEN: &str = "test-token";
const INTERVAL_MS: u64 = 45_000;
const INTERVAL: Duration = Duration::from_millis(INTERVAL_MS);
/// Slack for comparing instants taken on both ends of a loopback socket.
const SLACK: Duration = Duration::from_millis(50);
/// Long enough for any reconnect path to have happened, short in paused time.
const PATIENCE: Duration = Duration::from_secs(600);

struct Gateway {
    listener: TcpListener,
    url: String,
}

impl Gateway {
    async fn bind() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        Self { listener, url }
    }

    async fn accept(&self) -> Peer {
        let (stream, _) = self.listener.accept().await.unwrap();
        // With Nagle on, a second small frame waits in the kernel for a delayed acknowledgement
        // while the paused clock runs on to the next timer.
        stream.set_nodelay(true).unwrap();
        Peer { ws: tokio_tungstenite::accept_async(stream).await.unwrap() }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Inbound {
    Json(Value),
    /// The client closed: `Some(code)` with a close frame, `None` when the socket just ended.
    Closed(Option<u16>),
}

struct Peer {
    ws: WebSocketStream<TcpStream>,
}

impl Peer {
    async fn send(&mut self, value: &Value) {
        self.ws.send(Message::Text(value.to_string().into())).await.unwrap();
    }

    async fn hello(&mut self) {
        self.send(&json!({"op": 10, "d": {"heartbeat_interval": INTERVAL_MS}})).await;
    }

    async fn dispatch(&mut self, sequence: u64, name: &str, data: Value) {
        self.send(&json!({"op": 0, "s": sequence, "t": name, "d": data})).await;
    }

    async fn ready(&mut self, sequence: u64, resume_url: &str) {
        self.dispatch(sequence, "READY", json!({"session_id": "sess", "resume_gateway_url": resume_url, "user": {"id": "42", "username": "luna"}, "guilds": []})).await;
    }

    async fn close(&mut self, code: u16) {
        let _ = self.ws.close(Some(CloseFrame { code: CloseCode::from(code), reason: "".into() })).await;
    }

    async fn recv(&mut self) -> Inbound {
        loop {
            match self.ws.next().await {
                Some(Ok(Message::Text(text))) => return Inbound::Json(serde_json::from_str(&text).unwrap()),
                Some(Ok(Message::Close(frame))) => return Inbound::Closed(frame.map(|frame| u16::from(frame.code))),
                Some(Ok(_)) => {}
                None | Some(Err(_)) => return Inbound::Closed(None),
            }
        }
    }

    /// Next frame that is not a heartbeat, acknowledging heartbeats on the way when `ack`.
    async fn recv_skipping_heartbeats(&mut self, ack: bool) -> Inbound {
        loop {
            match self.recv().await {
                Inbound::Json(frame) if frame["op"] == 1 => {
                    if ack {
                        self.send(&json!({"op": 11})).await;
                    }
                }
                other => return other,
            }
        }
    }

    async fn expect_op(&mut self, op: u8) -> Value {
        match self.recv_skipping_heartbeats(true).await {
            Inbound::Json(frame) if frame["op"] == op => frame,
            other => panic!("expected op {op}, got {other:?}"),
        }
    }
}

fn manager_with(url: &str, shard_ids: &[u32], shard_count: u32, gate: Arc<LocalIdentifyGate>) -> Arc<ShardManager> {
    let config = ManagerConfig {
        token: TOKEN.into(),
        intents: 513,
        shard_ids: shard_ids.to_vec(),
        shard_count,
        gateway_url: url.into(),
        large_threshold: 250,
        presence: None,
        compression: Compression::None,
        max_message_size: 1 << 20,
        event_buffer: 64,
    };
    ShardManager::new(config, gate, None).unwrap()
}

fn gate(max_concurrency: u32, remaining: u32) -> Arc<LocalIdentifyGate> {
    Arc::new(LocalIdentifyGate::new(
        SessionStartLimit { total: 1000, remaining, reset_after: Duration::from_secs(3600), max_concurrency },
        0,
    ))
}

fn manager(url: &str) -> Arc<ShardManager> {
    manager_with(url, &[0], 1, gate(1, 1000))
}

/// Drains the manager's stream on a task so dispatches never back up into the shards. The
/// receiver ends once every shard task has returned.
fn events(manager: &Arc<ShardManager>) -> mpsc::UnboundedReceiver<ShardEvent> {
    let (sender, receiver) = mpsc::unbounded_channel();
    let manager = Arc::clone(manager);
    tokio::spawn(async move {
        loop {
            let batch = manager.recv_batch(64).await;
            if batch.is_empty() {
                return;
            }
            for event in batch {
                let _ = sender.send(event);
            }
        }
    });

    receiver
}

/// Waits for `status` on `shard` and returns its detail.
async fn wait_status(
    events: &mut mpsc::UnboundedReceiver<ShardEvent>,
    shard: u32,
    status: ShardStatus,
) -> Option<String> {
    let found = timeout(PATIENCE, async {
        while let Some(event) = events.recv().await {
            if let ShardEvent::Status { shard_id, status: reported, detail } = event
                && shard_id == shard
                && reported == status
            {
                return Some(detail);
            }
        }
        None
    })
    .await;
    found.ok().flatten().unwrap_or_else(|| panic!("shard {shard} never reported {status:?}"))
}

/// Connects a shard, identifies it, and sends READY pointing resumes at `resume_url`.
async fn ready_peer(gateway: &Gateway, resume_url: &str) -> Peer {
    let mut peer = gateway.accept().await;
    peer.hello().await;
    peer.expect_op(2).await;
    peer.ready(1, resume_url).await;
    peer
}

fn assert_resumable_close(inbound: &Inbound) {
    match inbound {
        Inbound::Closed(Some(1000 | 1001)) => panic!("closing with 1000/1001 ends the session; got {inbound:?}"),
        Inbound::Closed(_) => {}
        Inbound::Json(frame) => panic!("expected the client to close, got {frame}"),
    }
}

async fn expect_resume(resume: &Gateway, seq: u64) -> Peer {
    let mut peer = timeout(PATIENCE, resume.accept()).await.expect("client never reconnected to resume_gateway_url");
    peer.hello().await;
    let frame = peer.expect_op(6).await;
    assert_eq!(frame["d"]["token"], TOKEN);
    assert_eq!(frame["d"]["session_id"], "sess");
    assert_eq!(frame["d"]["seq"], seq);
    peer
}

#[tokio::test(start_paused = true)]
async fn identifies_after_hello_then_heartbeats_on_interval() {
    let gateway = Gateway::bind().await;
    let manager = manager(&gateway.url);
    manager.start(Vec::new()).unwrap();
    let _events = events(&manager);

    let mut peer = gateway.accept().await;
    let hello_at = Instant::now();
    peer.hello().await;
    let identify = peer.expect_op(2).await;
    assert!(hello_at.elapsed() < SLACK, "identify must follow hello at once");
    assert_eq!(identify["d"]["token"], TOKEN);
    assert_eq!(identify["d"]["intents"], 513);
    assert_eq!(identify["d"]["shard"], json!([0, 1]));
    peer.ready(1, &gateway.url).await;

    // First beat after interval * jitter, carrying the last sequence received.
    let Inbound::Json(beat) = peer.recv().await else { panic!("expected a heartbeat") };
    let first = hello_at.elapsed();
    assert_eq!(beat, json!({"op": 1, "d": 1}));
    assert!(first <= INTERVAL + SLACK, "first heartbeat after {first:?}");
    peer.send(&json!({"op": 11})).await;
    peer.dispatch(2, "TYPING_START", json!({"channel_id": "1", "user_id": "2", "timestamp": 0})).await;

    for beat_number in 1..=3_u32 {
        let Inbound::Json(beat) = peer.recv().await else { panic!("expected a heartbeat") };
        assert_eq!(beat, json!({"op": 1, "d": 2}));
        let expected = first + INTERVAL * beat_number;
        assert!(
            hello_at.elapsed().abs_diff(expected) < SLACK,
            "beat {beat_number} at {:?}, expected {expected:?}",
            hello_at.elapsed()
        );
        peer.send(&json!({"op": 11})).await;
    }

    // Opcode 1 from the gateway asks for a heartbeat right away.
    peer.send(&json!({"op": 1, "d": null})).await;
    let asked_at = Instant::now();
    assert_eq!(peer.recv().await, Inbound::Json(json!({"op": 1, "d": 2})));
    assert!(asked_at.elapsed() < SLACK);
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn first_heartbeat_is_jittered_per_connection() {
    const SHARDS: u32 = 6;
    let gateway = Gateway::bind().await;
    let manager = manager_with(&gateway.url, &(0..SHARDS).collect::<Vec<_>>(), SHARDS, gate(SHARDS, 1000));
    manager.start(Vec::new()).unwrap();
    let _events = events(&manager);

    let mut offsets = Vec::new();
    let mut tasks = Vec::new();
    for _ in 0..SHARDS {
        let mut peer = gateway.accept().await;
        tasks.push(tokio::spawn(async move {
            let hello_at = Instant::now();
            peer.hello().await;
            peer.expect_op(2).await;
            let Inbound::Json(beat) = peer.recv().await else { panic!("expected a heartbeat") };
            assert_eq!(beat["op"], 1);
            hello_at.elapsed()
        }));
    }
    for task in tasks {
        offsets.push(task.await.unwrap());
    }
    assert!(offsets.iter().all(|offset| *offset <= INTERVAL + SLACK), "{offsets:?}");
    offsets.sort_unstable();
    offsets.dedup_by(|later, earlier| later.abs_diff(*earlier) < Duration::from_millis(1));
    assert!(offsets.len() > 1, "every shard sent its first heartbeat at the same offset: {offsets:?}");
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn missed_heartbeat_ack_is_a_zombie_and_resumes() {
    let gateway = Gateway::bind().await;
    let resume = Gateway::bind().await;
    let manager = manager(&gateway.url);
    manager.start(Vec::new()).unwrap();
    let mut events = events(&manager);

    let mut peer = ready_peer(&gateway, &resume.url).await;
    peer.dispatch(2, "TYPING_START", json!({"channel_id": "1", "user_id": "2", "timestamp": 0})).await;
    // Never acknowledge: one late ACK is tolerated with another beat, the second drops the connection.
    let Inbound::Json(beat) = peer.recv().await else { panic!("expected a heartbeat") };
    assert_eq!(beat["op"], 1);
    let unacked_at = Instant::now();
    let Inbound::Json(again) = peer.recv().await else { panic!("expected a second heartbeat") };
    assert_eq!(again["op"], 1);
    assert!(unacked_at.elapsed().abs_diff(INTERVAL) < SLACK, "second beat after {:?}", unacked_at.elapsed());
    let closed = peer.recv().await;
    assert_resumable_close(&closed);
    let zombie_after = INTERVAL * 2;
    assert!(unacked_at.elapsed().abs_diff(zombie_after) < SLACK, "zombie detected after {:?}", unacked_at.elapsed());

    let mut peer = expect_resume(&resume, 2).await;
    assert!(unacked_at.elapsed() < zombie_after + Duration::from_secs(1), "resume must not wait for a backoff");
    peer.dispatch(3, "RESUMED", json!({})).await;
    wait_status(&mut events, 0, ShardStatus::Resumed).await;
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn one_late_heartbeat_ack_keeps_the_connection() {
    let gateway = Gateway::bind().await;
    let resume = Gateway::bind().await;
    let manager = manager(&gateway.url);
    manager.start(Vec::new()).unwrap();

    let mut peer = ready_peer(&gateway, &resume.url).await;
    let Inbound::Json(beat) = peer.recv().await else { panic!("expected a heartbeat") };
    assert_eq!(beat["op"], 1);
    // The first ACK is lost; the one for the next beat arrives, so nothing reconnects.
    let Inbound::Json(again) = peer.recv().await else { panic!("expected a second heartbeat") };
    assert_eq!(again["op"], 1);
    peer.send(&json!({"op": 11})).await;
    let Inbound::Json(third) = peer.recv().await else { panic!("expected the connection to stay up") };
    assert_eq!(third["op"], 1);
    peer.send(&json!({"op": 11})).await;
    let Inbound::Json(fourth) = peer.recv().await else { panic!("expected the connection to stay up") };
    assert_eq!(fourth["op"], 1);
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn transport_drop_resumes_at_resume_gateway_url() {
    let gateway = Gateway::bind().await;
    let resume = Gateway::bind().await;
    let manager = manager(&gateway.url);
    manager.start(Vec::new()).unwrap();
    let mut events = events(&manager);

    let mut peer = ready_peer(&gateway, &resume.url).await;
    peer.dispatch(2, "TYPING_START", json!({"channel_id": "1", "user_id": "2", "timestamp": 0})).await;
    peer.dispatch(3, "TYPING_START", json!({"channel_id": "1", "user_id": "2", "timestamp": 0})).await;
    wait_status(&mut events, 0, ShardStatus::Ready).await;
    // No close frame: the TCP connection just goes away.
    drop(peer);

    let mut peer = expect_resume(&resume, 3).await;
    peer.dispatch(4, "RESUMED", json!({})).await;
    wait_status(&mut events, 0, ShardStatus::Resumed).await;
    // Resuming must not have spent a session start on the original gateway url.
    assert!(timeout(Duration::from_secs(1), gateway.listener.accept()).await.is_err());
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn invalid_session_resumable_resumes_after_wait() {
    let gateway = Gateway::bind().await;
    let resume = Gateway::bind().await;
    let manager = manager(&gateway.url);
    manager.start(Vec::new()).unwrap();
    let _events = events(&manager);

    let mut peer = ready_peer(&gateway, &resume.url).await;
    peer.send(&json!({"op": 9, "d": true})).await;
    let sent_at = Instant::now();
    assert_resumable_close(&peer.recv_skipping_heartbeats(true).await);
    let _peer = expect_resume(&resume, 1).await;
    let waited = sent_at.elapsed();
    assert!(waited >= Duration::from_secs(1) && waited <= Duration::from_secs(5) + SLACK, "resumed after {waited:?}");
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn invalid_session_not_resumable_reidentifies_after_wait() {
    let gateway = Gateway::bind().await;
    let resume = Gateway::bind().await;
    let manager = manager(&gateway.url);
    manager.start(Vec::new()).unwrap();
    let _events = events(&manager);

    let mut peer = ready_peer(&gateway, &resume.url).await;
    // Past the identify bucket's 5 seconds, so only the invalid session wait applies.
    sleep(Duration::from_secs(10)).await;
    peer.send(&json!({"op": 9, "d": false})).await;
    let sent_at = Instant::now();
    assert!(matches!(peer.recv_skipping_heartbeats(true).await, Inbound::Closed(_)));

    let mut peer = timeout(PATIENCE, gateway.accept()).await.expect("never reconnected");
    peer.hello().await;
    let identify = peer.expect_op(2).await;
    assert_eq!(identify["d"]["token"], TOKEN);
    let waited = sent_at.elapsed();
    assert!(
        waited >= Duration::from_secs(1) && waited <= Duration::from_secs(5) + SLACK,
        "identified after {waited:?}"
    );
    assert!(
        timeout(Duration::from_secs(1), resume.listener.accept()).await.is_err(),
        "an invalidated session must not be resumed"
    );
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn reconnect_opcode_resumes_immediately() {
    let gateway = Gateway::bind().await;
    let resume = Gateway::bind().await;
    let manager = manager(&gateway.url);
    manager.start(Vec::new()).unwrap();
    let _events = events(&manager);

    let mut peer = ready_peer(&gateway, &resume.url).await;
    peer.dispatch(2, "TYPING_START", json!({"channel_id": "1", "user_id": "2", "timestamp": 0})).await;
    peer.send(&json!({"op": 7, "d": null})).await;
    let sent_at = Instant::now();
    assert_resumable_close(&peer.recv_skipping_heartbeats(true).await);
    let _peer = expect_resume(&resume, 2).await;
    assert!(sent_at.elapsed() < SLACK, "opcode 7 reconnect waited {:?}", sent_at.elapsed());
    manager.shutdown().await;
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
enum Outcome {
    Resume,
    Identify,
    Fatal,
}

async fn outcome_of_close(code: u16) -> Outcome {
    let gateway = Gateway::bind().await;
    let resume = Gateway::bind().await;
    let manager = manager(&gateway.url);
    manager.start(Vec::new()).unwrap();
    let mut events = events(&manager);

    let mut peer = ready_peer(&gateway, &resume.url).await;
    wait_status(&mut events, 0, ShardStatus::Ready).await;
    peer.close(code).await;

    let outcome = timeout(PATIENCE, async {
        tokio::select! {
            peer = resume.accept() => {
                let mut peer = peer;
                peer.hello().await;
                assert_eq!(peer.expect_op(6).await["d"]["session_id"], "sess");
                Outcome::Resume
            }
            peer = gateway.accept() => {
                let mut peer = peer;
                peer.hello().await;
                peer.expect_op(2).await;
                Outcome::Identify
            }
            detail = wait_status(&mut events, 0, ShardStatus::Fatal) => {
                assert!(detail.is_some_and(|detail| detail.starts_with(&code.to_string())));
                // The shard task must have returned: its event stream ends, so nothing can retry.
                while let Some(event) = events.recv().await {
                    assert!(!matches!(event, ShardEvent::Status { status: ShardStatus::Reconnecting | ShardStatus::Connecting, .. }), "{event:?}");
                }
                Outcome::Fatal
            }
        }
    })
    .await
    .unwrap_or_else(|_| panic!("close {code} led nowhere"));
    manager.shutdown().await;
    outcome
}

#[tokio::test(start_paused = true)]
async fn close_codes_resume_reidentify_or_stop() {
    let table: &[(u16, Outcome)] = &[
        (4000, Outcome::Resume),
        (4001, Outcome::Resume),
        (4002, Outcome::Resume),
        (4003, Outcome::Resume),
        (4005, Outcome::Resume),
        (4008, Outcome::Resume),
        (4007, Outcome::Identify),
        (4009, Outcome::Identify),
        (1000, Outcome::Identify),
        (1001, Outcome::Identify),
        (4004, Outcome::Fatal),
        (4010, Outcome::Fatal),
        (4011, Outcome::Fatal),
        (4012, Outcome::Fatal),
        (4013, Outcome::Fatal),
        (4014, Outcome::Fatal),
    ];
    for &(code, expected) in table {
        assert_eq!(outcome_of_close(code).await, expected, "close code {code}");
    }
}

#[tokio::test(start_paused = true)]
async fn reconnect_backoff_is_bounded_and_jittered() {
    let gateway = Gateway::bind().await;
    let manager = manager(&gateway.url);
    manager.start(Vec::new()).unwrap();
    let _events = events(&manager);

    // Refuse every connection before the websocket handshake.
    let mut accepted = Vec::new();
    for _ in 0..16 {
        let (stream, _) = timeout(PATIENCE, gateway.listener.accept()).await.expect("shard stopped retrying").unwrap();
        accepted.push(Instant::now());
        drop(stream);
    }
    let gaps: Vec<Duration> = accepted.windows(2).map(|pair| pair[1] - pair[0]).collect();
    // Each failed connect adds a fixed 1 second on top of the backoff.
    let ceiling = Duration::from_secs(61) + SLACK;
    assert!(gaps.iter().all(|gap| *gap <= ceiling), "a gap exceeded the backoff cap: {gaps:?}");
    assert!(gaps.iter().all(|gap| *gap >= Duration::from_secs(1)), "{gaps:?}");
    let plateau = &gaps[gaps.len() - 6..];
    assert!(plateau.iter().all(|gap| *gap >= Duration::from_secs(31)), "backoff never grew: {gaps:?}");
    assert!(plateau.windows(2).any(|pair| pair[0].abs_diff(pair[1]) > SLACK), "backoff is not jittered: {gaps:?}");
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn flapping_connection_backs_off() {
    let gateway = Gateway::bind().await;
    let manager = manager(&gateway.url);
    manager.start(Vec::new()).unwrap();
    let _events = events(&manager);

    // Every connection reaches READY or RESUMED and is closed straight away.
    let started = Instant::now();
    for _ in 0..12 {
        let mut peer = timeout(PATIENCE, gateway.accept()).await.expect("shard stopped reconnecting");
        peer.hello().await;
        match peer.recv_skipping_heartbeats(true).await {
            Inbound::Json(frame) if frame["op"] == 2 => peer.ready(1, &gateway.url).await,
            Inbound::Json(frame) if frame["op"] == 6 => peer.dispatch(2, "RESUMED", json!({})).await,
            other => panic!("expected identify or resume, got {other:?}"),
        }
        peer.close(4000).await;
    }
    // Without backoff these reconnects all happen at the same instant.
    assert!(started.elapsed() >= Duration::from_secs(60), "12 flapping connections took only {:?}", started.elapsed());
    manager.shutdown().await;
}

#[tokio::test(start_paused = true)]
async fn identify_buckets_hold_when_hello_is_slow() {
    const SHARDS: u32 = 4;
    const MAX_CONCURRENCY: u32 = 2;
    let gateway = Gateway::bind().await;
    let manager = manager_with(&gateway.url, &(0..SHARDS).collect::<Vec<_>>(), SHARDS, gate(MAX_CONCURRENCY, 1000));
    manager.start(Vec::new()).unwrap();
    let _events = events(&manager);

    let (identify_sender, mut identifies) = mpsc::unbounded_channel::<(u32, Instant)>();
    let server = tokio::spawn(async move {
        let mut connection = 0_u32;
        loop {
            let mut peer = gateway.accept().await;
            let identify_sender = identify_sender.clone();
            // The first connections get a slow hello, so a gate taken before connecting would
            // let them identify right next to the next shard in their bucket.
            let delay = if connection < MAX_CONCURRENCY { Duration::from_millis(4500) } else { Duration::ZERO };
            connection += 1;
            tokio::spawn(async move {
                sleep(delay).await;
                peer.hello().await;
                let identify = peer.expect_op(2).await;
                let shard = u32::try_from(identify["d"]["shard"][0].as_u64().unwrap()).unwrap();
                let _ = identify_sender.send((shard, Instant::now()));
                // Force a fresh identify to keep the storm going.
                peer.close(4009).await;
            });
        }
    });

    let mut by_bucket: HashMap<u32, Vec<Instant>> = HashMap::new();
    for _ in 0..16 {
        let (shard, at) = timeout(PATIENCE, identifies.recv()).await.expect("identify storm stalled").unwrap();
        by_bucket.entry(shard % MAX_CONCURRENCY).or_default().push(at);
    }
    server.abort();
    for (bucket, mut times) in by_bucket {
        times.sort_unstable();
        for pair in times.windows(2) {
            let gap = pair[1] - pair[0];
            assert!(
                gap + Duration::from_millis(1) >= Duration::from_secs(5),
                "bucket {bucket} identified twice within {gap:?}"
            );
        }
    }
    manager.shutdown().await;
}

fn count_commands(frames: &[(Instant, Value)]) -> usize {
    frames.iter().filter(|(_, frame)| frame["op"] == 3).count()
}

/// Reads frames, acknowledging heartbeats, until `command_count` op 3 frames arrived or the
/// client stops sending them for good.
async fn collect_commands(peer: &mut Peer, command_count: usize) -> Vec<(Instant, Value)> {
    let mut frames = Vec::new();
    let _ = timeout(PATIENCE, async {
        while count_commands(&frames) < command_count {
            let Inbound::Json(frame) = peer.recv().await else { return };
            if frame["op"] == 1 {
                peer.send(&json!({"op": 11})).await;
            }
            frames.push((Instant::now(), frame));
        }
    })
    .await;
    frames
}

fn assert_within_send_limit(frames: &[(Instant, Value)]) {
    for (index, (start, _)) in frames.iter().enumerate() {
        let in_window = frames[index..]
            .iter()
            .take_while(|(received_at, _)| *received_at < *start + Duration::from_secs(60))
            .count();
        assert!(in_window <= 120, "{in_window} frames within 60s of frame {index}");
    }
}

#[tokio::test(start_paused = true)]
async fn send_limit_holds_across_reconnects() {
    const COMMANDS: usize = 300;
    let gateway = Gateway::bind().await;
    let resume = Gateway::bind().await;
    let manager = manager(&gateway.url);
    manager.start(Vec::new()).unwrap();
    let _events = events(&manager);

    let mut first = ready_peer(&gateway, &resume.url).await;
    for n in 0..COMMANDS {
        manager.send(0, json!({"op": 3, "d": {"n": n}}).to_string()).unwrap();
    }
    // Take part of the burst, then make the shard reconnect with the rest still queued.
    let mut frames_first = Vec::new();
    while count_commands(&frames_first) < 40 {
        let Inbound::Json(frame) = first.recv().await else { panic!("client closed early") };
        frames_first.push((Instant::now(), frame));
    }
    first.send(&json!({"op": 7, "d": null})).await;
    while let Inbound::Json(frame) = first.recv().await {
        frames_first.push((Instant::now(), frame));
    }

    let mut second = expect_resume(&resume, 1).await;
    second.dispatch(2, "RESUMED", json!({})).await;
    let remaining = COMMANDS - count_commands(&frames_first);
    let frames_second = collect_commands(&mut second, remaining).await;

    assert_within_send_limit(&frames_first);
    assert_within_send_limit(&frames_second);
    let sent = |frames: &[(Instant, Value)]| -> Vec<u64> {
        frames
            .iter()
            .filter(|(_, frame)| frame["op"] == 3)
            .map(|(_, frame)| frame["d"]["n"].as_u64().unwrap())
            .collect()
    };
    let mut delivered = sent(&frames_first);
    let resumed = sent(&frames_second);
    assert!(!resumed.is_empty(), "commands queued at the reconnect were dropped");
    delivered.extend(resumed);
    let expected: Vec<u64> = (0..COMMANDS as u64).collect();
    assert_eq!(delivered, expected, "commands lost, duplicated or reordered across the reconnect");
    manager.shutdown().await;
}

/// Accepts and drops every connection, keeping the shards in their reconnect backoff.
fn refuse_all(gateway: Gateway) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let (stream, _) = gateway.listener.accept().await.unwrap();
            drop(stream);
        }
    })
}

#[tokio::test(start_paused = true)]
async fn shutdown_during_backoff_is_prompt_and_leaks_no_tasks() {
    const SHARDS: u32 = 3;
    let metrics = tokio::runtime::Handle::current().metrics();
    let baseline = metrics.num_alive_tasks();
    let gateway = Gateway::bind().await;
    let manager = manager_with(&gateway.url, &(0..SHARDS).collect::<Vec<_>>(), SHARDS, gate(SHARDS, 1000));
    let server = refuse_all(gateway);
    manager.start(Vec::new()).unwrap();
    let mut events = events(&manager);
    // Long enough for several failures, so every shard sits in a long backoff.
    sleep(Duration::from_secs(300)).await;
    server.abort();
    let _ = server.await;

    let started = Instant::now();
    manager.shutdown().await;
    assert!(started.elapsed() < Duration::from_secs(1), "shutdown took {:?}", started.elapsed());
    let mut stopped = Vec::new();
    while let Some(event) = events.recv().await {
        if let ShardEvent::Status { shard_id, status: ShardStatus::Stopped, .. } = event {
            stopped.push(shard_id);
        }
    }
    stopped.sort_unstable();
    assert_eq!(stopped, (0..SHARDS).collect::<Vec<_>>(), "every shard must stop cleanly, not be aborted");
    drop(manager);
    sleep(Duration::from_millis(1)).await;
    assert_eq!(metrics.num_alive_tasks(), baseline, "tasks left behind after shutdown");
}

#[tokio::test(start_paused = true)]
async fn shutdown_while_waiting_for_hello_is_prompt() {
    let gateway = Gateway::bind().await;
    let manager = manager(&gateway.url);
    manager.start(Vec::new()).unwrap();
    let mut events = events(&manager);
    // Complete the websocket handshake but never send HELLO.
    let _silent = gateway.accept().await;
    wait_status(&mut events, 0, ShardStatus::Connecting).await;
    sleep(Duration::from_secs(1)).await;

    let started = Instant::now();
    manager.shutdown().await;
    assert!(started.elapsed() < Duration::from_secs(1), "shutdown took {:?}", started.elapsed());
    wait_status(&mut events, 0, ShardStatus::Stopped).await;
}

#[tokio::test(start_paused = true)]
async fn freeze_during_backoff_keeps_the_session() {
    let gateway = Gateway::bind().await;
    let resume = Gateway::bind().await;
    let manager = manager(&gateway.url);
    manager.start(Vec::new()).unwrap();
    let mut events = events(&manager);

    let mut peer = ready_peer(&gateway, &resume.url).await;
    peer.dispatch(2, "TYPING_START", json!({"channel_id": "1", "user_id": "2", "timestamp": 0})).await;
    wait_status(&mut events, 0, ShardStatus::Ready).await;
    drop(peer);
    let server = refuse_all(resume);
    sleep(Duration::from_secs(120)).await;

    let sessions = timeout(Duration::from_secs(1), manager.freeze()).await.expect("freeze waited for the backoff");
    server.abort();
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].session_id, "sess");
    assert_eq!(sessions[0].sequence, 2);
    wait_status(&mut events, 0, ShardStatus::Frozen).await;
}

#[tokio::test(start_paused = true)]
async fn identify_refusal_waits_and_still_shuts_down() {
    let gateway = Gateway::bind().await;
    // One session start left: the first identify spends it, the next must be refused.
    let manager = manager_with(&gateway.url, &[0], 1, gate(1, 1));
    manager.start(Vec::new()).unwrap();
    let mut events = events(&manager);

    let mut peer = ready_peer(&gateway, &gateway.url).await;
    peer.close(4009).await;
    // Later connections get a HELLO but must never see an IDENTIFY.
    let server = tokio::spawn(async move {
        let mut held = Vec::new();
        loop {
            let mut peer = gateway.accept().await;
            peer.hello().await;
            held.push(peer);
        }
    });
    let detail = loop {
        if let Some(detail) = wait_status(&mut events, 0, ShardStatus::IdentifyRefused).await {
            break detail;
        }
    };
    assert!(detail.contains("session starts"), "{detail}");
    sleep(Duration::from_secs(60)).await;
    server.abort();

    let started = Instant::now();
    manager.shutdown().await;
    assert!(started.elapsed() < Duration::from_secs(1), "shutdown took {:?}", started.elapsed());
    wait_status(&mut events, 0, ShardStatus::Stopped).await;
}

#[tokio::test(start_paused = true)]
async fn refused_identify_asks_again_within_a_minute_not_at_the_daily_reset() {
    let gateway = Gateway::bind().await;
    // The gate's day resets in an hour; a refused shard must still come back long before that.
    let manager = manager_with(&gateway.url, &[0], 1, gate(1, 1));
    manager.start(Vec::new()).unwrap();
    let mut events = events(&manager);

    let mut peer = ready_peer(&gateway, &gateway.url).await;
    peer.close(4009).await;
    let (dialed, mut dials) = mpsc::unbounded_channel();
    let server = tokio::spawn(async move {
        let mut held = Vec::new();
        loop {
            let mut peer = gateway.accept().await;
            let _ = dialed.send(Instant::now());
            peer.hello().await;
            held.push(peer);
        }
    });
    loop {
        if wait_status(&mut events, 0, ShardStatus::IdentifyRefused).await.is_some() {
            break;
        }
    }
    let refused_at = Instant::now();
    let mut again = None;
    while let Ok(Some(at)) = timeout(Duration::from_secs(300), dials.recv()).await {
        if at > refused_at {
            again = Some(at - refused_at);
            break;
        }
    }
    let again = again.expect("the refused shard never dialed again");
    assert!(again <= Duration::from_secs(90), "asked again after {again:?}");
    server.abort();
    manager.shutdown().await;
}
