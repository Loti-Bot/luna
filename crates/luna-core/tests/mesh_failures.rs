//! Mesh behaviour when peers misbehave. Traffic goes through a proxy that can hold back bytes while keeping both
//! sockets open, which is what a lost host or a partition looks like to the two ends.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use luna_core::mesh::{Mesh, MeshConfig, MeshError};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;

const SECRET: &[u8] = b"a shared test secret";
const PING: Duration = Duration::from_millis(100);
const IDLE: Duration = Duration::from_millis(500);

fn config(id: u32) -> MeshConfig {
    MeshConfig { ping_every: PING, idle_limit: IDLE, ..MeshConfig::new(id, SECRET.to_vec()) }
}

async fn node(id: u32) -> Arc<Mesh> {
    Arc::new(Mesh::bind(config(id)).await.unwrap())
}

/// Answers every request with `"<body>@<cluster>"` and counts plain messages.
fn serve(node: &Arc<Mesh>) -> JoinHandle<Vec<Bytes>> {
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
                    messages.push(inbound.body);
                    continue;
                };
                let body = String::from_utf8_lossy(&inbound.body);
                replier.send(Ok(Bytes::from(format!("{body}@{}", node.cluster_id())))).await;
            }
        }
    })
}

/// While `open` is false every byte is held back but no socket is closed.
struct Proxy {
    addr: SocketAddr,
    open: watch::Sender<bool>,
}

impl Proxy {
    async fn start(target: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let open = watch::Sender::new(true);
        let gate = open.subscribe();
        tokio::spawn(async move {
            while let Ok((inbound, _)) = listener.accept().await {
                let Ok(outbound) = TcpStream::connect(target).await else { continue };
                let (inbound_read, inbound_write) = inbound.into_split();
                let (outbound_read, outbound_write) = outbound.into_split();
                tokio::spawn(pump(inbound_read, outbound_write, gate.clone()));
                tokio::spawn(pump(outbound_read, inbound_write, gate.clone()));
            }
        });
        Self { addr, open }
    }

    fn partition(&self) {
        self.open.send_replace(false);
    }

    fn heal(&self) {
        self.open.send_replace(true);
    }
}

async fn pump(
    mut from: tokio::net::tcp::OwnedReadHalf,
    mut to: tokio::net::tcp::OwnedWriteHalf,
    mut gate: watch::Receiver<bool>,
) {
    let mut chunk = vec![0u8; 64 * 1024];
    loop {
        if gate.wait_for(|open| *open).await.is_err() {
            return;
        }
        let read_count = match from.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(read_count) => read_count,
        };
        // A chunk read just before the partition is held until it heals, like TCP would.
        if gate.wait_for(|open| *open).await.is_err() || to.write_all(&chunk[..read_count]).await.is_err() {
            break;
        }
    }
    let _ = to.shutdown().await;
}

fn table(entries: &[(u32, SocketAddr)]) -> HashMap<u32, String> {
    entries.iter().map(|(id, addr)| (*id, addr.to_string())).collect()
}

#[tokio::test]
async fn a_peer_that_vanishes_without_closing_fails_pending_requests_after_idle_limit() {
    let (a, b) = (node(0).await, node(1).await);
    let _server_b = serve(&b);
    let proxy = Proxy::start(b.local_addr()).await;
    a.set_peers(table(&[(1, proxy.addr)]));
    assert_eq!(&a.request(1, "x", b"hi", Duration::from_secs(5)).await.unwrap()[..], b"hi@1");

    proxy.partition();
    let started = Instant::now();
    // The request's own timeout is far away; the idle limit must fail it long before.
    let error = a.request(1, "x", b"lost", Duration::from_secs(30)).await.unwrap_err();
    assert!(matches!(error, MeshError::LinkClosed(1)), "{error:?}");
    let waited = started.elapsed();
    assert!(waited >= IDLE / 2 && waited < IDLE * 6, "failed after {waited:?}");
}

#[tokio::test]
async fn a_partition_that_heals_is_redialed() {
    let (a, b) = (node(0).await, node(1).await);
    let (_server_a, _server_b) = (serve(&a), serve(&b));
    let to_b = Proxy::start(b.local_addr()).await;
    let to_a = Proxy::start(a.local_addr()).await;
    a.set_peers(table(&[(1, to_b.addr)]));
    b.set_peers(table(&[(0, to_a.addr)]));
    let timeout = Duration::from_secs(5);
    assert_eq!(&a.request(1, "x", b"before", timeout).await.unwrap()[..], b"before@1");
    assert_eq!(&b.request(0, "x", b"before", timeout).await.unwrap()[..], b"before@0");

    to_b.partition();
    to_a.partition();
    // Requests during the partition fail within their own deadline instead of hanging.
    for _ in 0..3 {
        assert!(a.request(1, "x", b"during", Duration::from_millis(300)).await.is_err());
        assert!(b.request(0, "x", b"during", Duration::from_millis(300)).await.is_err());
    }
    // Long enough for both sides to give up on the old links.
    tokio::time::sleep(IDLE * 2).await;

    to_b.heal();
    to_a.heal();
    let deadline = Instant::now() + Duration::from_secs(10);
    for (from, to, expected) in [(&a, 1, &b"after@1"[..]), (&b, 0, &b"after@0"[..])] {
        loop {
            match from.request(to, "x", b"after", Duration::from_secs(2)).await {
                Ok(reply) => {
                    assert_eq!(&reply[..], expected);
                    break;
                }
                Err(error) => assert!(Instant::now() < deadline, "never recovered: {error:?}"),
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

#[tokio::test]
async fn a_slow_peer_pushes_back_without_losing_messages_or_stalling_others() {
    let mut slow_config = config(1);
    slow_config.inbound_buffer = 4;
    slow_config.link_buffer = 4;
    let slow = Arc::new(Mesh::bind(slow_config).await.unwrap());
    let mut sender_config = config(0);
    sender_config.link_buffer = 4;
    let a = Arc::new(Mesh::bind(sender_config).await.unwrap());
    let fast = node(2).await;
    let _fast_server = serve(&fast);
    a.set_peers(table(&[(1, slow.local_addr()), (2, fast.local_addr())]));

    // The slow peer reads nothing until told to; a's sends must start waiting.
    let body = vec![7u8; 1024 * 1024];
    let mut sent_count = 0u32;
    // The first send that is still waiting after 300ms stays pending until the peer reads.
    let (blocked_index, mut pending_send) = loop {
        assert!(sent_count < 400, "sends never pushed back");
        let mut frame = sent_count.to_le_bytes().to_vec();
        frame.extend_from_slice(&body);
        let mut task = {
            let a = Arc::clone(&a);
            tokio::spawn(async move { a.send(1, "bulk", &frame).await })
        };
        match tokio::time::timeout(Duration::from_millis(300), &mut task).await {
            Ok(sent) => {
                sent.unwrap().unwrap();
                sent_count += 1;
            }
            Err(_) => break (sent_count, task),
        }
    };

    // Other peers are unaffected, and backpressure is not mistaken for a dead link.
    tokio::time::sleep(IDLE * 2).await;
    assert_eq!(&a.request(2, "x", b"ok", Duration::from_secs(2)).await.unwrap()[..], b"ok@2");
    assert!(!pending_send.is_finished(), "the send should still be waiting for the slow peer");

    let drain = serve(&slow);
    tokio::time::timeout(Duration::from_secs(20), &mut pending_send).await.unwrap().unwrap().unwrap();
    // Everything arrives, in order: the last frame proves the earlier ones were not dropped.
    assert_eq!(&a.request(1, "x", b"sync", Duration::from_secs(10)).await.unwrap()[..], b"sync@1");
    slow.close();
    let received = drain.await.unwrap();
    let order: Vec<u32> = received.iter().map(|body| u32::from_le_bytes(body[..4].try_into().unwrap())).collect();
    assert_eq!(order, (0..=blocked_index).collect::<Vec<_>>());
}

#[tokio::test]
async fn a_restarted_peer_is_reached_at_its_new_address_and_the_old_one_is_not_used() {
    let a = node(0).await;
    let (old, new) = (node(1).await, node(1).await);
    let (_old_server, _new_server) = (serve(&old), serve(&new));
    let timeout = Duration::from_secs(5);
    let (to_old, to_new) = (Proxy::start(old.local_addr()).await, Proxy::start(new.local_addr()).await);
    a.set_peers(table(&[(1, to_old.addr)]));
    assert_eq!(&a.request(1, "x", b"one", timeout).await.unwrap()[..], b"one@1");

    // The supervisor moves cluster 1 while the old process is still alive, as in a
    // rolling restart or after its host was declared lost.
    a.set_peers(table(&[(1, to_new.addr)]));
    to_old.partition();
    for index in 0..20 {
        let body = format!("n{index}");
        assert_eq!(a.request(1, "x", body.as_bytes(), timeout).await.unwrap(), Bytes::from(format!("{body}@1")));
    }
    old.close();
    assert_eq!(&a.request(1, "x", b"two", timeout).await.unwrap()[..], b"two@1");
}

#[tokio::test]
async fn a_peer_restarted_on_the_same_port_is_redialed() {
    let a = node(0).await;
    let _server_a = serve(&a);
    let first = node(1).await;
    let addr = first.local_addr();
    let _first_server = serve(&first);
    a.set_peers(table(&[(1, addr)]));
    let timeout = Duration::from_secs(2);
    assert_eq!(&a.request(1, "x", b"one", timeout).await.unwrap()[..], b"one@1");

    first.close();
    drop(first);
    let mut config = config(1);
    config.ports = (addr.port(), addr.port());
    let second = {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match Mesh::bind(config.clone()).await {
                Ok(mesh) => break Arc::new(mesh),
                Err(error) => assert!(Instant::now() < deadline, "port never freed: {error:?}"),
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let _second_server = serve(&second);
    // At most a request or two see the old link close; none waits for its full timeout.
    let mut failure_count = 0;
    loop {
        let started = Instant::now();
        match a.request(1, "x", b"two", timeout).await {
            Ok(reply) => {
                assert_eq!(&reply[..], b"two@1");
                break;
            }
            Err(error) => {
                assert!(started.elapsed() < timeout, "a request hung until its timeout: {error:?}");
                failure_count += 1;
                assert!(failure_count < 5, "never reached the restarted peer: {error:?}");
                tokio::time::sleep(Duration::from_millis(600)).await;
            }
        }
    }
}

#[tokio::test]
async fn rejects_an_idle_limit_not_longer_than_the_ping_interval() {
    let mesh_config = MeshConfig {
        ping_every: Duration::from_secs(1),
        idle_limit: Duration::from_secs(1),
        ..MeshConfig::new(0, SECRET.to_vec())
    };
    assert!(matches!(Mesh::bind(mesh_config).await, Err(MeshError::Config(_))));
}
