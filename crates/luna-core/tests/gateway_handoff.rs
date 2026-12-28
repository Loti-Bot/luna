//! Drives real shards against a local gateway: identify, dispatch, freeze, then resume the
//! frozen session from a second manager, as a rolling restart does.

use std::sync::Arc;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use luna_core::cache::{Cache, CachePolicy};
use luna_core::gateway::inflate::Compression;
use luna_core::gateway::{LocalIdentifyGate, ManagerConfig, SessionStartLimit, ShardEvent, ShardManager};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

async fn next_json(ws: &mut tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>) -> Value {
    loop {
        match ws.next().await.expect("client closed").expect("read") {
            Message::Text(text) => return serde_json::from_str(&text).unwrap(),
            Message::Close(_) => panic!("client closed"),
            _ => {}
        }
    }
}

fn config(url: &str) -> ManagerConfig {
    ManagerConfig {
        token: "test-token".into(),
        intents: 513,
        shard_ids: vec![0],
        shard_count: 1,
        gateway_url: url.into(),
        large_threshold: 250,
        presence: None,
        compression: Compression::None,
        max_message_size: 1 << 20,
        event_buffer: 64,
    }
}

fn gate() -> Arc<LocalIdentifyGate> {
    Arc::new(LocalIdentifyGate::new(
        SessionStartLimit { total: 1000, remaining: 1000, reset_after: Duration::from_secs(60), max_concurrency: 1 },
        0,
    ))
}

async fn dispatches(manager: &ShardManager, count: usize) -> Vec<(String, u64)> {
    let mut received = Vec::new();
    while received.len() < count {
        let batch = tokio::time::timeout(Duration::from_secs(5), manager.recv_batch(16)).await.expect("events");
        for event in batch {
            if let ShardEvent::Dispatch { name, seq, .. } = event {
                received.push((name.into(), seq));
            }
        }
    }

    received
}

#[tokio::test]
async fn identify_freeze_and_resume_elsewhere() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let (seen_tx, mut seen) = mpsc::unbounded_channel::<Value>();
    let resume_url = url.clone();

    tokio::spawn(async move {
        // First connection: identify and two dispatches.
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        ws.send(Message::Text(json!({"op": 10, "d": {"heartbeat_interval": 45000}}).to_string().into())).await.unwrap();
        let identify = next_json(&mut ws).await;
        seen_tx.send(identify).unwrap();
        let ready = json!({"op": 0, "s": 1, "t": "READY", "d": {
            "session_id": "abc", "resume_gateway_url": resume_url,
            "user": {"id": "42", "username": "luna", "discriminator": "0"}, "guilds": []
        }});
        ws.send(Message::Text(ready.to_string().into())).await.unwrap();
        let message = json!({"op": 0, "s": 2, "t": "MESSAGE_CREATE", "d": {
            "id": "7", "channel_id": "9", "author": {"id": "5", "username": "u"}, "content": "hi"
        }});
        ws.send(Message::Text(message.to_string().into())).await.unwrap();
        // The client freezes; it must close with a resumable code, never 1000/1001.
        if let Some(Ok(Message::Close(Some(frame)))) = ws.next().await {
            seen_tx.send(json!({"close": u16::from(frame.code)})).unwrap();
        }
        drop(ws);

        // Second connection, from the new manager: must resume, not identify.
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        ws.send(Message::Text(json!({"op": 10, "d": {"heartbeat_interval": 45000}}).to_string().into())).await.unwrap();
        let resume = next_json(&mut ws).await;
        seen_tx.send(resume).unwrap();
        let replay = json!({"op": 0, "s": 3, "t": "MESSAGE_CREATE", "d": {
            "id": "8", "channel_id": "9", "author": {"id": "5", "username": "u"}, "content": "missed"
        }});
        ws.send(Message::Text(replay.to_string().into())).await.unwrap();
        ws.send(Message::Text(json!({"op": 0, "s": 4, "t": "RESUMED", "d": {}}).to_string().into())).await.unwrap();
        tokio::time::sleep(Duration::from_secs(2)).await;
    });

    let cache = Arc::new(Cache::new(CachePolicy::default()));
    let first = ShardManager::new(config(&url), gate(), Some(Arc::clone(&cache))).unwrap();
    first.start(Vec::new()).unwrap();
    let events = dispatches(&first, 2).await;
    assert_eq!(events, vec![("READY".into(), 1), ("MESSAGE_CREATE".into(), 2)]);

    let identify = seen.recv().await.unwrap();
    assert_eq!(identify["op"], 2);
    assert_eq!(identify["d"]["token"], "test-token");
    assert_eq!(identify["d"]["shard"], json!([0, 1]));
    assert_eq!(cache.current_user().unwrap().id, 42);
    assert!(cache.messages.peek(&7).is_some());

    let sessions = first.freeze().await;
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].session_id, "abc");
    assert_eq!(sessions[0].sequence, 2);
    let close = seen.recv().await.unwrap();
    let code = close["close"].as_u64().unwrap();
    assert!(code != 1000 && code != 1001, "freeze must keep the session resumable, closed with {code}");

    let second = ShardManager::new(config(&url), gate(), Some(Arc::clone(&cache))).unwrap();
    second.start(sessions).unwrap();
    let resume = seen.recv().await.unwrap();
    assert_eq!(resume["op"], 6);
    assert_eq!(resume["d"]["session_id"], "abc");
    assert_eq!(resume["d"]["seq"], 2);
    let replayed = dispatches(&second, 2).await;
    assert_eq!(replayed, vec![("MESSAGE_CREATE".into(), 3), ("RESUMED".into(), 4)]);
    second.shutdown().await;
}

#[tokio::test]
async fn filtered_events_still_update_cache_and_sequence() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let resume_url = url.clone();
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        ws.send(Message::Text(json!({"op": 10, "d": {"heartbeat_interval": 45000}}).to_string().into())).await.unwrap();
        let _identify = next_json(&mut ws).await;
        for (sequence, name, data) in [
            (
                1,
                "READY",
                json!({"session_id": "s", "resume_gateway_url": resume_url, "user": {"id": "1", "username": "b"}}),
            ),
            (2, "GUILD_CREATE", json!({"id": "100", "name": "g", "owner_id": "1"})),
            (3, "TYPING_START", json!({"channel_id": "1", "user_id": "2", "timestamp": 0})),
        ] {
            ws.send(Message::Text(json!({"op": 0, "s": sequence, "t": name, "d": data}).to_string().into()))
                .await
                .unwrap();
        }
        tokio::time::sleep(Duration::from_secs(3)).await;
    });

    let cache = Arc::new(Cache::new(CachePolicy::default()));
    let manager = ShardManager::new(config(&url), gate(), Some(Arc::clone(&cache))).unwrap();
    manager.set_event_names(Some(["TYPING_START".into()].into_iter().collect()));
    manager.start(Vec::new()).unwrap();
    let events = dispatches(&manager, 1).await;
    assert_eq!(events, vec![("TYPING_START".into(), 3)]);
    assert!(cache.guilds.peek(&100).is_some(), "GUILD_CREATE was not forwarded but still cached");
    let sessions = manager.freeze().await;
    assert_eq!(sessions[0].sequence, 3);
}
