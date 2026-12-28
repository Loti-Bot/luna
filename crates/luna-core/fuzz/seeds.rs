//! Regenerates `seeds/<target>/` from the real encoders: `cargo run --release --bin seeds`.

use std::path::Path;
use std::pin::Pin;
use std::task::{Context, Poll};

use flate2::{Compress, FlushCompress};
use luna_core::cache::{Cache, CachePolicy};
use luna_core::gateway::SessionState;
use luna_core::mesh::fuzzing::{Kind, accept, dial, encode};
use luna_core::snapshot::{self, SnapshotData, SnapshotKey};
use serde_json::json;
use serde_json::value::RawValue;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use zstd::stream::raw::{Encoder, InBuffer, Operation, OutBuffer};

fn write(target: &str, name: &str, bytes: &[u8]) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("seeds").join(target);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join(name), bytes).unwrap();
}

fn gateway_messages() -> Vec<Vec<u8>> {
    [
        json!({"op": 10, "d": {"heartbeat_interval": 41250}}),
        json!({"op": 11}),
        json!({"op": 0, "t": "READY", "s": 1, "d": {"user": {"id": "1", "username": "luna", "bot": true}}}),
        json!({"op": 0, "t": "GUILD_CREATE", "s": 2, "d": guild()}),
    ]
    .iter()
    .map(|message| serde_json::to_vec(message).unwrap())
    .collect()
}

fn guild() -> serde_json::Value {
    json!({
        "id": "81384788765712384", "name": "Discord API", "owner_id": "53905483156684800",
        "icon": "a_0123456789abcdef0123456789abcdef", "member_count": 3, "features": ["COMMUNITY"],
        "channels": [{"id": "81384788765712384", "type": 0, "name": "general", "position": 0,
            "permission_overwrites": [{"id": "81384788765712384", "type": 0, "allow": "0", "deny": "1024"}]}],
        "roles": [{"id": "81384788765712384", "name": "@everyone", "permissions": "104324673", "color": 0}],
        "emojis": [{"id": "41771983429993937", "name": "luna", "roles": ["81384788765712384"]}],
        "members": [{"user": {"id": "53905483156684800", "username": "a", "discriminator": "0001",
            "avatar": "0123456789abcdef0123456789abcdef"}, "roles": [], "joined_at": "2015-04-26T06:26:56.936000+00:00"}],
        "voice_states": [{"user_id": "53905483156684800", "channel_id": "81384788765712384", "session_id": "s"}]
    })
}

fn zlib(messages: &[Vec<u8>]) -> Vec<u8> {
    let mut compressor = Compress::new(flate2::Compression::default(), true);
    let mut compressed = Vec::new();

    for message in messages {
        compressed.reserve(message.len() + 64);
        compressor.compress_vec(message, &mut compressed, FlushCompress::Sync).unwrap();
    }

    compressed
}

fn zstd_stream(messages: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let mut encoder = Encoder::new(3).unwrap();
    encoder.set_parameter(zstd::zstd_safe::CParameter::WindowLog(16)).unwrap();

    messages
        .iter()
        .map(|message| {
            let mut compressed = vec![0u8; zstd::zstd_safe::compress_bound(message.len()) + 64];
            let mut input = InBuffer::around(message);
            let mut output = OutBuffer::around(&mut compressed[..]);

            while input.pos() < message.len() {
                encoder.run(&mut input, &mut output).unwrap();
            }
            while encoder.flush(&mut output).unwrap() > 0 {}

            let compressed_len = output.pos();
            compressed.truncate(compressed_len);
            compressed
        })
        .collect()
}

/// Records what the wrapped stream reads, to capture a real handshake transcript.
struct Tap<S> {
    inner: S,
    seen: Vec<u8>,
}

impl<S: AsyncRead + Unpin> AsyncRead for Tap<S> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let poll = Pin::new(&mut self.inner).poll_read(cx, buf);
        self.seen.extend_from_slice(&buf.filled()[before..]);
        poll
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Tap<S> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

async fn handshake_transcripts() -> (Vec<u8>, Vec<u8>) {
    let (dialer_end, listener_end) = tokio::io::duplex(4096);
    let mut dialer = Tap { inner: dialer_end, seen: Vec::new() };
    let mut listener = Tap { inner: listener_end, seen: Vec::new() };
    let secret = b"fuzzing-cluster-secret";

    let (dialed, accepted) = tokio::join!(dial(&mut dialer, secret, 1, 2), accept(&mut listener, secret, 2));
    dialed.unwrap();
    accepted.unwrap();

    // What the listener read is the dialer's side of the wire, and the other way round.
    (listener.seen, dialer.seen)
}

fn snapshot_data() -> SnapshotData {
    let cache = Cache::new(CachePolicy::default());
    let raw = |body: serde_json::Value| RawValue::from_string(body.to_string()).unwrap();

    cache.apply("GUILD_CREATE", &raw(guild()));
    cache.apply(
        "MESSAGE_CREATE",
        &raw(json!({"id": "9", "channel_id": "81384788765712384", "guild_id": "81384788765712384",
        "author": {"id": "53905483156684800", "username": "a"}, "content": "hi", "embeds": [], "attachments": []})),
    );

    let session = SessionState {
        shard_id: 0,
        shard_count: 1,
        session_id: "abc".into(),
        resume_url: "wss://gateway".into(),
        sequence: 42,
    };

    SnapshotData::new(1, vec![session], cache.dump())
}

fn main() {
    let messages = gateway_messages();

    // [limit selector 12 => 1 MiB, chunk 255 => 256-byte frames, stream]
    let mut seed = vec![12, 255];
    seed.extend(zlib(&messages));
    write("inflate_zlib", "gateway", &seed);

    let mut seed = vec![12, 7];
    seed.extend(zlib(&messages[..2]));
    write("inflate_zlib", "hello_small_frames", &seed);

    // The zstd decoder streams, so any chunking of a valid stream stays valid.
    let mut seed = vec![12, 255];
    seed.extend(zstd_stream(&messages).concat());
    write("inflate_zstd", "gateway", &seed);

    let mut seed = vec![12, 15];
    seed.extend(zstd_stream(&messages[..2]).concat());
    write("inflate_zstd", "hello_small_frames", &seed);

    for code in [1000u16, 1001, 4000, 4004, 4009, 4014] {
        write("close_code", &code.to_string(), &code.to_be_bytes());
    }

    for (selector, name, body) in [
        (2u8, "guild_create", guild()),
        (0, "ready", json!({"user": {"id": "1", "username": "luna", "bot": true, "discriminator": "0"}})),
        (
            15,
            "message_create",
            json!({"id": "9", "channel_id": "2", "guild_id": "3", "author": {"id": "4"},
            "member": {"roles": ["5"], "joined_at": "2020-01-01T00:00:00Z"}, "content": "x", "edited_timestamp": null}),
        ),
        (18, "message_delete_bulk", json!({"ids": ["1", "2", 3], "channel_id": "2"})),
        (
            19,
            "voice_state_update",
            json!({"guild_id": "1", "channel_id": "2", "user_id": "3", "session_id": "s",
            "member": {"user": {"id": "3"}, "roles": []}}),
        ),
        (14, "members_chunk", json!({"guild_id": "1", "members": [{"user": {"id": "2"}, "roles": ["3"]}]})),
    ] {
        let mut seed = vec![selector];
        seed.extend(serde_json::to_vec(&body).unwrap());
        write("cache_wire", name, &seed);
    }

    let mut frames = vec![12];
    frames.extend_from_slice(&encode(Kind::Request, 1, "guild_count", b"\x01\x02", 1 << 16).unwrap());
    frames.extend_from_slice(&encode(Kind::Reply, 1, "", b"42", 1 << 16).unwrap());
    frames.extend_from_slice(&encode(Kind::Ping, 0, "", b"", 1 << 16).unwrap());
    write("mesh_frame", "request_reply_ping", &frames);

    let mut failure = vec![12];
    failure.extend_from_slice(&encode(Kind::Failure, 7, "", b"handler raised", 1 << 16).unwrap());
    write("mesh_frame", "failure", &failure);

    let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
    let (from_dialer, from_listener) = runtime.block_on(handshake_transcripts());
    write("mesh_handshake", "from_dialer", &[&[0], &from_dialer[..]].concat());
    write("mesh_handshake", "from_listener", &[&[1], &from_listener[..]].concat());

    let data = snapshot_data();
    let key = SnapshotKey::new(&[7; 32]).unwrap();
    let unsigned = snapshot::encode(&data, None).unwrap();
    write("snapshot", "unsigned", &[&[0], &unsigned[..]].concat());
    write("snapshot", "signed", &[&[0], &snapshot::encode(&data, Some(&key)).unwrap()[..]].concat());
    // Mode 1 takes the bare postcard payload, after the 24-byte header.
    write("snapshot", "payload", &[&[1], &unsigned[24..]].concat());

    write("ratelimit_headers", "bucket", b"5\n4\n1.250\nabcd1234\nuser\n");
    write("ratelimit_headers", "global", b"50\n0\n0.5\n\nglobal\ntrue");
    write("ratelimit_headers", "shared", b"1\n0\n60\nhash\nshared\n");
}
