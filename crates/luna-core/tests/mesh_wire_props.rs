use std::pin::Pin;
use std::task::{Context, Poll};

use luna_core::mesh::MeshError;
use luna_core::mesh::fuzzing::{HEADER, Kind, MAX_TOPIC, accept, dial, encode, read};
use proptest::prelude::*;
use tokio::io::{AsyncRead, AsyncWriteExt, ReadBuf};

fn block_on<F: Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime").block_on(future)
}

fn kind() -> impl Strategy<Value = Kind> {
    prop_oneof![Just(Kind::Message), Just(Kind::Request), Just(Kind::Reply), Just(Kind::Failure), Just(Kind::Ping)]
}

/// The largest buffer a reader asked to fill is how much it had allocated up front.
struct Recording<'a> {
    unread: &'a [u8],
    largest_ask: usize,
}

impl AsyncRead for Recording<'_> {
    fn poll_read(mut self: Pin<&mut Self>, _: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        self.largest_ask = self.largest_ask.max(buf.remaining());
        let read_count = buf.remaining().min(self.unread.len());
        buf.put_slice(&self.unread[..read_count]);
        self.unread = &self.unread[read_count..];
        Poll::Ready(Ok(()))
    }
}

proptest! {
    #[test]
    fn frames_round_trip(
        kind in kind(),
        id in any::<u64>(),
        topic in "[a-z_.]{0,64}",
        body in proptest::collection::vec(any::<u8>(), 0..2048),
    ) {
        let wire = encode(kind, id, &topic, &body, 1 << 20).unwrap();
        let mut reader = &wire[..];
        let frame = block_on(read(&mut reader, 1 << 20)).unwrap().unwrap();
        prop_assert_eq!(frame.kind, kind);
        prop_assert_eq!(frame.id, id);
        prop_assert_eq!(frame.topic, topic);
        prop_assert_eq!(&frame.body[..], &body[..]);
        prop_assert!(reader.is_empty());
    }

    #[test]
    fn arbitrary_bytes_never_panic(bytes in proptest::collection::vec(any::<u8>(), 0..512), max in 0usize..1024) {
        let mut reader = &bytes[..];
        // Reading until the stream errors or ends must terminate: each Ok(Some) consumes input.
        while let Ok(Some(_)) = block_on(read(&mut reader, max)) {}
    }

    #[test]
    fn truncated_frames_are_errors(
        topic in "[a-z]{0,16}",
        body in proptest::collection::vec(any::<u8>(), 0..256),
        cut in any::<prop::sample::Index>(),
    ) {
        let wire = encode(Kind::Message, 7, &topic, &body, 4096).unwrap();
        // Cutting inside the length prefix is a clean end of stream only at offset 0.
        let cut_at = 1 + cut.index(wire.len() - 1);
        let result = block_on(read(&mut &wire[..cut_at], 4096));
        prop_assert!(result.is_err(), "cut at {} of {} parsed: {:?}", cut_at, wire.len(), result);
    }

    #[test]
    fn declared_length_is_not_allocated_up_front(declared in (1u32 << 20)..(16u32 << 20), sent in 0usize..64) {
        let mut wire = declared.to_le_bytes().to_vec();
        wire.extend(std::iter::repeat_n(0x01, sent));
        let mut reader = Recording { unread: &wire, largest_ask: 0 };
        let result = block_on(read(&mut reader, 16 << 20));
        prop_assert!(result.is_err());
        prop_assert!(reader.largest_ask < 1 << 20, "reader asked for {} bytes after a {} byte header", reader.largest_ask, declared);
    }

    #[test]
    fn handshake_rejects_garbage_from_dialer(garbage in proptest::collection::vec(any::<u8>(), 0..160)) {
        let result = block_on(async {
            let (mut ours, mut theirs) = tokio::io::duplex(4096);
            theirs.write_all(&garbage).await.unwrap();
            drop(theirs);
            accept(&mut ours, b"0123456789abcdef", 1).await
        });
        prop_assert!(result.is_err());
    }

    #[test]
    fn handshake_rejects_garbage_from_listener(garbage in proptest::collection::vec(any::<u8>(), 0..160)) {
        let result = block_on(async {
            let (mut ours, mut theirs) = tokio::io::duplex(4096);
            theirs.write_all(&garbage).await.unwrap();
            drop(theirs);
            dial(&mut ours, b"0123456789abcdef", 1, 2).await
        });
        prop_assert!(result.is_err());
    }

    #[test]
    fn handshake_needs_the_same_secret(
        dialer_secret in proptest::collection::vec(any::<u8>(), 16..64),
        listener_secret in proptest::collection::vec(any::<u8>(), 16..64),
        dialer_id in any::<u32>(),
        listener_id in any::<u32>(),
    ) {
        let is_same_secret = dialer_secret == listener_secret;
        let (dialed, accepted) = block_on(async {
            let (mut dialer_end, mut listener_end) = tokio::io::duplex(4096);
            tokio::join!(
                async move {
                    let outcome = dial(&mut dialer_end, &dialer_secret, dialer_id, listener_id).await;
                    drop(dialer_end);
                    outcome
                },
                async move {
                    let outcome = accept(&mut listener_end, &listener_secret, listener_id).await;
                    drop(listener_end);
                    outcome
                },
            )
        });
        if is_same_secret {
            prop_assert!(dialed.is_ok());
            prop_assert_eq!(accepted.unwrap(), dialer_id);
        } else {
            prop_assert!(matches!(dialed, Err(MeshError::Auth(_))));
            prop_assert!(accepted.is_err());
        }
    }
}

#[test]
fn header_and_topic_limits_hold() {
    let long = "t".repeat(MAX_TOPIC + 1);
    assert!(matches!(encode(Kind::Message, 0, &long, &[], 1 << 20), Err(MeshError::Config(_))));
    let mut short = 5u32.to_le_bytes().to_vec();
    short.extend([1; 5]);
    const { assert!(HEADER > 5) };
    assert!(matches!(block_on(read(&mut &short[..], 1024)), Err(MeshError::Protocol(_))));
}

#[test]
fn regression_stalled_peer_does_not_reserve_declared_length() {
    let wire = (16u32 << 20).to_le_bytes();
    let mut reader = Recording { unread: &wire, largest_ask: 0 };
    assert!(matches!(block_on(read(&mut reader, 16 << 20)), Err(MeshError::Io(_))));
    assert!(reader.largest_ask <= 64 * 1024, "asked for {}", reader.largest_ask);
}

#[test]
fn regression_cut_length_prefix_is_not_a_clean_close() {
    let wire = encode(Kind::Ping, 0, "", &[], 1024).unwrap();
    for cut in 1..4 {
        assert!(matches!(block_on(read(&mut &wire[..cut], 1024)), Err(MeshError::Io(_))), "cut at {cut}");
    }
    assert!(block_on(read(&mut &wire[..0], 1024)).unwrap().is_none());
}

#[test]
fn large_frames_round_trip_through_the_growing_path() {
    let body: Vec<u8> = (0..300_000u32).map(|index| index.to_le_bytes()[0]).collect();
    let wire = encode(Kind::Reply, 9, "big", &body, 1 << 20).unwrap();
    let frame = block_on(read(&mut &wire[..], 1 << 20)).unwrap().unwrap();
    assert_eq!((frame.topic.as_str(), &frame.body[..]), ("big", &body[..]));
    assert!(matches!(block_on(read(&mut &wire[..wire.len() - 1], 1 << 20)), Err(MeshError::Io(_))));
}
