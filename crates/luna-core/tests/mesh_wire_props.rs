//! Property tests for the mesh frame codec and handshake, which parse bytes from cluster peers.

use std::pin::Pin;
use std::task::{Context, Poll};

use luna_core::mesh::MeshError;
use luna_core::mesh::fuzzing::{HEADER, Kind, MAX_TOPIC, accept, dial, encode, read};
use proptest::prelude::*;
use tokio::io::{AsyncRead, AsyncWriteExt, ReadBuf};

fn block_on<F: Future>(f: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime").block_on(f)
}

fn kind() -> impl Strategy<Value = Kind> {
    prop_oneof![Just(Kind::Message), Just(Kind::Request), Just(Kind::Reply), Just(Kind::Failure), Just(Kind::Ping)]
}

/// Serves `data` and records the largest buffer a reader ever asked it to fill, which is how
/// much the reader had allocated up front for the bytes it expected.
struct Recording<'a> {
    data: &'a [u8],
    largest_ask: usize,
}

impl AsyncRead for Recording<'_> {
    fn poll_read(mut self: Pin<&mut Self>, _: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        self.largest_ask = self.largest_ask.max(buf.remaining());
        let n = buf.remaining().min(self.data.len());
        buf.put_slice(&self.data[..n]);
        self.data = &self.data[n..];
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
        let mut r = &wire[..];
        let f = block_on(read(&mut r, 1 << 20)).unwrap().unwrap();
        prop_assert_eq!(f.kind, kind);
        prop_assert_eq!(f.id, id);
        prop_assert_eq!(f.topic, topic);
        prop_assert_eq!(&f.body[..], &body[..]);
        prop_assert!(r.is_empty());
    }

    #[test]
    fn arbitrary_bytes_never_panic(bytes in proptest::collection::vec(any::<u8>(), 0..512), max in 0usize..1024) {
        let mut r = &bytes[..];
        // Reading until the stream errors or ends must terminate: each Ok(Some) consumes input.
        while let Ok(Some(_)) = block_on(read(&mut r, max)) {}
    }

    #[test]
    fn truncated_frames_are_errors(
        topic in "[a-z]{0,16}",
        body in proptest::collection::vec(any::<u8>(), 0..256),
        cut in any::<prop::sample::Index>(),
    ) {
        let wire = encode(Kind::Message, 7, &topic, &body, 4096).unwrap();
        // Cutting inside the length prefix is a clean end of stream only at offset 0.
        let at = 1 + cut.index(wire.len() - 1);
        let result = block_on(read(&mut &wire[..at], 4096));
        prop_assert!(result.is_err(), "cut at {} of {} parsed: {:?}", at, wire.len(), result);
    }

    #[test]
    fn declared_length_is_not_allocated_up_front(declared in (1u32 << 20)..(16u32 << 20), sent in 0usize..64) {
        let mut wire = declared.to_le_bytes().to_vec();
        wire.extend(std::iter::repeat_n(0x01, sent));
        let mut r = Recording { data: &wire, largest_ask: 0 };
        let result = block_on(read(&mut r, 16 << 20));
        prop_assert!(result.is_err());
        prop_assert!(r.largest_ask < 1 << 20, "reader asked for {} bytes after a {} byte header", r.largest_ask, declared);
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
        a in proptest::collection::vec(any::<u8>(), 16..64),
        b in proptest::collection::vec(any::<u8>(), 16..64),
        me in any::<u32>(),
        peer in any::<u32>(),
    ) {
        let same = a == b;
        let (d, l) = block_on(async {
            let (mut x, mut y) = tokio::io::duplex(4096);
            tokio::join!(
                async move {
                    let r = dial(&mut x, &a, me, peer).await;
                    drop(x);
                    r
                },
                async move {
                    let r = accept(&mut y, &b, peer).await;
                    drop(y);
                    r
                },
            )
        });
        if same {
            prop_assert!(d.is_ok());
            prop_assert_eq!(l.unwrap(), me);
        } else {
            prop_assert!(matches!(d, Err(MeshError::Auth(_))));
            prop_assert!(l.is_err());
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
    let mut r = Recording { data: &wire, largest_ask: 0 };
    assert!(matches!(block_on(read(&mut r, 16 << 20)), Err(MeshError::Io(_))));
    assert!(r.largest_ask <= 64 * 1024, "asked for {}", r.largest_ask);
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
    let body: Vec<u8> = (0..300_000u32).map(|i| i.to_le_bytes()[0]).collect();
    let wire = encode(Kind::Reply, 9, "big", &body, 1 << 20).unwrap();
    let f = block_on(read(&mut &wire[..], 1 << 20)).unwrap().unwrap();
    assert_eq!((f.topic.as_str(), &f.body[..]), ("big", &body[..]));
    assert!(matches!(block_on(read(&mut &wire[..wire.len() - 1], 1 << 20)), Err(MeshError::Io(_))));
}
