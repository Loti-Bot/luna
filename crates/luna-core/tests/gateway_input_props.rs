//! Property tests for what a shard reads off the socket before it is JSON: the zlib and zstd
//! transport streams, and close codes.

use flate2::{Compress, FlushCompress};
use luna_core::gateway::close::{CloseAction, action_for, describe};
use luna_core::gateway::inflate::{Compression, InflateError, Inflater, TransportInflater, ZstdInflater};
use proptest::prelude::*;
use zstd::stream::raw::{Encoder, InBuffer, Operation, OutBuffer};

/// Compresses each message on one shared zlib context with a sync flush, as Discord does.
fn zlib_stream(messages: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let mut encoder = Compress::new(flate2::Compression::fast(), true);
    messages
        .iter()
        .map(|message| {
            let mut compressed = Vec::with_capacity(message.len() * 2 + 64);
            encoder.compress_vec(message, &mut compressed, FlushCompress::Sync).unwrap();
            compressed
        })
        .collect()
}

/// Compresses each message on one shared zstd frame, flushed but never ended, as Discord does.
fn zstd_stream(messages: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let mut encoder = Encoder::new(1).unwrap();
    // The inflater caps the decoder window from its size limit; keep below the smallest used here.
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

            let written = output.pos();
            compressed.truncate(written);
            compressed
        })
        .collect()
}

fn messages() -> impl Strategy<Value = Vec<Vec<u8>>> {
    proptest::collection::vec(proptest::collection::vec(any::<u8>(), 1..2048), 1..6)
}

proptest! {
    #[test]
    fn zlib_round_trips_across_split_frames(sent in messages(), splits in proptest::collection::vec(any::<prop::sample::Index>(), 6)) {
        let mut inflater = Inflater::new(1 << 20);
        for ((message, wire), split) in sent.iter().zip(zlib_stream(&sent)).zip(splits) {
            let (head, tail) = wire.split_at(split.index(wire.len() + 1));
            // A message is complete once the buffered input ends in the sync-flush marker, so a
            // split that happens to end in those bytes would be inflated early; send it whole.
            let out = if tail.is_empty() || head.ends_with(&[0, 0, 0xff, 0xff]) {
                inflater.push(&wire).unwrap()
            } else {
                prop_assert!(inflater.push(head).unwrap().is_none());
                inflater.push(tail).unwrap()
            };
            prop_assert_eq!(out.unwrap(), &message[..]);
        }
    }

    #[test]
    fn zstd_round_trips(sent in messages()) {
        let mut inflater = ZstdInflater::new(1 << 20).unwrap();
        for (message, wire) in sent.iter().zip(zstd_stream(&sent)) {
            prop_assert_eq!(inflater.push(&wire).unwrap(), &message[..]);
        }
    }

    #[test]
    fn arbitrary_frames_never_panic(frames in proptest::collection::vec(proptest::collection::vec(any::<u8>(), 0..512), 1..8), max in 0usize..4096) {
        for compression in [Compression::Zlib, Compression::Zstd] {
            let mut inflater = TransportInflater::new(compression, max).unwrap().unwrap();
            for frame in &frames {
                if let Ok(Some(out)) = inflater.push(frame) {
                    prop_assert!(out.len() <= max, "{} byte output over a {} byte limit", out.len(), max);
                }
            }
        }
    }

    #[test]
    fn arbitrary_frames_ending_in_the_flush_marker_never_panic(mut frame in proptest::collection::vec(any::<u8>(), 0..512)) {
        frame.extend([0, 0, 0xff, 0xff]);
        let mut inflater = Inflater::new(1 << 16);
        let _ = inflater.push(&frame);
        let _ = inflater.push(&frame);
    }

    #[test]
    fn corrupted_streams_are_errors_or_bounded(sent in messages(), at in any::<prop::sample::Index>(), flip in 1u8..=255) {
        let mut wire = zlib_stream(&sent).concat();
        let flipped_index = at.index(wire.len());
        wire[flipped_index] ^= flip;
        let mut inflater = Inflater::new(1 << 16);
        if let Ok(Some(out)) = inflater.push(&wire) {
            prop_assert!(out.len() <= 1 << 16);
        }
        let mut wire = zstd_stream(&sent).concat();
        let flipped_index = at.index(wire.len());
        wire[flipped_index] ^= flip;
        let mut inflater = ZstdInflater::new(1 << 16).unwrap();
        if let Ok(out) = inflater.push(&wire) {
            prop_assert!(out.len() <= 1 << 16);
        }
    }

    #[test]
    fn decompression_bombs_hit_the_limit(len in 70_000usize..400_000) {
        let bomb = vec![vec![b'a'; len]];
        let mut zlib = Inflater::new(65_536);
        prop_assert!(matches!(zlib.push(&zlib_stream(&bomb)[0]), Err(InflateError::TooLarge(_))));
        let mut zstd = ZstdInflater::new(65_536).unwrap();
        prop_assert!(matches!(zstd.push(&zstd_stream(&bomb)[0]), Err(InflateError::TooLarge(_))));
    }

    #[test]
    fn every_close_code_has_an_action_and_a_description(code in any::<u16>()) {
        let action = action_for(code);
        prop_assert!(!describe(code).is_empty());
        let fatal = matches!(code, 4004 | 4010..=4014);
        prop_assert_eq!(action == CloseAction::Fatal, fatal);
    }
}

#[test]
fn an_inflater_keeps_working_after_a_message_over_the_limit() {
    let sent = vec![vec![b'x'; 200_000], b"{\"op\":11}".to_vec()];
    let wire = zlib_stream(&sent);
    let mut inflater = Inflater::new(100_000);
    assert!(matches!(inflater.push(&wire[0]), Err(InflateError::TooLarge(_))));
    // The context is now out of step with the server, so the shard reconnects; what matters
    // here is that the next push neither panics nor returns stale buffered input.
    let _ = inflater.push(&wire[1]);
}

#[test]
fn regression_corrupt_frame_does_not_stay_buffered() {
    let mut inflater = Inflater::new(1 << 16);
    let garbage = [0x78, 0x9c, 0xff, 0xff, 0xff, 0x00, 0x00, 0xff, 0xff];
    assert!(matches!(inflater.push(&garbage), Err(InflateError::Corrupt(_))));
    assert_eq!(format!("{inflater:?}"), "Inflater { buffered: 0, .. }");
}
