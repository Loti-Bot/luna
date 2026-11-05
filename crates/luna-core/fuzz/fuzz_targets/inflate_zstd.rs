//! Discord's zstd-stream transport: one zstd frame flushed per websocket message.
//! Input: `[size limit selector, message length - 1, stream bytes...]`.
#![no_main]

use libfuzzer_sys::fuzz_target;
use luna_core::gateway::inflate::ZstdInflater;

fuzz_target!(|data: &[u8]| {
    let [limit, chunk, stream @ ..] = data else { return };
    let max = 1usize << (8 + limit % 16);
    let Ok(mut inf) = ZstdInflater::new(max) else { return };
    for message in stream.chunks(usize::from(*chunk) + 1) {
        match inf.push(message) {
            Ok(out) => assert!(out.len() <= max, "{} byte message over a {max} byte limit", out.len()),
            // The decoder is in an unknown state after an error; a shard reconnects here.
            Err(_) => return,
        }
    }
});
