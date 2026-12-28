//! Discord's zstd-stream transport: one zstd frame flushed per websocket message.
//! Input: `[size limit selector, message length - 1, stream bytes...]`.
#![no_main]

use libfuzzer_sys::fuzz_target;
use luna_core::gateway::inflate::ZstdInflater;

fuzz_target!(|data: &[u8]| {
    let [limit, chunk, stream @ ..] = data else { return };
    let max = 1usize << (8 + limit % 16);
    let Ok(mut inflater) = ZstdInflater::new(max) else { return };

    for message in stream.chunks(usize::from(*chunk) + 1) {
        // The decoder is in an unknown state after an error; a shard reconnects here.
        let Ok(inflated) = inflater.push(message) else { return };
        assert!(inflated.len() <= max, "{} byte message over a {max} byte limit", inflated.len());
    }
});
