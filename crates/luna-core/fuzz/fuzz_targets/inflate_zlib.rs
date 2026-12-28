//! Discord's zlib-stream transport: frames share one inflate context.
//! Input: `[size limit selector, frame length - 1, stream bytes...]`.
#![no_main]

use libfuzzer_sys::fuzz_target;
use luna_core::gateway::inflate::Inflater;

fuzz_target!(|data: &[u8]| {
    let [limit, chunk, stream @ ..] = data else { return };
    let max = 1usize << (8 + limit % 16);
    let mut inflater = Inflater::new(max);

    for frame in stream.chunks(usize::from(*chunk) + 1) {
        if let Ok(Some(message)) = inflater.push(frame) {
            assert!(message.len() <= max, "{} byte message over a {max} byte limit", message.len());
        }
    }
});
