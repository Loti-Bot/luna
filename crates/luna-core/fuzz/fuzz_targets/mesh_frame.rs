//! Frames from an authenticated mesh peer. Input: `[max_frame selector, stream bytes...]`.
#![no_main]

use std::sync::LazyLock;

use libfuzzer_sys::fuzz_target;
use luna_core::mesh::fuzzing::{encode, read};
use tokio::runtime::Runtime;

static RUNTIME: LazyLock<Runtime> = LazyLock::new(|| tokio::runtime::Builder::new_current_thread().build().unwrap());

fuzz_target!(|data: &[u8]| {
    let [limit, stream @ ..] = data else { return };
    let max = 1usize << (4 + limit % 20);

    RUNTIME.block_on(async {
        let mut unread = stream;

        loop {
            let before = unread;
            let Ok(Some(frame)) = read(&mut unread, max).await else { return };

            // Whatever parses must re-encode to exactly the bytes it was read from.
            let wire =
                encode(frame.kind, frame.id, &frame.topic, &frame.body, max).expect("a frame that was read encodes");
            assert_eq!(&wire[..], &before[..before.len() - unread.len()]);
        }
    });
});
