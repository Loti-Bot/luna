//! Bytes a dialer or listener receives before the peer is authenticated.
//! Input: `[role, peer bytes...]`.
#![no_main]

use std::sync::LazyLock;

use libfuzzer_sys::fuzz_target;
use luna_core::mesh::fuzzing::{accept, dial};
use tokio::io::AsyncWriteExt;
use tokio::runtime::Runtime;

static RUNTIME: LazyLock<Runtime> = LazyLock::new(|| tokio::runtime::Builder::new_current_thread().build().unwrap());

const SECRET: &[u8] = b"fuzzing-cluster-secret";

fuzz_target!(|data: &[u8]| {
    let [role, peer @ ..] = data else { return };
    // The duplex buffer holds everything either side writes, so neither write can block.
    let peer = &peer[..peer.len().min(4096)];

    RUNTIME.block_on(async {
        let (mut ours, mut theirs) = tokio::io::duplex(8192);
        theirs.write_all(peer).await.unwrap();
        theirs.shutdown().await.unwrap();

        // Random nonces mean no fixed input can carry a valid MAC, so success is a forgery.
        if role & 1 == 0 {
            assert!(accept(&mut ours, SECRET, 2).await.is_err());
        } else {
            assert!(dial(&mut ours, SECRET, 1, 2).await.is_err());
        }

        drop(theirs);
    });
});
