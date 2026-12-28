//! Close codes come straight from the server's close frame.
#![no_main]

use libfuzzer_sys::fuzz_target;
use luna_core::gateway::close::{CloseAction, action_for, describe};

fuzz_target!(|data: &[u8]| {
    let [high, low, ..] = data else { return };
    let code = u16::from_be_bytes([*high, *low]);
    let is_fatal = action_for(code) == CloseAction::Fatal;

    assert_eq!(is_fatal, matches!(code, 4004 | 4010..=4014));
    assert!(!describe(code).is_empty());
});
