//! Runtime core of Luna, a Discord library for large bots.
//!
//! Python bindings live in `luna-native`; this crate has no Python dependency so it can be
//! tested and reused on its own.

pub mod cache;
pub mod cluster;
pub mod gateway;
pub mod http;
pub mod mesh;
pub mod ratelimit;
pub mod snapshot;
#[cfg(feature = "voice")]
pub mod voice;

/// Installs `ring` as the process-wide rustls provider. Both reqwest and tungstenite are
/// built without a provider so the binary does not need aws-lc's C toolchain.
pub fn install_crypto_provider() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}
