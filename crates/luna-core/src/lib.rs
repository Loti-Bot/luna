//! Runtime core of Luna, a Discord library for large bots.

pub mod cache;
pub mod cluster;
pub mod gateway;
pub mod http;
pub mod mesh;
pub mod ratelimit;
pub mod snapshot;
#[cfg(feature = "voice")]
pub mod voice;

/// Both reqwest and tungstenite are built without a rustls provider, so the binary does not need
/// aws-lc's C toolchain.
#[expect(deprecated, reason = "aws-lc, the provider rustls recommends, needs a C toolchain")]
pub fn install_crypto_provider() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        // Fails only when the process already has a provider, which then stays in use.
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}
