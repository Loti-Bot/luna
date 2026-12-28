//! Mutual authentication with a shared secret. It authenticates peers; the optional TLS encrypts.
//!
//! 1. Dialer: `MAGIC, version, its cluster id, nonce`.
//! 2. Listener: the same fields of its own, then `HMAC(secret, "luna-mesh/listener" | transcript)`.
//! 3. Dialer: `HMAC(secret, "luna-mesh/dialer" | transcript)`.
//!
//! Both MACs cover both nonces and both ids, so a proof cannot be replayed on another link or
//! reflected back in the other role.

use hmac::{Hmac, KeyInit, Mac};
use rand::Rng;
use sha2::Sha256;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::MeshError;

const MAGIC: &[u8; 8] = b"LUNAMESH";
const VERSION: u8 = 1;
const NONCE_LEN: usize = 32;
const MAC_LEN: usize = 32;

struct Transcript {
    dialer_id: u32,
    listener_id: u32,
    dialer_nonce: [u8; NONCE_LEN],
    listener_nonce: [u8; NONCE_LEN],
}

impl Transcript {
    fn mac(&self, secret: &[u8], label: &[u8]) -> Hmac<Sha256> {
        let mut mac = Hmac::<Sha256>::new_from_slice(secret).expect("HMAC takes keys of any length");
        mac.update(label);
        mac.update(&self.dialer_id.to_le_bytes());
        mac.update(&self.listener_id.to_le_bytes());
        mac.update(&self.dialer_nonce);
        mac.update(&self.listener_nonce);
        mac
    }

    fn verify(&self, secret: &[u8], label: &[u8], proof: &[u8; MAC_LEN]) -> Result<(), MeshError> {
        self.mac(secret, label)
            .verify_slice(proof)
            .map_err(|_| MeshError::Auth("peer does not hold the cluster secret"))
    }
}

fn random_nonce() -> [u8; NONCE_LEN] {
    let mut nonce = [0u8; NONCE_LEN];
    rand::rng().fill_bytes(&mut nonce);
    nonce
}

async fn read_hello<S: AsyncRead + Unpin>(stream: &mut S) -> Result<(u32, [u8; NONCE_LEN]), MeshError> {
    let mut hello = [0u8; 8 + 1 + 4 + NONCE_LEN];
    stream.read_exact(&mut hello).await?;
    if &hello[..8] != MAGIC {
        return Err(MeshError::Auth("peer is not a Luna mesh endpoint"));
    }
    if hello[8] != VERSION {
        return Err(MeshError::Auth("peer speaks a different mesh protocol version"));
    }

    let cluster_id = u32::from_le_bytes(hello[9..13].try_into().unwrap_or_default());
    let mut nonce = [0u8; NONCE_LEN];
    nonce.copy_from_slice(&hello[13..]);

    Ok((cluster_id, nonce))
}

fn encode_hello(cluster_id: u32, nonce: &[u8; NONCE_LEN]) -> Vec<u8> {
    let mut hello = Vec::with_capacity(8 + 1 + 4 + NONCE_LEN + MAC_LEN);
    hello.extend_from_slice(MAGIC);
    hello.push(VERSION);
    hello.extend_from_slice(&cluster_id.to_le_bytes());
    hello.extend_from_slice(nonce);
    hello
}

/// Fails unless the listener proves it holds `secret` and is cluster `expected_id`.
pub async fn dial<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    secret: &[u8],
    own_id: u32,
    expected_id: u32,
) -> Result<(), MeshError> {
    let dialer_nonce = random_nonce();
    stream.write_all(&encode_hello(own_id, &dialer_nonce)).await?;
    stream.flush().await?;

    let (listener_id, listener_nonce) = read_hello(stream).await?;
    let mut proof = [0u8; MAC_LEN];
    stream.read_exact(&mut proof).await?;

    let transcript = Transcript { dialer_id: own_id, listener_id, dialer_nonce, listener_nonce };
    transcript.verify(secret, b"luna-mesh/listener", &proof)?;
    if listener_id != expected_id {
        return Err(MeshError::Auth("peer is a different cluster than the peer table says"));
    }

    stream.write_all(&transcript.mac(secret, b"luna-mesh/dialer").finalize().into_bytes()).await?;
    stream.flush().await?;
    Ok(())
}

/// Returns the authenticated dialer's cluster id.
pub async fn accept<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
    secret: &[u8],
    own_id: u32,
) -> Result<u32, MeshError> {
    let (dialer_id, dialer_nonce) = read_hello(stream).await?;
    let listener_nonce = random_nonce();
    let transcript = Transcript { dialer_id, listener_id: own_id, dialer_nonce, listener_nonce };

    let mut reply = encode_hello(own_id, &listener_nonce);
    reply.extend_from_slice(&transcript.mac(secret, b"luna-mesh/listener").finalize().into_bytes());
    stream.write_all(&reply).await?;
    stream.flush().await?;

    let mut proof = [0u8; MAC_LEN];
    stream.read_exact(&mut proof).await?;
    transcript.verify(secret, b"luna-mesh/dialer", &proof)?;

    Ok(dialer_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn same_secret_authenticates_both_ways() {
        let (mut dialer_end, mut listener_end) = tokio::io::duplex(1024);
        let (dialed, accepted) = tokio::join!(
            dial(&mut dialer_end, b"0123456789abcdef", 1, 2),
            accept(&mut listener_end, b"0123456789abcdef", 2)
        );
        dialed.unwrap();
        assert_eq!(accepted.unwrap(), 1);
    }

    #[tokio::test]
    async fn wrong_secret_is_refused_on_both_sides() {
        let (mut dialer_end, mut listener_end) = tokio::io::duplex(1024);
        let (dialed, accepted) = tokio::join!(
            async move {
                let outcome = dial(&mut dialer_end, b"0123456789abcdef", 1, 2).await;
                drop(dialer_end);
                outcome
            },
            accept(&mut listener_end, b"fedcba9876543210", 2)
        );
        assert!(matches!(dialed, Err(MeshError::Auth(_))));
        assert!(accepted.is_err());
    }

    #[tokio::test]
    async fn dialer_refuses_unexpected_cluster() {
        let (mut dialer_end, mut listener_end) = tokio::io::duplex(1024);
        let (dialed, accepted) = tokio::join!(
            async move {
                let outcome = dial(&mut dialer_end, b"0123456789abcdef", 1, 3).await;
                drop(dialer_end);
                outcome
            },
            accept(&mut listener_end, b"0123456789abcdef", 2)
        );
        assert!(matches!(dialed, Err(MeshError::Auth(_))));
        assert!(accepted.is_err(), "the listener must not accept a dialer that walked away");
    }
}
