//! Mutual authentication with a shared secret before any frame is accepted.
//!
//! The dialer sends `MAGIC, version, its cluster id, nonce_d`. The listener answers with
//! `MAGIC, version, its cluster id, nonce_l, HMAC(secret, "luna-mesh/listener" | transcript)`,
//! and the dialer proves itself with `HMAC(secret, "luna-mesh/dialer" | transcript)`. Both
//! MACs cover both nonces and both ids, so neither proof can be replayed on another link or
//! reflected back in the other role. This authenticates peers; TLS (optional) encrypts.

use hmac::{Hmac, Mac};
use rand::RngCore;
use sha2::Sha256;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use super::MeshError;

const MAGIC: &[u8; 8] = b"LUNAMESH";
const VERSION: u8 = 1;
const NONCE: usize = 32;
const MAC: usize = 32;

/// `(dialer id, listener id, dialer nonce, listener nonce)`
struct Transcript {
    dialer: u32,
    listener: u32,
    nonce_d: [u8; NONCE],
    nonce_l: [u8; NONCE],
}

impl Transcript {
    fn mac(&self, secret: &[u8], label: &[u8]) -> Hmac<Sha256> {
        let mut m = Hmac::<Sha256>::new_from_slice(secret).expect("HMAC takes keys of any length");
        m.update(label);
        m.update(&self.dialer.to_le_bytes());
        m.update(&self.listener.to_le_bytes());
        m.update(&self.nonce_d);
        m.update(&self.nonce_l);
        m
    }
}

fn nonce() -> [u8; NONCE] {
    let mut n = [0u8; NONCE];
    rand::rng().fill_bytes(&mut n);
    n
}

async fn read_hello<S: AsyncRead + Unpin>(s: &mut S) -> Result<(u32, [u8; NONCE]), MeshError> {
    let mut head = [0u8; 8 + 1 + 4 + NONCE];
    s.read_exact(&mut head).await?;
    if &head[..8] != MAGIC {
        return Err(MeshError::Auth("peer is not a Luna mesh endpoint"));
    }
    if head[8] != VERSION {
        return Err(MeshError::Auth("peer speaks a different mesh protocol version"));
    }
    let id = u32::from_le_bytes(head[9..13].try_into().unwrap_or_default());
    let mut n = [0u8; NONCE];
    n.copy_from_slice(&head[13..]);
    Ok((id, n))
}

fn hello(id: u32, nonce: &[u8; NONCE]) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + 1 + 4 + NONCE + MAC);
    out.extend_from_slice(MAGIC);
    out.push(VERSION);
    out.extend_from_slice(&id.to_le_bytes());
    out.extend_from_slice(nonce);
    out
}

/// Runs the dialer side. Returns the listener's cluster id, which must be `expect`.
pub(crate) async fn dial<S: AsyncRead + AsyncWrite + Unpin>(
    s: &mut S,
    secret: &[u8],
    me: u32,
    expect: u32,
) -> Result<(), MeshError> {
    let nonce_d = nonce();
    s.write_all(&hello(me, &nonce_d)).await?;
    s.flush().await?;
    let (listener, nonce_l) = read_hello(s).await?;
    let mut proof = [0u8; MAC];
    s.read_exact(&mut proof).await?;
    let t = Transcript { dialer: me, listener, nonce_d, nonce_l };
    t.mac(secret, b"luna-mesh/listener")
        .verify_slice(&proof)
        .map_err(|_| MeshError::Auth("peer does not hold the cluster secret"))?;
    if listener != expect {
        return Err(MeshError::Auth("peer is a different cluster than the peer table says"));
    }
    s.write_all(&t.mac(secret, b"luna-mesh/dialer").finalize().into_bytes()).await?;
    s.flush().await?;
    Ok(())
}

/// Runs the listener side. Returns the authenticated dialer's cluster id.
pub(crate) async fn accept<S: AsyncRead + AsyncWrite + Unpin>(
    s: &mut S,
    secret: &[u8],
    me: u32,
) -> Result<u32, MeshError> {
    let (dialer, nonce_d) = read_hello(s).await?;
    let nonce_l = nonce();
    let t = Transcript { dialer, listener: me, nonce_d, nonce_l };
    let mut reply = hello(me, &nonce_l);
    reply.extend_from_slice(&t.mac(secret, b"luna-mesh/listener").finalize().into_bytes());
    s.write_all(&reply).await?;
    s.flush().await?;
    let mut proof = [0u8; MAC];
    s.read_exact(&mut proof).await?;
    t.mac(secret, b"luna-mesh/dialer")
        .verify_slice(&proof)
        .map_err(|_| MeshError::Auth("peer does not hold the cluster secret"))?;
    Ok(dialer)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn same_secret_authenticates_both_ways() {
        let (mut a, mut b) = tokio::io::duplex(1024);
        let (d, l) = tokio::join!(dial(&mut a, b"0123456789abcdef", 1, 2), accept(&mut b, b"0123456789abcdef", 2));
        d.unwrap();
        assert_eq!(l.unwrap(), 1);
    }

    #[tokio::test]
    async fn wrong_secret_is_refused_on_both_sides() {
        let (mut a, mut b) = tokio::io::duplex(1024);
        let (d, l) = tokio::join!(
            async move {
                let r = dial(&mut a, b"0123456789abcdef", 1, 2).await;
                drop(a);
                r
            },
            accept(&mut b, b"fedcba9876543210", 2)
        );
        assert!(matches!(d, Err(MeshError::Auth(_))));
        assert!(l.is_err());
    }

    #[tokio::test]
    async fn dialer_refuses_unexpected_cluster() {
        let (mut a, mut b) = tokio::io::duplex(1024);
        let (d, l) = tokio::join!(
            async move {
                let r = dial(&mut a, b"0123456789abcdef", 1, 3).await;
                drop(a);
                r
            },
            accept(&mut b, b"0123456789abcdef", 2)
        );
        assert!(matches!(d, Err(MeshError::Auth(_))));
        assert!(l.is_err(), "the listener must not accept a dialer that walked away");
    }
}
