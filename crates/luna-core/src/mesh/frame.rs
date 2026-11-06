//! Wire format of an authenticated mesh link.
//!
//! Every frame is `len: u32 LE` followed by `len` bytes: `kind: u8`, `id: u64 LE`,
//! `topic_len: u16 LE`, the UTF-8 topic, then the body. `id` pairs a reply with its request.

use bytes::{BufMut, Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt};

use super::MeshError;

pub const HEADER: usize = 1 + 8 + 2;
pub const MAX_TOPIC: usize = 256;
/// Frames up to this size are read into a buffer of their declared length in one go.
const EAGER_READ: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Kind {
    /// Fire and forget; no reply is expected.
    Message = 1,
    Request = 2,
    Reply = 3,
    /// A reply whose body is the remote handler's error text.
    Failure = 4,
    /// Keeps idle links from being reaped by the peer or by middleboxes.
    Ping = 5,
}

impl Kind {
    fn from_u8(b: u8) -> Option<Self> {
        Some(match b {
            1 => Self::Message,
            2 => Self::Request,
            3 => Self::Reply,
            4 => Self::Failure,
            5 => Self::Ping,
            _ => return None,
        })
    }
}

#[derive(Debug)]
pub struct Frame {
    pub kind: Kind,
    pub id: u64,
    pub topic: String,
    pub body: Bytes,
}

pub fn encode(kind: Kind, id: u64, topic: &str, body: &[u8], max_frame: usize) -> Result<Bytes, MeshError> {
    if topic.len() > MAX_TOPIC {
        return Err(MeshError::Config(format!("topic is longer than {MAX_TOPIC} bytes")));
    }
    let len = HEADER + topic.len() + body.len();
    if len > max_frame {
        return Err(MeshError::TooLarge { size: len, max: max_frame });
    }
    let mut buf = BytesMut::with_capacity(4 + len);
    #[expect(clippy::cast_possible_truncation, reason = "bounded by max_frame, which is checked to fit a u32")]
    buf.put_u32_le(len as u32);
    buf.put_u8(kind as u8);
    buf.put_u64_le(id);
    #[expect(clippy::cast_possible_truncation, reason = "bounded by MAX_TOPIC")]
    buf.put_u16_le(topic.len() as u16);
    buf.put_slice(topic.as_bytes());
    buf.put_slice(body);
    Ok(buf.freeze())
}

/// Reads one frame, or `None` on a clean end of stream between frames.
pub async fn read<R: AsyncRead + Unpin>(r: &mut R, max_frame: usize) -> Result<Option<Frame>, MeshError> {
    let mut len = [0u8; 4];
    // Only an end of stream before the first byte is clean; one inside the prefix is truncation.
    if r.read(&mut len[..1]).await? == 0 {
        return Ok(None);
    }
    r.read_exact(&mut len[1..]).await?;
    let len = u32::from_le_bytes(len) as usize;
    if len > max_frame {
        return Err(MeshError::TooLarge { size: len, max: max_frame });
    }
    if len < HEADER {
        return Err(MeshError::Protocol("frame shorter than its header"));
    }
    let mut buf = if len <= EAGER_READ {
        let mut buf = BytesMut::zeroed(len);
        r.read_exact(&mut buf).await?;
        buf.freeze()
    } else {
        // The length is the peer's claim. Grow with the bytes that actually arrive so a peer
        // cannot make every link reserve `max_frame` by sending four bytes and stalling.
        let mut buf = Vec::with_capacity(EAGER_READ);
        (&mut *r).take(len as u64).read_to_end(&mut buf).await?;
        if buf.len() < len {
            return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
        }
        Bytes::from(buf)
    };
    let kind = Kind::from_u8(buf[0]).ok_or(MeshError::Protocol("unknown frame kind"))?;
    let id = u64::from_le_bytes(buf[1..9].try_into().unwrap_or_default());
    let topic_len = usize::from(u16::from_le_bytes([buf[9], buf[10]]));
    if topic_len > MAX_TOPIC || HEADER + topic_len > len {
        return Err(MeshError::Protocol("topic length out of range"));
    }
    let topic = std::str::from_utf8(&buf[HEADER..HEADER + topic_len])
        .map_err(|_| MeshError::Protocol("topic is not UTF-8"))?
        .to_owned();
    let body = buf.split_off(HEADER + topic_len);
    Ok(Some(Frame { kind, id, topic, body }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn round_trip() {
        let wire = encode(Kind::Request, 42, "guild_count", b"\x01\x02", 1024).unwrap();
        let mut r = &wire[..];
        let f = read(&mut r, 1024).await.unwrap().unwrap();
        assert_eq!((f.kind, f.id, f.topic.as_str(), &f.body[..]), (Kind::Request, 42, "guild_count", &b"\x01\x02"[..]));
        assert!(read(&mut r, 1024).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn rejects_oversized_and_malformed() {
        assert!(matches!(encode(Kind::Message, 0, "t", &[0; 100], 64), Err(MeshError::TooLarge { .. })));
        let wire = encode(Kind::Message, 0, "t", &[0; 100], 1024).unwrap();
        assert!(matches!(read(&mut &wire[..], 64).await, Err(MeshError::TooLarge { .. })));
        let mut bad = wire.to_vec();
        bad[4] = 99;
        assert!(matches!(read(&mut &bad[..], 1024).await, Err(MeshError::Protocol(_))));
        let mut bad = wire.to_vec();
        bad[13..15].copy_from_slice(&u16::MAX.to_le_bytes());
        assert!(matches!(read(&mut &bad[..], 1024).await, Err(MeshError::Protocol(_))));
    }
}
