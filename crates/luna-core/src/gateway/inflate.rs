//! `zlib-stream` transport compression: one zlib context per connection, and a message is
//! complete when the buffered input ends with `00 00 ff ff`.

use flate2::{Decompress, FlushDecompress, Status};
use zstd::stream::raw::Operation;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Compression {
    None,
    #[default]
    Zlib,
    Zstd,
}

impl Compression {
    #[must_use]
    pub fn query(self) -> &'static str {
        match self {
            Self::None => "",
            Self::Zlib => "&compress=zlib-stream",
            Self::Zstd => "&compress=zstd-stream",
        }
    }
}

const SUFFIX: [u8; 4] = [0x00, 0x00, 0xff, 0xff];
/// Buffers above this are released after use so one huge `GUILD_CREATE` doesn't pin memory.
const RETAIN_CAPACITY: usize = 256 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum InflateError {
    #[error("zlib stream is corrupt: {0}")]
    Corrupt(#[from] flate2::DecompressError),
    #[error("zstd stream is corrupt: {0}")]
    Zstd(#[from] std::io::Error),
    #[error("decompressed message exceeds {0} bytes")]
    TooLarge(usize),
}

pub enum TransportInflater {
    Zlib(Inflater),
    Zstd(ZstdInflater),
}

impl std::fmt::Debug for TransportInflater {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Zlib(inner) => inner.fmt(f),
            Self::Zstd(inner) => inner.fmt(f),
        }
    }
}

impl TransportInflater {
    pub fn new(compression: Compression, max_size: usize) -> Result<Option<Self>, InflateError> {
        Ok(match compression {
            Compression::None => None,
            Compression::Zlib => Some(Self::Zlib(Inflater::new(max_size))),
            Compression::Zstd => Some(Self::Zstd(ZstdInflater::new(max_size)?)),
        })
    }

    pub fn push(&mut self, message: &[u8]) -> Result<Option<&[u8]>, InflateError> {
        match self {
            Self::Zlib(inner) => inner.push(message),
            Self::Zstd(inner) => inner.push(message).map(Some),
        }
    }
}

pub struct ZstdInflater {
    decoder: zstd::stream::raw::Decoder<'static>,
    output: Vec<u8>,
    max_size: usize,
}

impl std::fmt::Debug for ZstdInflater {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ZstdInflater").field("max_size", &self.max_size).finish_non_exhaustive()
    }
}

impl ZstdInflater {
    pub fn new(max_size: usize) -> Result<Self, InflateError> {
        let mut decoder = zstd::stream::raw::Decoder::new()?;
        let window_log = (usize::BITS - max_size.max(1024).saturating_sub(1).leading_zeros()).min(31);
        decoder.set_parameter(zstd::zstd_safe::DParameter::WindowLogMax(window_log))?;
        Ok(Self { decoder, output: Vec::new(), max_size })
    }

    /// Discord flushes each websocket message without ending the shared zstd frame.
    pub fn push(&mut self, message: &[u8]) -> Result<&[u8], InflateError> {
        if message.len() > self.max_size {
            return Err(InflateError::TooLarge(self.max_size));
        }
        if self.output.capacity() > RETAIN_CAPACITY {
            self.output = Vec::new();
        }
        self.output.clear();

        let mut offset = 0;
        loop {
            let mut chunk = [0u8; 8192];
            let room = self.max_size.saturating_sub(self.output.len()).saturating_add(1).min(chunk.len());
            let status = self.decoder.run_on_buffers(&message[offset..], &mut chunk[..room])?;
            offset += status.bytes_read;

            if self.output.len() + status.bytes_written > self.max_size {
                return Err(InflateError::TooLarge(self.max_size));
            }
            self.output.extend_from_slice(&chunk[..status.bytes_written]);

            if offset == message.len() && status.bytes_written < room {
                break;
            }
            if status.bytes_read == 0 && status.bytes_written == 0 {
                return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "stalled zstd stream").into());
            }
        }

        Ok(&self.output)
    }
}

pub struct Inflater {
    decoder: Decompress,
    input: Vec<u8>,
    output: Vec<u8>,
    max_size: usize,
}

impl std::fmt::Debug for Inflater {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Inflater").field("buffered", &self.input.len()).finish_non_exhaustive()
    }
}

impl Inflater {
    #[must_use]
    pub fn new(max_size: usize) -> Self {
        Self { decoder: Decompress::new(true), input: Vec::new(), output: Vec::new(), max_size }
    }

    /// Feeds one websocket frame. Returns the decompressed message once it is complete.
    pub fn push(&mut self, frame: &[u8]) -> Result<Option<&[u8]>, InflateError> {
        self.input.extend_from_slice(frame);
        if self.input.len() > self.max_size {
            self.input.clear();
            return Err(InflateError::TooLarge(self.max_size));
        }
        if !self.input.ends_with(&SUFFIX) {
            return Ok(None);
        }
        if self.output.capacity() > RETAIN_CAPACITY {
            self.output = Vec::new();
        }
        self.output.clear();

        if let Err(error) = self.inflate_input() {
            // Otherwise the bad bytes stay buffered and every later frame fails on them too.
            self.input.clear();
            return Err(error);
        }

        if self.input.capacity() > RETAIN_CAPACITY {
            self.input = Vec::new();
        } else {
            self.input.clear();
        }
        // `reserve_exact` may hand back more capacity than asked, and the inflater fills all of it.
        if self.output.len() > self.max_size {
            return Err(InflateError::TooLarge(self.max_size));
        }

        Ok(Some(&self.output))
    }

    fn inflate_input(&mut self) -> Result<(), InflateError> {
        let mut offset = 0;
        loop {
            if self.output.len() == self.output.capacity() {
                if self.output.len() >= self.max_size {
                    return Err(InflateError::TooLarge(self.max_size));
                }
                let wanted = (self.input.len() * 4).max(4096);
                self.output.reserve_exact(wanted.min(self.max_size - self.output.len()));
            }

            let read_before = self.decoder.total_in();
            let written_before = self.decoder.total_out();
            let status = self.decoder.decompress_vec(&self.input[offset..], &mut self.output, FlushDecompress::Sync)?;
            let read = usize::try_from(self.decoder.total_in() - read_before).unwrap_or(usize::MAX);
            offset += read;

            let has_room = self.output.len() < self.output.capacity();
            let is_stalled = read == 0 && self.decoder.total_out() == written_before && has_room;
            if (offset >= self.input.len() && has_room) || is_stalled || status == Status::StreamEnd {
                return Ok(());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::{Compress, Compression, FlushCompress};

    fn compress_stream(messages: &[&[u8]]) -> Vec<Vec<u8>> {
        let mut encoder = Compress::new(Compression::default(), true);
        messages
            .iter()
            .map(|message| {
                let mut compressed = Vec::with_capacity(message.len() + 64);
                encoder.compress_vec(message, &mut compressed, FlushCompress::Sync).unwrap();
                compressed
            })
            .collect()
    }

    #[test]
    fn shares_context_across_messages_and_frames() {
        let hello = br#"{"op":10,"d":{"heartbeat_interval":41250}}"#;
        let ack = br#"{"op":11}"#;
        let frames = compress_stream(&[hello, ack]);
        let mut inflater = Inflater::new(1 << 20);

        let (first, second) = frames[0].split_at(frames[0].len() / 2);
        assert!(inflater.push(first).unwrap().is_none());
        assert_eq!(inflater.push(second).unwrap().unwrap(), hello);
        assert_eq!(inflater.push(&frames[1]).unwrap().unwrap(), ack);
    }

    #[test]
    fn enforces_size_limit() {
        let big = vec![b'a'; 100_000];
        let frames = compress_stream(&[&big]);
        let mut inflater = Inflater::new(10_000);
        assert!(matches!(inflater.push(&frames[0]), Err(InflateError::TooLarge(_))));
    }
}
