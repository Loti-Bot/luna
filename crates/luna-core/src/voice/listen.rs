//! Hearing a voice channel: the speech of chosen members, cut into utterances.
//!
//! Nobody is heard until [`Listener::allow`] names them. A packet from anyone else is dropped
//! before its audio is decoded, so only the members a caller vouches for are ever turned into
//! sound. Nothing here writes audio anywhere; an utterance lives in memory until it is taken.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use opus2::{Channels, Decoder};
use parking_lot::Mutex;
use songbird::events::{Event, EventContext, EventHandler};
use songbird::packet::Packet;
use tokio::sync::mpsc;

/// Utterances are mono at this rate, which is what speech recognisers take.
pub const SAMPLE_RATE: u32 = 16_000;
/// A pause this long ends an utterance.
const PAUSE: Duration = Duration::from_millis(600);
/// Someone who never pauses is cut here, so an utterance stays small enough to transcribe.
const LONGEST: usize = SAMPLE_RATE as usize * 15;
/// Anything shorter is a click or a cough.
const SHORTEST: usize = SAMPLE_RATE as usize * 3 / 10;
/// The longest Opus frame is 120 ms.
const FRAME: usize = SAMPLE_RATE as usize * 120 / 1000;
/// Discord's clients send `F8 FF FE` while a speaker trails off.
const SILENCE: usize = 3;
/// Utterances nobody took yet. Past this the newest are dropped rather than queued without end.
const BACKLOG: usize = 64;

/// One stretch of speech from one member: 16 kHz mono samples.
#[derive(Clone, PartialEq, Eq)]
pub struct Utterance {
    pub user_id: u64,
    pub pcm: Vec<i16>,
}

impl std::fmt::Debug for Utterance {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Utterance").field("user_id", &self.user_id).field("samples", &self.pcm.len()).finish()
    }
}

struct Stream {
    user_id: u64,
    decoder: Decoder,
    pcm: Vec<i16>,
    sequence: u16,
    heard: Instant,
}

/// What became of the packets since the last report: counts only, never audio.
#[derive(Default)]
struct Tally {
    packets: u64,
    /// From a stream Discord has not named a member for yet.
    unnamed: u64,
    /// From a member nobody vouched for.
    not_allowed: u64,
    silence: u64,
    out_of_order: u64,
    undecodable: u64,
    decoded: u64,
    /// Per unnamed stream: packets, bytes of audio and the RTP payload type last seen.
    strangers: HashMap<u32, (u64, u64, u8)>,
}

/// How often a listener says what it is receiving.
const REPORT_EVERY: Duration = Duration::from_secs(30);

/// Who may be heard and what they have said so far.
#[derive(Default)]
pub(crate) struct Segmenter {
    allowed: HashSet<u64>,
    speakers: HashMap<u32, u64>,
    streams: HashMap<u32, Stream>,
    tally: Tally,
    reported: Option<Instant>,
}

impl Segmenter {
    /// Replaces the members who may be heard. Speech in progress from anyone left out is discarded.
    pub(crate) fn allow(&mut self, users: HashSet<u64>) {
        self.streams.retain(|_, stream| users.contains(&stream.user_id));
        self.allowed = users;
    }

    pub(crate) fn identify(&mut self, ssrc: u32, user_id: u64) {
        self.speakers.insert(ssrc, user_id);
    }

    pub(crate) fn knows(&self, ssrc: u32) -> bool {
        self.speakers.contains_key(&ssrc)
    }

    pub(crate) fn forget(&mut self, user_id: u64) {
        self.speakers.retain(|_, speaker| *speaker != user_id);
    }

    /// Takes one Opus frame. Returns an utterance only when the speaker has gone on for
    /// [`LONGEST`] without a pause.
    pub(crate) fn packet(&mut self, ssrc: u32, sequence: u16, opus: &[u8], now: Instant) -> Option<Utterance> {
        self.packet_of(ssrc, sequence, 0, opus, now)
    }

    /// [`Segmenter::packet`] with the RTP payload type, which is only kept for the report.
    pub(crate) fn packet_of(
        &mut self,
        ssrc: u32,
        sequence: u16,
        payload_type: u8,
        opus: &[u8],
        now: Instant,
    ) -> Option<Utterance> {
        self.tally.packets += 1;
        let Some(&user_id) = self.speakers.get(&ssrc) else {
            self.tally.unnamed += 1;
            let seen = self.tally.strangers.entry(ssrc).or_default();
            *seen = (seen.0 + 1, seen.1 + opus.len() as u64, payload_type);
            return None;
        };
        if !self.allowed.contains(&user_id) {
            self.tally.not_allowed += 1;
            return None;
        }
        if opus.len() <= SILENCE {
            self.tally.silence += 1;
            return None;
        }

        let stream = match self.streams.entry(ssrc) {
            std::collections::hash_map::Entry::Occupied(entry) => {
                let stream = entry.into_mut();
                // A packet that arrives after a later one would be decoded out of place.
                if sequence.wrapping_sub(stream.sequence).cast_signed() <= 0 {
                    self.tally.out_of_order += 1;
                    return None;
                }
                stream
            }
            std::collections::hash_map::Entry::Vacant(entry) => {
                let decoder = Decoder::new(SAMPLE_RATE, Channels::Mono).ok()?;
                entry.insert(Stream { user_id, decoder, pcm: Vec::new(), sequence, heard: now })
            }
        };
        stream.sequence = sequence;
        stream.heard = now;

        let mut frame = [0i16; FRAME];
        let Ok(samples) = stream.decoder.decode(opus, &mut frame, false) else {
            self.tally.undecodable += 1;
            return None;
        };
        self.tally.decoded += 1;
        stream.pcm.extend_from_slice(&frame[..samples]);
        if stream.pcm.len() < LONGEST {
            return None;
        }
        Some(Utterance { user_id, pcm: std::mem::take(&mut stream.pcm) })
    }

    /// One line on what arrived since the last one, at most every [`REPORT_EVERY`] and only when
    /// something did. A listener that hears nobody says why here: no packets at all, packets
    /// from streams without a name, or audio that would not decode.
    pub(crate) fn report(&mut self, now: Instant) -> Option<String> {
        if self.tally.packets == 0 || self.reported.is_some_and(|at| now.duration_since(at) < REPORT_EVERY) {
            return None;
        }
        self.reported = Some(now);
        let tally = std::mem::take(&mut self.tally);
        let strangers: Vec<String> = tally
            .strangers
            .iter()
            .map(|(ssrc, (count, bytes, kind))| {
                format!("ssrc {ssrc}: {count} packets, type {kind}, {} bytes each", bytes / count)
            })
            .collect();
        let named: Vec<String> = self.speakers.iter().map(|(ssrc, user)| format!("{ssrc}={user}")).collect();
        Some(format!(
            "voice packets: {} received, {} decoded, {} from unnamed streams, {} from members not allowed, \
             {} silence, {} out of order, {} undecodable; {} streams named, {} members allowed; \
             unnamed [{}]; named [{}]",
            tally.packets,
            tally.decoded,
            tally.unnamed,
            tally.not_allowed,
            tally.silence,
            tally.out_of_order,
            tally.undecodable,
            self.speakers.len(),
            self.allowed.len(),
            strangers.join("; "),
            named.join(", "),
        ))
    }

    /// The utterances of everyone who has paused.
    pub(crate) fn sweep(&mut self, now: Instant) -> Vec<Utterance> {
        let paused: Vec<u32> = self
            .streams
            .iter()
            .filter(|(_, stream)| now.duration_since(stream.heard) >= PAUSE)
            .map(|(ssrc, _)| *ssrc)
            .collect();
        paused
            .into_iter()
            .filter_map(|ssrc| self.streams.remove(&ssrc))
            .filter(|stream| stream.pcm.len() >= SHORTEST)
            .map(|stream| Utterance { user_id: stream.user_id, pcm: stream.pcm })
            .collect()
    }
}

/// The receiving end of a call that is being listened to.
pub struct Listener {
    segmenter: Arc<Mutex<Segmenter>>,
    heard: tokio::sync::Mutex<mpsc::Receiver<Utterance>>,
}

impl std::fmt::Debug for Listener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Listener").finish_non_exhaustive()
    }
}

impl Listener {
    /// Starts the task that ends utterances, and returns the handler to give the driver.
    pub(crate) fn start(names: Names) -> (Self, Ear) {
        let segmenter = Arc::new(Mutex::new(Segmenter::default()));
        let (tx, rx) = mpsc::channel(BACKLOG);

        let (watched, out) = (Arc::clone(&segmenter), tx.clone());
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_millis(100));
            while !out.is_closed() {
                tick.tick().await;
                let finished = watched.lock().sweep(Instant::now());
                for utterance in finished {
                    let _ = out.try_send(utterance);
                }
            }
        });

        let ear = Ear { segmenter: Arc::clone(&segmenter), out: tx, names };
        (Self { segmenter, heard: tokio::sync::Mutex::new(rx) }, ear)
    }

    /// Replaces the members who may be heard. Everyone else's audio is dropped undecoded.
    pub fn allow(&self, users: impl IntoIterator<Item = u64>) {
        self.segmenter.lock().allow(users.into_iter().collect());
    }

    /// The next utterance, or `None` once the call is gone.
    pub async fn next(&self) -> Option<Utterance> {
        self.heard.lock().await.recv().await
    }
}

/// Which member each audio stream belongs to, recorded for the whole life of a call so a
/// listener started later knows the members who were named before it.
#[derive(Clone, Default, Debug)]
pub(crate) struct Names(Arc<Mutex<HashMap<u32, u64>>>);

impl Names {
    pub(crate) fn of(&self, ssrc: u32) -> Option<u64> {
        self.0.lock().get(&ssrc).copied()
    }
}

#[async_trait]
impl EventHandler for Names {
    async fn act(&self, ctx: &EventContext<'_>) -> Option<Event> {
        match ctx {
            EventContext::SpeakingStateUpdate(speaking) => {
                if let Some(user) = speaking.user_id {
                    self.0.lock().insert(speaking.ssrc, user.0);
                }
            }
            EventContext::ClientDisconnect(gone) => self.0.lock().retain(|_, user_id| *user_id != gone.user_id.0),
            _ => {}
        }
        None
    }
}

/// Feeds the driver's events to the segmenter.
#[derive(Clone)]
pub(crate) struct Ear {
    segmenter: Arc<Mutex<Segmenter>>,
    out: mpsc::Sender<Utterance>,
    /// The call's own record of stream names. Discord names the members already in a channel
    /// just as the bot joins, and that can reach the call before or after this listener is
    /// attached, so a stream nobody here has named yet is looked up there.
    names: Names,
}

#[async_trait]
impl EventHandler for Ear {
    async fn act(&self, ctx: &EventContext<'_>) -> Option<Event> {
        match ctx {
            EventContext::SpeakingStateUpdate(speaking) => {
                if let Some(user) = speaking.user_id {
                    self.segmenter.lock().identify(speaking.ssrc, user.0);
                    tracing::info!(ssrc = speaking.ssrc, user = user.0, "voice stream named");
                }
            }
            EventContext::ClientDisconnect(gone) => self.segmenter.lock().forget(gone.user_id.0),
            EventContext::RtpPacket(data) => {
                let rtp = data.rtp();
                let body = rtp.payload();
                let opus = body.get(data.payload_offset..body.len().saturating_sub(data.payload_end_pad))?;
                let now = Instant::now();
                let ssrc = rtp.get_ssrc();
                let (utterance, report) = {
                    let mut segmenter = self.segmenter.lock();
                    if !segmenter.knows(ssrc)
                        && let Some(user_id) = self.names.of(ssrc)
                    {
                        segmenter.identify(ssrc, user_id);
                        tracing::info!(ssrc, user = user_id, "voice stream named from the call's record");
                    }
                    (
                        segmenter.packet_of(
                            rtp.get_ssrc(),
                            rtp.get_sequence().into(),
                            rtp.packet().get(1).map_or(0, |byte| byte & 0x7f),
                            opus,
                            now,
                        ),
                        segmenter.report(now),
                    )
                };
                if let Some(line) = report {
                    tracing::info!("{line}");
                }
                if let Some(utterance) = utterance {
                    let _ = self.out.try_send(utterance);
                }
            }
            _ => {}
        }
        None
    }
}

#[cfg(test)]
#[allow(clippy::cast_precision_loss, clippy::cast_possible_truncation)]
mod tests {
    use opus2::{Application, Encoder};

    use super::*;

    const ALICE: u64 = 1;
    const BOB: u64 = 2;

    /// 20 ms Opus frames of a 440 Hz tone, enough of them to last `millis`.
    fn speech(millis: usize) -> Vec<Vec<u8>> {
        let mut encoder = Encoder::new(SAMPLE_RATE, Channels::Mono, Application::Voip).unwrap();
        (0..millis / 20)
            .map(|frame| {
                let pcm: Vec<i16> = (0..320)
                    .map(|i| {
                        let t = (frame * 320 + i) as f32 / SAMPLE_RATE as f32;
                        ((t * 440.0 * std::f32::consts::TAU).sin() * 8000.0) as i16
                    })
                    .collect();
                encoder.encode_vec(&pcm, 400).unwrap()
            })
            .collect()
    }

    fn say(segmenter: &mut Segmenter, ssrc: u32, frames: &[Vec<u8>], at: Instant) -> Vec<Utterance> {
        let mut cut = Vec::new();
        for (sequence, frame) in frames.iter().enumerate() {
            cut.extend(segmenter.packet(ssrc, sequence as u16 + 1, frame, at));
        }
        cut
    }

    #[test]
    fn hears_only_members_who_were_allowed() {
        let start = Instant::now();
        let mut segmenter = Segmenter::default();
        segmenter.identify(10, ALICE);
        segmenter.identify(20, BOB);
        segmenter.allow(HashSet::from([ALICE]));

        let frames = speech(1000);
        say(&mut segmenter, 10, &frames, start);
        say(&mut segmenter, 20, &frames, start);
        let heard = segmenter.sweep(start + PAUSE);

        assert_eq!(heard.len(), 1);
        assert_eq!(heard[0].user_id, ALICE);
        assert_eq!(heard[0].pcm.len(), SAMPLE_RATE as usize);
    }

    #[test]
    fn nobody_is_heard_by_default_or_before_they_are_identified() {
        let start = Instant::now();
        let mut segmenter = Segmenter::default();
        segmenter.identify(10, ALICE);
        say(&mut segmenter, 10, &speech(1000), start);
        assert!(segmenter.sweep(start + PAUSE).is_empty());

        segmenter.allow(HashSet::from([BOB]));
        say(&mut segmenter, 20, &speech(1000), start);
        assert!(segmenter.sweep(start + PAUSE).is_empty());
    }

    #[test]
    fn withdrawing_discards_speech_in_progress() {
        let start = Instant::now();
        let mut segmenter = Segmenter::default();
        segmenter.identify(10, ALICE);
        segmenter.allow(HashSet::from([ALICE]));
        say(&mut segmenter, 10, &speech(1000), start);

        segmenter.allow(HashSet::new());

        assert!(segmenter.sweep(start + PAUSE).is_empty());
    }

    #[test]
    fn an_utterance_ends_at_a_pause_and_not_before() {
        let start = Instant::now();
        let mut segmenter = Segmenter::default();
        segmenter.identify(10, ALICE);
        segmenter.allow(HashSet::from([ALICE]));
        say(&mut segmenter, 10, &speech(1000), start);

        assert!(segmenter.sweep(start + PAUSE / 2).is_empty());
        assert_eq!(segmenter.sweep(start + PAUSE).len(), 1);
        assert!(segmenter.sweep(start + PAUSE * 2).is_empty());
    }

    #[test]
    fn short_noises_and_late_packets_are_dropped() {
        let start = Instant::now();
        let mut segmenter = Segmenter::default();
        segmenter.identify(10, ALICE);
        segmenter.allow(HashSet::from([ALICE]));

        say(&mut segmenter, 10, &speech(100), start);
        assert!(segmenter.sweep(start + PAUSE).is_empty());

        let frames = speech(1000);
        say(&mut segmenter, 10, &frames, start);
        say(&mut segmenter, 10, &frames, start);
        assert_eq!(segmenter.sweep(start + PAUSE)[0].pcm.len(), SAMPLE_RATE as usize);
    }

    #[test]
    fn someone_who_never_pauses_is_cut() {
        let start = Instant::now();
        let mut segmenter = Segmenter::default();
        segmenter.identify(10, ALICE);
        segmenter.allow(HashSet::from([ALICE]));

        let cut = say(&mut segmenter, 10, &speech(16_000), start);

        assert_eq!(cut.len(), 1);
        assert_eq!(cut[0].pcm.len(), LONGEST);
    }
}
