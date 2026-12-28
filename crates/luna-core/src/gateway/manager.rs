//! Owns a set of shards in one process and merges their events into one stream.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use futures_util::future::join_all;
use parking_lot::Mutex;
use tokio::sync::{Mutex as AsyncMutex, mpsc, oneshot};
use tokio::task::JoinHandle;

use super::counts::{EventCount, EventCounts};
use super::filter::{EventFilter, MessageRule};
use super::identify::IdentifyGate;
use super::inflate::Compression;
use super::shard::{self, SessionState, ShardCommand, ShardConfig, ShardContext, ShardEvent, ShardInfo, ShardStatus};
use crate::cache::Cache;

#[derive(Clone)]
pub struct ManagerConfig {
    pub token: Arc<str>,
    pub intents: u64,
    pub shard_ids: Vec<u32>,
    pub shard_count: u32,
    pub gateway_url: Arc<str>,
    pub large_threshold: u8,
    pub presence: Option<Arc<str>>,
    pub compression: Compression,
    pub max_message_size: usize,
    /// Events buffered between the shards and the consumer before shards stop reading.
    pub event_buffer: usize,
}

impl std::fmt::Debug for ManagerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ManagerConfig")
            .field("shard_ids", &self.shard_ids)
            .field("shard_count", &self.shard_count)
            .field("intents", &self.intents)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ManagerError {
    #[error("shard {0} is not managed by this process")]
    UnknownShard(u32),
    #[error("shard {id} is outside the shard count {count}")]
    ShardOutOfRange { id: u32, count: u32 },
    #[error("session for shard {shard_id}/{count} does not match this manager's shard count {expected}")]
    SessionMismatch { shard_id: u32, count: u32, expected: u32 },
    #[error("the shard manager has already been started")]
    AlreadyStarted,
}

#[derive(Debug)]
struct Handle {
    commands: mpsc::UnboundedSender<ShardCommand>,
    info: Arc<ShardInfo>,
    task: JoinHandle<()>,
}

#[derive(Debug, Clone)]
pub struct ShardSummary {
    pub shard_id: u32,
    pub status: ShardStatus,
    pub latency: Option<Duration>,
    pub session: Option<SessionState>,
}

#[derive(Debug)]
pub struct ShardManager {
    config: ManagerConfig,
    gate: Arc<dyn IdentifyGate>,
    cache: Option<Arc<Cache>>,
    filter: Arc<EventFilter>,
    counts: Arc<EventCounts>,
    shards: Mutex<HashMap<u32, Handle>>,
    sender: Mutex<Option<mpsc::Sender<ShardEvent>>>,
    receiver: AsyncMutex<mpsc::Receiver<ShardEvent>>,
}

impl ShardManager {
    pub fn new(
        config: ManagerConfig,
        gate: Arc<dyn IdentifyGate>,
        cache: Option<Arc<Cache>>,
    ) -> Result<Arc<Self>, ManagerError> {
        crate::install_crypto_provider();
        if let Some(&id) = config.shard_ids.iter().find(|id| **id >= config.shard_count) {
            return Err(ManagerError::ShardOutOfRange { id, count: config.shard_count });
        }

        let (sender, receiver) = mpsc::channel(config.event_buffer.max(16));
        Ok(Arc::new(Self {
            config,
            gate,
            cache,
            filter: Arc::new(EventFilter::default()),
            counts: Arc::new(EventCounts::default()),
            shards: Mutex::new(HashMap::new()),
            sender: Mutex::new(Some(sender)),
            receiver: AsyncMutex::new(receiver),
        }))
    }

    #[must_use]
    pub fn filter(&self) -> &EventFilter {
        &self.filter
    }

    /// Spawns every shard. Shards with a matching entry in `sessions` resume instead of
    /// identifying, which is how a restarted process takes over without a new session.
    pub fn start(&self, sessions: Vec<SessionState>) -> Result<(), ManagerError> {
        let mut sessions_by_shard: HashMap<u32, SessionState> = HashMap::new();
        for session in sessions {
            if session.shard_count != self.config.shard_count {
                return Err(ManagerError::SessionMismatch {
                    shard_id: session.shard_id,
                    count: session.shard_count,
                    expected: self.config.shard_count,
                });
            }
            sessions_by_shard.insert(session.shard_id, session);
        }

        let Some(events) = self.sender.lock().clone() else { return Err(ManagerError::AlreadyStarted) };
        let mut shards = self.shards.lock();
        if !shards.is_empty() {
            return Err(ManagerError::AlreadyStarted);
        }

        let mut shard_ids = self.config.shard_ids.clone();
        shard_ids.sort_unstable();
        shard_ids.dedup();
        for shard_id in shard_ids {
            let handle = self.spawn_shard(shard_id, sessions_by_shard.remove(&shard_id), events.clone());
            shards.insert(shard_id, handle);
        }
        drop(shards);

        // Only shards hold senders now, so the stream ends once every shard has stopped.
        self.sender.lock().take();
        Ok(())
    }

    fn spawn_shard(&self, shard_id: u32, session: Option<SessionState>, events: mpsc::Sender<ShardEvent>) -> Handle {
        let (commands, command_receiver) = mpsc::unbounded_channel();
        let info = Arc::new(ShardInfo::default());
        let config = ShardConfig {
            token: Arc::clone(&self.config.token),
            intents: self.config.intents,
            shard_id,
            shard_count: self.config.shard_count,
            gateway_url: Arc::clone(&self.config.gateway_url),
            large_threshold: self.config.large_threshold,
            presence: self.config.presence.clone(),
            compression: self.config.compression,
            max_message_size: self.config.max_message_size,
        };
        let context = ShardContext {
            events,
            commands: command_receiver,
            cache: self.cache.clone(),
            filter: Arc::clone(&self.filter),
            counts: Arc::clone(&self.counts),
            info: Arc::clone(&info),
            gate: Arc::clone(&self.gate),
        };
        let task = tokio::spawn(shard::run(config, session, context));

        Handle { commands, info, task }
    }

    /// Waits for at least one event and returns up to `max`. Empty means every shard stopped.
    pub async fn recv_batch(&self, max: usize) -> Vec<ShardEvent> {
        let mut events = Vec::with_capacity(max.min(256));
        self.receiver.lock().await.recv_many(&mut events, max.max(1)).await;

        events
    }

    pub fn send(&self, shard_id: u32, payload: String) -> Result<(), ManagerError> {
        let shards = self.shards.lock();
        let handle = shards.get(&shard_id).ok_or(ManagerError::UnknownShard(shard_id))?;
        handle.commands.send(ShardCommand::Send(payload)).map_err(|_| ManagerError::UnknownShard(shard_id))
    }

    #[must_use]
    pub fn shard_for_guild(&self, guild_id: u64) -> u32 {
        shard_for_guild(guild_id, self.config.shard_count)
    }

    #[must_use]
    pub fn summaries(&self) -> Vec<ShardSummary> {
        let shards = self.shards.lock();
        let mut summaries: Vec<ShardSummary> = shards
            .iter()
            .map(|(shard_id, handle)| ShardSummary {
                shard_id: *shard_id,
                status: handle.info.status(),
                latency: handle.info.latency(),
                session: handle.info.session(),
            })
            .collect();
        summaries.sort_unstable_by_key(|summary| summary.shard_id);

        summaries
    }

    /// Stops every shard without ending its session and returns the resumable states.
    ///
    /// Each state's sequence is the last event delivered to the consumer, so events still in
    /// flight are replayed by Discord to whichever process resumes next. Events already in the
    /// channel must still be drained by this process.
    pub async fn freeze(&self) -> Vec<SessionState> {
        let replies: Vec<oneshot::Receiver<Option<SessionState>>> = {
            let shards = self.shards.lock();
            shards
                .values()
                .filter_map(|handle| {
                    let (reply, frozen) = oneshot::channel();
                    handle.commands.send(ShardCommand::Freeze(reply)).ok().map(|()| frozen)
                })
                .collect()
        };

        let mut sessions: Vec<SessionState> =
            join_all(replies).await.into_iter().filter_map(|reply| reply.ok().flatten()).collect();
        sessions.sort_unstable_by_key(|session| session.shard_id);

        sessions
    }

    /// Closes every shard with code 1000, ending the sessions.
    pub async fn shutdown(&self) {
        let (replies, tasks): (Vec<_>, Vec<_>) = {
            let mut shards = self.shards.lock();
            shards
                .drain()
                .map(|(_, handle)| {
                    let (reply, closed) = oneshot::channel();
                    let _ = handle.commands.send(ShardCommand::Shutdown(reply));
                    (closed, handle.task)
                })
                .unzip()
        };

        // One deadline for all shards; waiting on each in turn made shutdown take 5s per stuck shard.
        let _ = tokio::time::timeout(Duration::from_secs(5), join_all(replies)).await;
        for task in &tasks {
            task.abort();
        }
        // Awaiting the aborted tasks means none outlive shutdown, even one that ignored the request.
        let _ = join_all(tasks).await;
    }

    pub fn set_event_names(&self, names: Option<HashSet<Box<str>>>) {
        self.filter.set_names(names);
    }

    pub fn set_message_rule(&self, rule: Option<MessageRule>) {
        self.filter.set_message_rule(rule);
    }

    #[must_use]
    pub fn event_counts(&self) -> Vec<EventCount> {
        self.counts.snapshot()
    }
}

/// `(guild_id >> 22) % shard_count`, from Discord's sharding docs.
#[must_use]
pub fn shard_for_guild(guild_id: u64, shard_count: u32) -> u32 {
    u32::try_from((guild_id >> 22) % u64::from(shard_count.max(1))).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn guild_to_shard() {
        assert_eq!(shard_for_guild(41_771_983_423_143_937, 1), 0);
        assert_eq!(
            shard_for_guild(41_771_983_423_143_937, 16),
            u32::try_from((41_771_983_423_143_937u64 >> 22) % 16).unwrap()
        );
    }
}
