use std::collections::HashSet;
use std::time::Duration;

/// Limits for one kind of cached resource.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResourcePolicy {
    pub enabled: bool,
    /// When exceeded, the least recently used sixteenth of the entries is evicted.
    pub max_entries: Option<usize>,
    /// Entries not written for this long are dropped on read and by [`super::Cache::sweep`].
    pub ttl: Option<Duration>,
}

impl ResourcePolicy {
    pub const UNBOUNDED: Self = Self { enabled: true, max_entries: None, ttl: None };
    pub const DISABLED: Self = Self { enabled: false, max_entries: None, ttl: None };

    #[must_use]
    pub const fn bounded(max_entries: usize) -> Self {
        Self { enabled: true, max_entries: Some(max_entries), ttl: None }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CachePolicy {
    pub guilds: ResourcePolicy,
    pub channels: ResourcePolicy,
    pub roles: ResourcePolicy,
    pub emojis: ResourcePolicy,
    pub users: ResourcePolicy,
    pub members: ResourcePolicy,
    pub messages: ResourcePolicy,
    pub voice_states: ResourcePolicy,
    /// Oldest messages in a channel are dropped beyond this many.
    pub messages_per_channel: Option<usize>,
    /// Only cache members of these guilds. `None` caches members of every guild.
    pub member_guilds: Option<HashSet<u64>>,
    /// Message content is usually the largest field and is often not needed after dispatch.
    pub message_content: bool,
}

impl Default for CachePolicy {
    fn default() -> Self {
        Self {
            guilds: ResourcePolicy::UNBOUNDED,
            channels: ResourcePolicy::UNBOUNDED,
            roles: ResourcePolicy::UNBOUNDED,
            emojis: ResourcePolicy::UNBOUNDED,
            users: ResourcePolicy::bounded(100_000),
            members: ResourcePolicy::bounded(100_000),
            messages: ResourcePolicy { enabled: true, max_entries: Some(10_000), ttl: Some(Duration::from_secs(3600)) },
            voice_states: ResourcePolicy::UNBOUNDED,
            messages_per_channel: Some(50),
            member_guilds: None,
            message_content: true,
        }
    }
}

impl CachePolicy {
    /// Guilds, channels and roles only: enough for permission checks with minimal memory.
    #[must_use]
    pub fn minimal() -> Self {
        Self {
            emojis: ResourcePolicy::DISABLED,
            users: ResourcePolicy::DISABLED,
            members: ResourcePolicy::DISABLED,
            messages: ResourcePolicy::DISABLED,
            voice_states: ResourcePolicy::DISABLED,
            messages_per_channel: None,
            ..Self::default()
        }
    }
}
