//! Gateway connections. <https://docs.discord.com/developers/events/gateway>

pub mod close;
pub mod counts;
pub mod filter;
pub mod identify;
pub mod inflate;
pub mod manager;
pub mod shard;

pub use counts::EventCount;
pub use filter::{EventFilter, MessageRule};
pub use identify::{GateError, IdentifyGate, LocalIdentifyGate, SessionStartLimit};
pub use manager::{ManagerConfig, ManagerError, ShardManager, ShardSummary, shard_for_guild};
pub use shard::{SessionState, ShardEvent, ShardStatus};
