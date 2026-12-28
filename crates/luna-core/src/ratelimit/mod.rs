//! Client-side enforcement of Discord's REST limits: per-route buckets, requests per second and
//! invalid requests (<https://docs.discord.com/developers/topics/rate-limits>).

pub mod bucket;
pub mod global;
pub mod invalid;
pub mod route;

pub use bucket::{BucketHeaders, Buckets};
pub use global::{GlobalLimiter, GlobalStats, Lane, LaneStats};
pub use invalid::{GuardState, InvalidKind, InvalidRequestConfig, InvalidRequestGuard, InvalidSnapshot};
pub use route::{Route, RouteError};
