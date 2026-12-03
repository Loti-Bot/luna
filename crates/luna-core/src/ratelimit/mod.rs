//! Client-side enforcement of Discord's REST limits.
//!
//! Three independent limits apply to every request
//! (<https://docs.discord.com/developers/topics/rate-limits>):
//!
//! * per-route buckets, learned from `X-RateLimit-*` response headers ([`bucket`]);
//! * the global limit of 50 requests per second per bot ([`global`]);
//! * the invalid request limit: 10,000 responses with status 401, 403 or 429 within
//!   10 minutes gets the IP temporarily banned by Cloudflare ([`invalid`]).

pub mod bucket;
pub mod global;
pub mod invalid;
pub mod route;

pub use bucket::{BucketHeaders, Buckets};
pub use global::{GlobalLimiter, GlobalStats, Lane, LaneStats};
pub use invalid::{GuardState, InvalidKind, InvalidRequestConfig, InvalidRequestGuard, InvalidSnapshot};
pub use route::{Route, RouteError};
