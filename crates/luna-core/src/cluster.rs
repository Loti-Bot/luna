//! Shard placement across clusters, and Redis-backed coordination between processes.

/// Splits `0..total_shards` into contiguous ranges, one per cluster.
///
/// Ranges are aligned to `max_concurrency` where possible, so each cluster's shards sit in
/// whole identify buckets and clusters can identify in parallel without contending.
#[must_use]
pub fn plan(total_shards: u32, cluster_count: u32, max_concurrency: u32) -> Vec<Vec<u32>> {
    let cluster_count = cluster_count.clamp(1, total_shards.max(1));
    let bucket_size = max_concurrency.max(1);
    let bucket_count = total_shards.div_ceil(bucket_size);

    // With fewer buckets than clusters, whole buckets would leave some clusters without shards.
    let (unit_count, unit_size) =
        if bucket_count >= cluster_count { (bucket_count, bucket_size) } else { (total_shards, 1) };
    let units_per_cluster = unit_count / cluster_count;
    let remainder = unit_count % cluster_count;

    let mut first_shard = 0;
    let mut clusters = Vec::with_capacity(cluster_count as usize);

    for cluster_index in 0..cluster_count {
        let shard_count = (units_per_cluster + u32::from(cluster_index < remainder)) * unit_size;
        let end_shard = (first_shard + shard_count).min(total_shards);

        clusters.push((first_shard..end_shard).collect());
        first_shard = end_shard;
    }

    clusters
}

#[cfg(feature = "redis")]
pub mod redis_backend {
    //! Coordination through Redis for bots whose shards run in several processes or hosts.
    //!
    //! `rediss://` verifies the server certificate and hostname against `WebPKI` roots.

    use std::time::Duration;

    use redis::AsyncCommands;
    use redis::aio::{ConnectionManager, ConnectionManagerConfig};

    use crate::gateway::SessionState;
    use crate::gateway::identify::{GateError, GateFuture, IDENTIFY_INTERVAL, IdentifyGate, SessionStartLimit};

    /// `KEYS[1]` is the counter; `ARGV` is its initial value, its lifetime in ms and the reserve.
    /// Returns the remaining count, or -1 when only the reserve is left.
    const TAKE_SESSION_START: &str = r"
        local v = redis.call('GET', KEYS[1])
        if not v then
            redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
            v = ARGV[1]
        end
        if tonumber(v) <= tonumber(ARGV[3]) then return -1 end
        return redis.call('DECR', KEYS[1])
    ";

    #[derive(Debug, thiserror::Error)]
    pub enum RedisError {
        #[error("redis: {0}")]
        Redis(#[from] redis::RedisError),
        #[error("invalid key prefix {0:?}: use letters, digits, ':', '-' or '_'")]
        Prefix(String),
        #[error("stored session is malformed")]
        Malformed,
    }

    #[derive(Clone)]
    pub struct RedisStore {
        conn: ConnectionManager,
        prefix: String,
    }

    impl std::fmt::Debug for RedisStore {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("RedisStore").field("prefix", &self.prefix).finish_non_exhaustive()
        }
    }

    impl RedisStore {
        pub async fn connect(url: &str, prefix: &str) -> Result<Self, RedisError> {
            crate::install_crypto_provider();
            if prefix.is_empty()
                || !prefix.bytes().all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b':' | b'-' | b'_'))
            {
                return Err(RedisError::Prefix(prefix.to_owned()));
            }

            let client = redis::Client::open(url)?;
            let config = ConnectionManagerConfig::new()
                // The default 500 ms fails writes on a brief stall, such as a disk flush on the Redis host.
                .set_response_timeout(Some(Duration::from_secs(5)))
                .set_connection_timeout(Some(Duration::from_secs(5)));
            let conn = ConnectionManager::new_with_config(client, config).await?;

            Ok(Self { conn, prefix: prefix.to_owned() })
        }

        fn key(&self, parts: &str) -> String {
            format!("{}:{parts}", self.prefix)
        }

        pub async fn put_bytes(&self, name: &str, value: &[u8], ttl: Option<Duration>) -> Result<(), RedisError> {
            let mut conn = self.conn.clone();
            let key = self.key(&format!("blob:{name}"));

            match ttl {
                Some(ttl) => conn.set_ex::<_, _, ()>(key, value, ttl.as_secs().max(1)).await?,
                None => conn.set::<_, _, ()>(key, value).await?,
            }

            Ok(())
        }

        pub async fn get_bytes(&self, name: &str) -> Result<Option<Vec<u8>>, RedisError> {
            let mut conn = self.conn.clone();
            Ok(conn.get(self.key(&format!("blob:{name}"))).await?)
        }

        pub async fn delete_bytes(&self, name: &str) -> Result<(), RedisError> {
            let mut conn = self.conn.clone();
            conn.del::<_, ()>(self.key(&format!("blob:{name}"))).await?;
            Ok(())
        }

        /// The sessions expire after 10 minutes, since Discord keeps a disconnected session resumable
        /// only for a short time.
        pub async fn save_sessions(&self, sessions: &[SessionState]) -> Result<(), RedisError> {
            let mut conn = self.conn.clone();
            let mut pipe = redis::pipe();

            for session in sessions {
                let key = self.key(&format!("session:{}:{}", session.shard_count, session.shard_id));
                let json = serde_json::to_string(session).map_err(|_| RedisError::Malformed)?;
                pipe.set_ex(key, json, 600).ignore();
            }

            pipe.query_async::<()>(&mut conn).await?;
            Ok(())
        }

        /// Removes and returns the stored sessions for these shards, so two processes cannot
        /// both resume the same session.
        pub async fn take_sessions(
            &self,
            shard_ids: &[u32],
            shard_count: u32,
        ) -> Result<Vec<SessionState>, RedisError> {
            let mut conn = self.conn.clone();
            let mut sessions = Vec::new();

            for shard_id in shard_ids {
                let stored: Option<String> = redis::cmd("GETDEL")
                    .arg(self.key(&format!("session:{shard_count}:{shard_id}")))
                    .query_async(&mut conn)
                    .await?;
                let Some(json) = stored else { continue };

                let session: SessionState = serde_json::from_str(&json).map_err(|_| RedisError::Malformed)?;
                if session.shard_id == *shard_id && session.shard_count == shard_count {
                    sessions.push(session);
                }
            }

            Ok(sessions)
        }

        pub async fn publish(&self, channel: &str, message: &str) -> Result<(), RedisError> {
            let mut conn = self.conn.clone();
            conn.publish::<_, _, ()>(self.key(&format!("chan:{channel}")), message).await?;
            Ok(())
        }
    }

    /// Identify gate shared by every process using the same Redis and prefix.
    #[derive(Debug)]
    pub struct RedisIdentifyGate {
        store: RedisStore,
        limit: SessionStartLimit,
        reserve: u32,
        reset_at: tokio::time::Instant,
    }

    impl RedisIdentifyGate {
        #[must_use]
        pub fn new(store: RedisStore, limit: SessionStartLimit, reserve: u32) -> Self {
            let reset_at = tokio::time::Instant::now() + limit.reset_after;
            Self { store, limit, reserve, reset_at }
        }

        /// The count and lifetime to give the counter when no process has it. `limit` was read when
        /// this process started, possibly days ago, so it only counts until Discord's window ends.
        fn seed(&self) -> (u32, Duration) {
            let now = tokio::time::Instant::now();
            if now >= self.reset_at {
                return (self.limit.total, Duration::from_hours(24));
            }

            (self.limit.remaining, self.reset_at - now)
        }

        async fn acquire_inner(&self, shard_id: u32) -> Result<(), GateError> {
            let mut conn = self.store.conn.clone();
            self.wait_for_identify_slot(&mut conn, shard_id).await?;

            let counter_key = self.store.key("session_starts");
            let (seed, lifetime) = self.seed();
            let remaining: i64 = redis::Script::new(TAKE_SESSION_START)
                .key(&counter_key)
                .arg(seed)
                .arg(u64::try_from(lifetime.as_millis()).unwrap_or(86_400_000).max(1))
                .arg(self.reserve)
                .invoke_async(&mut conn)
                .await
                .map_err(backend_error)?;
            if remaining >= 0 {
                return Ok(());
            }

            let ttl_ms: i64 =
                redis::cmd("PTTL").arg(&counter_key).query_async(&mut conn).await.map_err(backend_error)?;
            Err(GateError::DailyLimit {
                remaining: self.reserve,
                reserve: self.reserve,
                reset_in: Duration::from_millis(u64::try_from(ttl_ms).unwrap_or(60_000)),
            })
        }

        /// Discord allows one identify per bucket and interval, so the bucket's key is held that long.
        async fn wait_for_identify_slot(&self, conn: &mut ConnectionManager, shard_id: u32) -> Result<(), GateError> {
            let bucket = shard_id % self.limit.max_concurrency.max(1);
            let key = self.store.key(&format!("identify:{bucket}"));
            let interval_ms = u64::try_from(IDENTIFY_INTERVAL.as_millis()).unwrap_or(5000);

            loop {
                let acquired: Option<String> = redis::cmd("SET")
                    .arg(&key)
                    .arg(shard_id)
                    .arg("NX")
                    .arg("PX")
                    .arg(interval_ms)
                    .query_async(conn)
                    .await
                    .map_err(backend_error)?;
                if acquired.is_some() {
                    return Ok(());
                }

                let ttl_ms: i64 = redis::cmd("PTTL").arg(&key).query_async(conn).await.map_err(backend_error)?;
                let wait_ms = u64::try_from(ttl_ms).unwrap_or(50).clamp(50, interval_ms);
                tokio::time::sleep(Duration::from_millis(wait_ms)).await;
            }
        }
    }

    #[expect(clippy::needless_pass_by_value, reason = "passed to map_err by name")]
    fn backend_error(error: redis::RedisError) -> GateError {
        GateError::Backend(error.to_string())
    }

    impl IdentifyGate for RedisIdentifyGate {
        fn acquire(&self, shard_id: u32) -> GateFuture<'_> {
            Box::pin(self.acquire_inner(shard_id))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aligned_to_buckets() {
        let clusters = plan(64, 4, 16);
        assert_eq!(clusters.len(), 4);
        assert_eq!(clusters[0], (0..16).collect::<Vec<_>>());
        assert_eq!(clusters[3], (48..64).collect::<Vec<_>>());
    }

    #[test]
    fn uneven_and_small() {
        assert_eq!(plan(10, 3, 1).iter().map(Vec::len).collect::<Vec<_>>(), vec![4, 3, 3]);
        assert_eq!(plan(4, 2, 16), vec![vec![0, 1], vec![2, 3]]);
        assert_eq!(plan(2, 8, 1).len(), 2);

        let all: Vec<u32> = plan(37, 5, 4).into_iter().flatten().collect();
        assert_eq!(all, (0..37).collect::<Vec<_>>());
    }
}
