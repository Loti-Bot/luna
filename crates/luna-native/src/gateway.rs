use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use luna_core::cluster::redis_backend::RedisIdentifyGate;
use luna_core::gateway::inflate::Compression;
use luna_core::gateway::{
    IdentifyGate, LocalIdentifyGate, ManagerConfig, MessageRule, SessionStartLimit, SessionState as CoreSession,
    ShardEvent, ShardManager as Core,
};

use crate::cache::Cache;
use crate::errors::GatewayError;
use crate::redis::RedisStore;

#[pyclass(frozen, from_py_object, module = "luna._native")]
#[derive(Clone)]
pub struct SessionState {
    pub(crate) inner: CoreSession,
}

#[pymethods]
impl SessionState {
    #[new]
    fn new(shard_id: u32, shard_count: u32, session_id: String, resume_url: String, sequence: u64) -> Self {
        Self { inner: CoreSession { shard_id, shard_count, session_id, resume_url, sequence } }
    }

    #[getter]
    fn shard_id(&self) -> u32 {
        self.inner.shard_id
    }

    #[getter]
    fn shard_count(&self) -> u32 {
        self.inner.shard_count
    }

    #[getter]
    fn session_id(&self) -> String {
        self.inner.session_id.clone()
    }

    #[getter]
    fn resume_url(&self) -> String {
        self.inner.resume_url.clone()
    }

    #[getter]
    fn sequence(&self) -> u64 {
        self.inner.sequence
    }

    fn to_json(&self) -> String {
        serde_json::to_string(&self.inner).unwrap_or_default()
    }

    #[staticmethod]
    fn from_json(data: &str) -> PyResult<Self> {
        serde_json::from_str(data).map(|inner| Self { inner }).map_err(|error| PyValueError::new_err(error.to_string()))
    }

    fn __repr__(&self) -> String {
        format!(
            "SessionState(shard={}/{}, sequence={})",
            self.inner.shard_id, self.inner.shard_count, self.inner.sequence
        )
    }
}

/// One item from the merged shard stream: a dispatch, or a shard status change.
#[pyclass(frozen, module = "luna._native")]
pub struct GatewayEvent {
    #[pyo3(get)]
    shard_id: u32,
    #[pyo3(get)]
    is_dispatch: bool,
    /// Dispatch name (`MESSAGE_CREATE`) or status (`ready`, `reconnecting`, ...).
    #[pyo3(get)]
    name: String,
    #[pyo3(get)]
    sequence: Option<u64>,
    #[pyo3(get)]
    detail: Option<String>,
    data: Option<Box<serde_json::value::RawValue>>,
}

#[pymethods]
impl GatewayEvent {
    #[getter]
    fn data<'py>(&self, py: Python<'py>) -> Option<Bound<'py, PyBytes>> {
        self.data.as_ref().map(|json| PyBytes::new(py, json.get().as_bytes()))
    }

    fn __repr__(&self) -> String {
        format!("GatewayEvent(shard_id={}, name={:?}, sequence={:?})", self.shard_id, self.name, self.sequence)
    }
}

impl From<ShardEvent> for GatewayEvent {
    fn from(event: ShardEvent) -> Self {
        match event {
            ShardEvent::Dispatch { shard_id, name, seq, data } => Self {
                shard_id,
                is_dispatch: true,
                name: name.into(),
                sequence: Some(seq),
                detail: None,
                data: Some(data),
            },
            ShardEvent::Status { shard_id, status, detail } => Self {
                shard_id,
                is_dispatch: false,
                name: status.as_str().to_owned(),
                sequence: None,
                detail,
                data: None,
            },
        }
    }
}

#[pyclass(frozen, module = "luna._native", get_all)]
pub struct ShardInfo {
    shard_id: u32,
    status: &'static str,
    latency: Option<f64>,
    session: Option<SessionState>,
}

#[pyclass(frozen, module = "luna._native")]
pub struct ShardManager {
    inner: Arc<Core>,
}

fn to_py_err(error: luna_core::gateway::ManagerError) -> PyErr {
    GatewayError::new_err(error.to_string())
}

fn identify_gate(limit: SessionStartLimit, identify_reserve: u32, redis: Option<&RedisStore>) -> Arc<dyn IdentifyGate> {
    match redis {
        Some(store) => Arc::new(RedisIdentifyGate::new(store.inner.clone(), limit, identify_reserve)),
        None => Arc::new(LocalIdentifyGate::new(limit, identify_reserve)),
    }
}

fn parse_compression(compress: bool, compression: &str) -> PyResult<Compression> {
    match (compress, compression) {
        (false, _) => Ok(Compression::None),
        (true, "zlib-stream") => Ok(Compression::Zlib),
        (true, "zstd-stream") => Ok(Compression::Zstd),
        _ => Err(PyValueError::new_err("compression must be zlib-stream or zstd-stream")),
    }
}

#[pymethods]
impl ShardManager {
    #[new]
    #[pyo3(signature = (
        token, intents, shard_ids, shard_count, *, gateway_url, max_concurrency = 1, session_start_total = 1000,
        session_start_remaining = 1000, session_start_reset_after = 0.0, identify_reserve = 10, large_threshold = 250,
        presence = None, compress = true, compression = "zlib-stream",
        max_message_size = 128 * 1024 * 1024, event_buffer = 8192, cache = None, redis = None,
    ))]
    #[expect(clippy::too_many_arguments)]
    fn new(
        token: &str,
        intents: u64,
        shard_ids: Vec<u32>,
        shard_count: u32,
        gateway_url: &str,
        max_concurrency: u32,
        session_start_total: u32,
        session_start_remaining: u32,
        session_start_reset_after: f64,
        identify_reserve: u32,
        large_threshold: u8,
        presence: Option<String>,
        compress: bool,
        compression: &str,
        max_message_size: usize,
        event_buffer: usize,
        cache: Option<&Cache>,
        redis: Option<&RedisStore>,
    ) -> PyResult<Self> {
        let token = token.trim();
        let token = token.strip_prefix("Bot ").unwrap_or(token);
        if token.is_empty() {
            return Err(PyValueError::new_err("token is empty"));
        }
        if !(50..=250).contains(&large_threshold) {
            return Err(PyValueError::new_err("large_threshold must be between 50 and 250"));
        }
        if let Some(presence) = &presence {
            serde_json::from_str::<serde_json::Value>(presence)
                .map_err(|error| PyValueError::new_err(format!("presence is not JSON: {error}")))?;
        }
        if !session_start_reset_after.is_finite() || session_start_reset_after < 0.0 {
            return Err(PyValueError::new_err("session_start_reset_after must be a non-negative number of seconds"));
        }

        let limit = SessionStartLimit {
            total: session_start_total,
            remaining: session_start_remaining,
            reset_after: Duration::from_secs_f64(session_start_reset_after),
            max_concurrency,
        };
        let gate = identify_gate(limit, identify_reserve, redis);
        let compression = parse_compression(compress, compression)?;
        if max_message_size == 0 {
            return Err(PyValueError::new_err("max_message_size must be positive"));
        }

        let config = ManagerConfig {
            token: token.into(),
            intents,
            shard_ids,
            shard_count,
            gateway_url: gateway_url.into(),
            large_threshold,
            presence: presence.map(Into::into),
            compression,
            max_message_size,
            event_buffer,
        };
        let inner = Core::new(config, gate, cache.map(|cache| Arc::clone(&cache.inner))).map_err(to_py_err)?;

        Ok(Self { inner })
    }

    #[pyo3(signature = (sessions = Vec::new()))]
    fn start(&self, sessions: Vec<SessionState>) -> PyResult<()> {
        let _guard = pyo3_async_runtimes::tokio::get_runtime().enter();
        self.inner.start(sessions.into_iter().map(|session| session.inner).collect()).map_err(to_py_err)
    }

    /// Waits for at least one event. An empty list means every shard has stopped.
    #[pyo3(signature = (max_events = 512))]
    fn next_events<'py>(&self, py: Python<'py>, max_events: usize) -> PyResult<Bound<'py, PyAny>> {
        let inner = Arc::clone(&self.inner);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let events = inner.recv_batch(max_events).await;
            Ok(events.into_iter().map(GatewayEvent::from).collect::<Vec<_>>())
        })
    }

    fn send(&self, shard_id: u32, payload: String) -> PyResult<()> {
        self.inner.send(shard_id, payload).map_err(to_py_err)
    }

    fn freeze<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = Arc::clone(&self.inner);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            Ok(inner.freeze().await.into_iter().map(|inner| SessionState { inner }).collect::<Vec<_>>())
        })
    }

    fn shutdown<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let inner = Arc::clone(&self.inner);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            inner.shutdown().await;
            Ok(())
        })
    }

    fn shards(&self) -> Vec<ShardInfo> {
        self.inner
            .summaries()
            .into_iter()
            .map(|summary| ShardInfo {
                shard_id: summary.shard_id,
                status: summary.status.as_str(),
                latency: summary.latency.map(|latency| latency.as_secs_f64()),
                session: summary.session.map(|inner| SessionState { inner }),
            })
            .collect()
    }

    /// Restricts which dispatches are delivered. `None` delivers all of them.
    #[pyo3(signature = (names))]
    fn set_event_names(&self, names: Option<Vec<String>>) {
        let names = names.map(|names| names.into_iter().map(String::into_boxed_str).collect::<HashSet<_>>());
        self.inner.set_event_names(names);
    }

    /// Drops `MESSAGE_CREATE` events no prefix command could match. `prefixes=None` means
    /// prefixes are resolved per message; only bot, webhook and empty messages are dropped then.
    #[pyo3(signature = (prefixes, *, mention))]
    fn set_message_filter(&self, prefixes: Option<Vec<String>>, mention: bool) {
        let prefixes = prefixes.map(|prefixes| prefixes.into_iter().map(String::into_boxed_str).collect());
        self.inner.set_message_rule(Some(MessageRule { prefixes, mention }));
    }

    fn clear_message_filter(&self) {
        self.inner.set_message_rule(None);
    }

    /// `(name, received, forwarded)` per dispatch name since the manager was created.
    fn event_counts(&self) -> Vec<(String, u64, u64)> {
        self.inner.event_counts().into_iter().map(|count| (count.name, count.received, count.forwarded)).collect()
    }

    fn set_dispatch(&self, enabled: bool) {
        self.inner.filter().set_dispatch(enabled);
    }

    fn shard_for_guild(&self, guild_id: u64) -> u32 {
        self.inner.shard_for_guild(guild_id)
    }
}
