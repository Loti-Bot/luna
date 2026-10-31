use std::path::PathBuf;
use std::sync::Arc;

use pyo3::prelude::*;
use pyo3::types::PyBytes;

use luna_core::snapshot::{self, SnapshotData};

use crate::cache::Cache;
use crate::errors::SnapshotError;
use crate::gateway::SessionState;

#[pyclass(frozen, module = "luna._native", get_all)]
pub struct SnapshotInfo {
    /// Sessions young enough to try resuming; older ones are dropped on load.
    sessions: Vec<SessionState>,
    shard_count: u32,
    age: f64,
}

fn err(e: snapshot::SnapshotError) -> PyErr {
    SnapshotError::new_err(e.to_string())
}

fn restore(cache: &luna_core::cache::Cache, data: SnapshotData, max_session_age: f64) -> SnapshotInfo {
    #[expect(clippy::cast_precision_loss)]
    let age = data.age_ms() as f64 / 1000.0;
    let sessions =
        if age <= max_session_age { data.sessions.into_iter().map(|inner| SessionState { inner }).collect() } else { Vec::new() };
    let shard_count = data.shard_count;
    cache.restore(data.cache);
    SnapshotInfo { sessions, shard_count, age }
}

/// Writes the cache and sessions to `path` on a worker thread. Returns the size in bytes.
#[pyfunction]
pub fn save_snapshot<'py>(
    py: Python<'py>,
    path: PathBuf,
    cache: &Cache,
    sessions: Vec<SessionState>,
    shard_count: u32,
) -> PyResult<Bound<'py, PyAny>> {
    let cache = Arc::clone(&cache.inner);
    let sessions = sessions.into_iter().map(|s| s.inner).collect();
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        tokio::task::spawn_blocking(move || snapshot::save(&path, &SnapshotData::new(shard_count, sessions, cache.dump())))
            .await
            .map_err(|e| SnapshotError::new_err(e.to_string()))?
            .map_err(err)
    })
}

#[pyfunction]
#[pyo3(signature = (path, cache, *, max_bytes = snapshot::DEFAULT_MAX_BYTES, max_session_age = 120.0))]
pub fn load_snapshot<'py>(
    py: Python<'py>,
    path: PathBuf,
    cache: &Cache,
    max_bytes: u64,
    max_session_age: f64,
) -> PyResult<Bound<'py, PyAny>> {
    let cache = Arc::clone(&cache.inner);
    pyo3_async_runtimes::tokio::future_into_py(py, async move {
        tokio::task::spawn_blocking(move || snapshot::load(&path, max_bytes).map(|d| restore(&cache, d, max_session_age)))
            .await
            .map_err(|e| SnapshotError::new_err(e.to_string()))?
            .map_err(err)
    })
}

#[pyfunction]
pub fn encode_snapshot<'py>(py: Python<'py>, cache: &Cache, sessions: Vec<SessionState>, shard_count: u32) -> PyResult<Bound<'py, PyBytes>> {
    let cache = Arc::clone(&cache.inner);
    let sessions = sessions.into_iter().map(|s| s.inner).collect();
    let bytes = py.detach(move || snapshot::encode(&SnapshotData::new(shard_count, sessions, cache.dump()))).map_err(err)?;
    Ok(PyBytes::new(py, &bytes))
}

#[pyfunction]
#[pyo3(signature = (data, cache, *, max_bytes = snapshot::DEFAULT_MAX_BYTES, max_session_age = 120.0))]
pub fn decode_snapshot(py: Python<'_>, data: Vec<u8>, cache: &Cache, max_bytes: u64, max_session_age: f64) -> PyResult<SnapshotInfo> {
    let cache = Arc::clone(&cache.inner);
    py.detach(move || snapshot::decode(&data, max_bytes).map(|d| restore(&cache, d, max_session_age))).map_err(err)
}
