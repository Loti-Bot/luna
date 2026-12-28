use std::time::Duration;

use pyo3::prelude::*;
use pyo3::types::PyBytes;

use luna_core::cluster::redis_backend::{RedisError as CoreError, RedisStore as Core};

use crate::errors::RedisError;
use crate::gateway::SessionState;

fn to_py_err(error: CoreError) -> PyErr {
    RedisError::new_err(error.to_string())
}

#[pyclass(frozen, module = "luna._native")]
pub struct RedisStore {
    pub(crate) inner: Core,
}

#[pymethods]
impl RedisStore {
    /// Connects to Redis. Every key is namespaced under `prefix`.
    #[staticmethod]
    fn connect(py: Python<'_>, url: String, prefix: String) -> PyResult<Bound<'_, PyAny>> {
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let inner = Core::connect(&url, &prefix).await.map_err(to_py_err)?;
            Ok(RedisStore { inner })
        })
    }

    #[pyo3(signature = (name, value, ttl = None))]
    fn put_bytes<'py>(
        &self,
        py: Python<'py>,
        name: String,
        value: Vec<u8>,
        ttl: Option<f64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let store = self.inner.clone();
        let ttl = ttl.filter(|seconds| seconds.is_finite() && *seconds > 0.0).map(Duration::from_secs_f64);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            store.put_bytes(&name, &value, ttl).await.map_err(to_py_err)
        })
    }

    fn get_bytes<'py>(&self, py: Python<'py>, name: String) -> PyResult<Bound<'py, PyAny>> {
        let store = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let value = store.get_bytes(&name).await.map_err(to_py_err)?;
            Ok(value.map(|bytes| Python::attach(|py| PyBytes::new(py, &bytes).unbind())))
        })
    }

    fn delete_bytes<'py>(&self, py: Python<'py>, name: String) -> PyResult<Bound<'py, PyAny>> {
        let store = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(
            py,
            async move { store.delete_bytes(&name).await.map_err(to_py_err) },
        )
    }

    fn save_sessions<'py>(&self, py: Python<'py>, sessions: Vec<SessionState>) -> PyResult<Bound<'py, PyAny>> {
        let store = self.inner.clone();
        let sessions: Vec<_> = sessions.into_iter().map(|session| session.inner).collect();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            store.save_sessions(&sessions).await.map_err(to_py_err)
        })
    }

    fn take_sessions<'py>(
        &self,
        py: Python<'py>,
        shard_ids: Vec<u32>,
        shard_count: u32,
    ) -> PyResult<Bound<'py, PyAny>> {
        let store = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let sessions = store.take_sessions(&shard_ids, shard_count).await.map_err(to_py_err)?;
            Ok(sessions.into_iter().map(|inner| SessionState { inner }).collect::<Vec<_>>())
        })
    }

    fn publish<'py>(&self, py: Python<'py>, channel: String, message: String) -> PyResult<Bound<'py, PyAny>> {
        let store = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            store.publish(&channel, &message).await.map_err(to_py_err)
        })
    }
}
