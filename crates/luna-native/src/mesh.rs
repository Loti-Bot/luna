use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use parking_lot::Mutex;
use pyo3::exceptions::{PyTimeoutError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use luna_core::mesh::{Inbound, Mesh, MeshConfig, MeshError as CoreError, Replier, TlsFiles};

use crate::errors::{MeshError, MeshRemoteError};

fn to_py_err(error: CoreError) -> PyErr {
    match error {
        CoreError::Timeout => PyTimeoutError::new_err("mesh request timed out"),
        CoreError::Remote { cluster, message } => {
            MeshRemoteError::new_err((format!("cluster {cluster}: {message}"), cluster, message))
        }
        CoreError::Config(message) => PyValueError::new_err(message),
        other => MeshError::new_err(other.to_string()),
    }
}

fn duration(seconds: f64) -> PyResult<Duration> {
    if !seconds.is_finite() || seconds <= 0.0 {
        return Err(PyValueError::new_err("timeout must be a positive number of seconds"));
    }

    Ok(Duration::from_secs_f64(seconds))
}

fn reply_or_exception(py: Python<'_>, reply: Result<Bytes, CoreError>) -> Py<PyAny> {
    match reply {
        Ok(body) => PyBytes::new(py, &body).into_any().unbind(),
        Err(error) => to_py_err(error).into_value(py).into_any(),
    }
}

/// A message or request from another cluster (or this one).
#[pyclass(frozen, module = "luna._native")]
pub struct MeshMessage {
    #[pyo3(get)]
    source: u32,
    #[pyo3(get)]
    topic: String,
    body: Bytes,
    replier: Mutex<Option<Replier>>,
    #[pyo3(get)]
    is_request: bool,
}

impl From<Inbound> for MeshMessage {
    fn from(mut inbound: Inbound) -> Self {
        let replier = inbound.take_replier();

        Self {
            source: inbound.source,
            is_request: replier.is_some(),
            topic: inbound.topic,
            body: inbound.body,
            replier: Mutex::new(replier),
        }
    }
}

impl MeshMessage {
    fn answer<'py>(&self, py: Python<'py>, result: Result<Bytes, String>) -> PyResult<Bound<'py, PyAny>> {
        let replier = self.replier.lock().take();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            if let Some(replier) = replier {
                replier.send(result).await;
            }
            Ok(())
        })
    }
}

#[pymethods]
impl MeshMessage {
    #[getter]
    fn body<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.body)
    }

    /// Answers a request. Only the first answer counts; later calls and calls on plain messages do nothing.
    fn reply<'py>(&self, py: Python<'py>, body: &[u8]) -> PyResult<Bound<'py, PyAny>> {
        self.answer(py, Ok(Bytes::copy_from_slice(body)))
    }

    /// Fails a request; the requester raises `MeshRemoteError` with `text`.
    fn fail<'py>(&self, py: Python<'py>, text: String) -> PyResult<Bound<'py, PyAny>> {
        self.answer(py, Err(text))
    }

    fn __repr__(&self) -> String {
        format!(
            "MeshMessage(source={}, topic={:?}, len={}, is_request={})",
            self.source,
            self.topic,
            self.body.len(),
            self.is_request
        )
    }
}

#[pyclass(frozen, module = "luna._native")]
pub struct MeshNode {
    inner: Arc<Mesh>,
}

#[pymethods]
impl MeshNode {
    #[staticmethod]
    #[pyo3(signature = (
        cluster_id, secret, *, host = "127.0.0.1".to_owned(), ports = (0, 0), tls_cert = None, tls_key = None, tls_ca = None,
        max_frame = 16 * 1024 * 1024, link_buffer = 1024, inbound_buffer = 4096,
    ))]
    #[expect(clippy::too_many_arguments)]
    fn bind(
        py: Python<'_>,
        cluster_id: u32,
        secret: Vec<u8>,
        host: String,
        ports: (u16, u16),
        tls_cert: Option<PathBuf>,
        tls_key: Option<PathBuf>,
        tls_ca: Option<PathBuf>,
        max_frame: usize,
        link_buffer: usize,
        inbound_buffer: usize,
    ) -> PyResult<Bound<'_, PyAny>> {
        let tls = match (tls_cert, tls_key, tls_ca) {
            (Some(cert), Some(key), Some(ca)) => Some(TlsFiles { cert, key, ca }),
            (None, None, None) => None,
            _ => return Err(PyValueError::new_err("TLS needs tls_cert, tls_key and tls_ca together")),
        };
        let config = MeshConfig {
            bind_host: host,
            ports,
            tls,
            max_frame,
            link_buffer,
            inbound_buffer,
            ..MeshConfig::new(cluster_id, secret)
        };
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let inner = Mesh::bind(config).await.map_err(to_py_err)?;
            Ok(MeshNode { inner: Arc::new(inner) })
        })
    }

    #[getter]
    fn cluster_id(&self) -> u32 {
        self.inner.cluster_id()
    }

    /// `(host, port)` the listener is bound to.
    #[getter]
    fn address(&self) -> (String, u16) {
        let address = self.inner.local_addr();
        (address.ip().to_string(), address.port())
    }

    /// Replaces the peer table: cluster id to `"host:port"`.
    fn set_peers(&self, peers: HashMap<u32, String>) {
        self.inner.set_peers(peers);
    }

    fn peers(&self) -> Vec<(u32, String)> {
        self.inner.peers()
    }

    fn send<'py>(&self, py: Python<'py>, cluster: u32, topic: String, body: &[u8]) -> PyResult<Bound<'py, PyAny>> {
        let inner = Arc::clone(&self.inner);
        let body = body.to_vec();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            inner.send(cluster, &topic, &body).await.map_err(to_py_err)
        })
    }

    #[pyo3(signature = (cluster, topic, body, timeout = 10.0))]
    fn request<'py>(
        &self,
        py: Python<'py>,
        cluster: u32,
        topic: String,
        body: &[u8],
        timeout: f64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = Arc::clone(&self.inner);
        let body = body.to_vec();
        let timeout = duration(timeout)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let reply = inner.request(cluster, &topic, &body, timeout).await.map_err(to_py_err)?;
            Ok(Python::attach(|py| PyBytes::new(py, &reply).unbind()))
        })
    }

    /// Sends one request to every cluster in `clusters` concurrently. Each result is `(cluster,
    /// reply)` on success or `(cluster, exception)` on failure; the call itself never raises.
    #[pyo3(signature = (clusters, topic, body, timeout = 10.0))]
    fn request_many<'py>(
        &self,
        py: Python<'py>,
        clusters: Vec<u32>,
        topic: String,
        body: &[u8],
        timeout: f64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let inner = Arc::clone(&self.inner);
        let body = body.to_vec();
        let timeout = duration(timeout)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let results = inner.request_many(&clusters, &topic, &body, timeout).await;

            Ok(Python::attach(|py| {
                results.into_iter().map(|(cluster, reply)| (cluster, reply_or_exception(py, reply))).collect::<Vec<_>>()
            }))
        })
    }

    /// Waits for at least one inbound message. An empty list means the node was closed.
    #[pyo3(signature = (max_messages = 256))]
    fn next_messages<'py>(&self, py: Python<'py>, max_messages: usize) -> PyResult<Bound<'py, PyAny>> {
        let inner = Arc::clone(&self.inner);
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let messages = inner.recv_batch(max_messages.max(1)).await;
            Ok(messages.into_iter().map(MeshMessage::from).collect::<Vec<_>>())
        })
    }

    fn close(&self) {
        self.inner.close();
    }

    fn __repr__(&self) -> String {
        let (host, port) = self.address();
        format!("MeshNode(cluster_id={}, address={host}:{port})", self.inner.cluster_id())
    }
}
