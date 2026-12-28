use pyo3::prelude::*;
use pyo3::types::PyBytes;

use luna_db::{Database, DbError, Schema, Session};

use crate::errors::DatabaseError;

/// Raised as `DatabaseError(kind, message, model, fields)`; `luna.errors` turns `kind` into the
/// matching exception class.
fn to_py_err(error: DbError) -> PyErr {
    let message = error.to_string();
    let (kind, model, fields) = match error {
        DbError::Connect(_) => ("unavailable", None, Vec::new()),
        DbError::Schema(_) => ("schema", None, Vec::new()),
        DbError::Query(_) => ("query", None, Vec::new()),
        DbError::NotFound { model } => ("not_found", Some(model), Vec::new()),
        DbError::UniqueViolation { model, fields } => ("unique", Some(model), fields),
        DbError::Unsupported(_) => ("unsupported", None, Vec::new()),
        DbError::Conflict(_) => ("conflict", None, Vec::new()),
        DbError::TransactionClosed => ("closed", None, Vec::new()),
        DbError::Backend(_) => ("backend", None, Vec::new()),
    };

    DatabaseError::new_err((kind, message, model, fields))
}

fn py_bytes(bytes: &[u8]) -> Py<PyBytes> {
    Python::attach(|py| PyBytes::new(py, bytes).unbind())
}

#[pyclass(frozen, module = "luna._native")]
pub struct DatabaseEngine {
    inner: Database,
}

#[pymethods]
impl DatabaseEngine {
    /// `schema` is the JSON model list built by `luna.database`.
    #[staticmethod]
    fn connect(py: Python<'_>, url: String, schema: Vec<u8>) -> PyResult<Bound<'_, PyAny>> {
        let schema = Schema::from_json(&schema).map_err(to_py_err)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            luna_core::install_crypto_provider();
            let inner = Database::connect(&url, schema).await.map_err(to_py_err)?;
            Ok(DatabaseEngine { inner })
        })
    }

    #[getter]
    fn backend(&self) -> &'static str {
        self.inner.backend()
    }

    fn run<'py>(&self, py: Python<'py>, request: Vec<u8>) -> PyResult<Bound<'py, PyAny>> {
        let database = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            Ok(py_bytes(&database.run(&request).await.map_err(to_py_err)?))
        })
    }

    fn push<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let database = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move { database.push().await.map_err(to_py_err) })
    }

    fn begin<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let database = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let inner = database.begin().await.map_err(to_py_err)?;
            Ok(DatabaseSession { inner })
        })
    }

    fn close<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let database = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            database.close().await;
            Ok(())
        })
    }

    fn __repr__(&self) -> String {
        format!("DatabaseEngine(backend={:?})", self.inner.backend())
    }
}

#[pyclass(frozen, module = "luna._native")]
pub struct DatabaseSession {
    inner: Session,
}

#[pymethods]
impl DatabaseSession {
    fn run<'py>(&self, py: Python<'py>, request: Vec<u8>) -> PyResult<Bound<'py, PyAny>> {
        let session = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            Ok(py_bytes(&session.run(&request).await.map_err(to_py_err)?))
        })
    }

    fn commit<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let session = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move { session.commit().await.map_err(to_py_err) })
    }

    fn rollback<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let session = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move { session.rollback().await.map_err(to_py_err) })
    }
}
