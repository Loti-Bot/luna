use pyo3::prelude::*;
use pyo3::types::PyBytes;

use luna_db::{Database, DbError, Schema, Session};

use crate::errors::DatabaseError;

/// Raised as `DatabaseError(kind, message, model, fields)`; `luna.errors` turns `kind` into the
/// matching exception class.
fn err(e: DbError) -> PyErr {
    let msg = e.to_string();
    let (kind, model, fields) = match e {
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
    DatabaseError::new_err((kind, msg, model, fields))
}

fn bytes(v: &[u8]) -> Py<PyBytes> {
    Python::attach(|py| PyBytes::new(py, v).unbind())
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
        let schema = Schema::from_json(&schema).map_err(err)?;
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            luna_core::install_crypto_provider();
            let inner = Database::connect(&url, schema).await.map_err(err)?;
            Ok(DatabaseEngine { inner })
        })
    }

    #[getter]
    fn backend(&self) -> &'static str {
        self.inner.backend()
    }

    fn run<'py>(&self, py: Python<'py>, request: Vec<u8>) -> PyResult<Bound<'py, PyAny>> {
        let db = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move { Ok(bytes(&db.run(&request).await.map_err(err)?)) })
    }

    fn push<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let db = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move { db.push().await.map_err(err) })
    }

    fn begin<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let db = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            let inner = db.begin().await.map_err(err)?;
            Ok(DatabaseSession { inner })
        })
    }

    fn close<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let db = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move {
            db.close().await;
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
        let tx = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move { Ok(bytes(&tx.run(&request).await.map_err(err)?)) })
    }

    fn commit<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let tx = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move { tx.commit().await.map_err(err) })
    }

    fn rollback<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let tx = self.inner.clone();
        pyo3_async_runtimes::tokio::future_into_py(py, async move { tx.rollback().await.map_err(err) })
    }
}
