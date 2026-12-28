//! Resolves asyncio futures from tokio, in batches.

use std::future::Future;
use std::sync::Arc;

use parking_lot::Mutex;
use pyo3::prelude::*;
use pyo3::{IntoPyObjectExt, intern};
use tokio::task::AbortHandle;

type Resolve = Box<dyn FnOnce(Python<'_>) -> PyResult<Py<PyAny>> + Send>;

struct Pending {
    future: Py<PyAny>,
    resolve: Resolve,
}

/// The completion queue of one event loop.
///
/// `future_into_py` costs a thread handoff, a GIL handoff (up to the interpreter's switch interval on a busy loop)
/// and a loop wakeup per request. Here only the push that finds the queue empty pays them.
struct Queue {
    event_loop: Py<PyAny>,
    items: Mutex<Vec<Pending>>,
}

impl Queue {
    /// Called on a tokio thread, so the GIL is taken on the blocking pool: a tokio worker never waits for it.
    fn push(self: &Arc<Self>, pending: Pending) {
        let is_first = {
            let mut items = self.items.lock();
            items.push(pending);
            items.len() == 1
        };
        if !is_first {
            return;
        }

        let queue = Arc::clone(self);
        drop(tokio::task::spawn_blocking(move || Python::attach(|py| queue.schedule_drain(py))));
    }

    fn schedule_drain(self: &Arc<Self>, py: Python<'_>) {
        let drain = Drain(Arc::clone(self));
        let scheduled = self.event_loop.call_method1(py, intern!(py, "call_soon_threadsafe"), (drain,));

        // Only fails once the loop is closed, when nobody is awaiting the futures.
        if let Err(error) = scheduled {
            self.items.lock().clear();
            error.write_unraisable(py, None);
        }
    }
}

/// Runs on the event loop thread and resolves everything queued so far.
#[pyclass(frozen, module = "luna._native")]
struct Drain(Arc<Queue>);

#[pymethods]
impl Drain {
    fn __call__(&self, py: Python<'_>) {
        let items = std::mem::take(&mut *self.0.items.lock());
        for Pending { future, resolve } in items {
            if let Err(error) = settle(py, future.bind(py), resolve) {
                error.write_unraisable(py, Some(future.bind(py)));
            }
        }
    }
}

fn settle(py: Python<'_>, future: &Bound<'_, PyAny>, resolve: Resolve) -> PyResult<()> {
    // A cancelled future has already been settled by the caller.
    if future.call_method0(intern!(py, "done"))?.is_truthy()? {
        return Ok(());
    }

    match resolve(py) {
        Ok(value) => future.call_method1(intern!(py, "set_result"), (value,))?,
        Err(error) => future.call_method1(intern!(py, "set_exception"), (error.into_value(py),))?,
    };

    Ok(())
}

/// Aborts the tokio task when its future is cancelled, so a request still waiting on a rate
/// limit is never sent after the caller gave up on it.
#[pyclass(frozen, module = "luna._native")]
struct AbortOnCancel(AbortHandle);

#[pymethods]
impl AbortOnCancel {
    fn __call__(&self, future: &Bound<'_, PyAny>) -> PyResult<()> {
        if future.call_method0(intern!(future.py(), "cancelled"))?.is_truthy()? {
            self.0.abort();
        }
        Ok(())
    }
}

/// Caches the queue of the last event loop used; futures queued on an earlier loop keep their own.
#[derive(Default)]
pub struct Completer {
    current: Mutex<Option<Arc<Queue>>>,
}

impl Completer {
    fn queue(&self, py: Python<'_>, event_loop: &Bound<'_, PyAny>) -> Arc<Queue> {
        let mut current = self.current.lock();
        if let Some(queue) = &*current
            && queue.event_loop.bind(py).is(event_loop)
        {
            return Arc::clone(queue);
        }

        let queue = Arc::new(Queue { event_loop: event_loop.clone().unbind(), items: Mutex::new(Vec::new()) });
        *current = Some(Arc::clone(&queue));
        queue
    }

    /// Runs `work` on the tokio runtime and returns an asyncio future for its result.
    /// `convert` builds the Python value on the loop thread.
    pub fn spawn<'py, T, E, F, C>(&self, py: Python<'py>, work: F, convert: C) -> PyResult<Bound<'py, PyAny>>
    where
        T: Send + 'static,
        E: Send + 'static,
        F: Future<Output = Result<T, E>> + Send + 'static,
        C: FnOnce(Python<'_>, Result<T, E>) -> PyResult<Py<PyAny>> + Send + 'static,
    {
        let event_loop = pyo3_async_runtimes::get_running_loop(py)?;
        let queue = self.queue(py, &event_loop);
        let future = event_loop.call_method0(intern!(py, "create_future"))?;

        let handle = pyo3_async_runtimes::tokio::get_runtime().spawn({
            let future = future.clone().unbind();
            async move {
                let result = work.await;
                queue.push(Pending { future, resolve: Box::new(move |py| convert(py, result)) });
            }
        });

        let abort = AbortOnCancel(handle.abort_handle()).into_py_any(py)?;
        future.call_method1(intern!(py, "add_done_callback"), (abort,))?;

        Ok(future)
    }
}

impl std::fmt::Debug for Completer {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("Completer").finish_non_exhaustive()
    }
}
