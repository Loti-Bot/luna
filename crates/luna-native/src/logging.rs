//! Forwards `tracing` events from the Rust core to Python's `logging`.

use std::collections::VecDeque;
use std::fmt::{self, Write as _};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use parking_lot::{Condvar, Mutex, RwLock};
use pyo3::prelude::*;
use tracing::field::{Field, Visit};
use tracing::level_filters::LevelFilter;
use tracing::subscriber::{Interest, Subscriber};
use tracing::{Event, Level, Metadata, span};

/// Enough for a reconnect storm across many shards; past this, events are dropped so a stalled Python side cannot
/// grow memory without bound.
const QUEUE_CAPACITY: usize = 10_000;
/// Above every Python level, so a logger missing from the table forwards nothing.
const DISABLED: u8 = u8::MAX;

/// TRACE has no stdlib level; `luna.log` registers 5.
const fn python_level(level: Level) -> u8 {
    match level {
        Level::TRACE => 5,
        Level::DEBUG => 10,
        Level::INFO => 20,
        Level::WARN => 30,
        Level::ERROR => 40,
    }
}

/// `luna_core::gateway::shard` becomes `luna.core.gateway.shard`, `luna_db::memory` becomes
/// `luna.core.db.memory`; other crates keep their name under `luna.core.`.
pub fn logger_name(target: &str) -> String {
    let mut name = String::from("luna.core");
    let mut segments = target.split("::");
    match segments.next() {
        Some("luna_core" | "") | None => {}
        Some(first) => {
            name.push('.');
            name.push_str(first.strip_prefix("luna_").unwrap_or(first));
        }
    }
    for segment in segments {
        name.push('.');
        name.push_str(segment);
    }
    name
}

/// The threshold of the closest configured ancestor, mirroring Python's effective level.
pub fn threshold(table: &[(String, u8)], logger: &str) -> u8 {
    table
        .iter()
        .filter(|(name, _)| {
            logger.strip_prefix(name.as_str()).is_some_and(|suffix| suffix.is_empty() || suffix.starts_with('.'))
        })
        .max_by_key(|(name, _)| name.len())
        .map_or(DISABLED, |(_, level)| *level)
}

#[pyclass(frozen, module = "luna._native", get_all)]
pub struct LogEvent {
    logger: String,
    level: u8,
    message: String,
    fields: Vec<(String, String)>,
    file: Option<String>,
    line: Option<u32>,
    thread: Option<String>,
    created: f64,
}

#[pyclass(frozen, module = "luna._native", get_all)]
pub struct LogStats {
    queued: u64,
    dropped: u64,
    pending: usize,
}

/// Emitting threads never touch the GIL: they queue events here and a Python thread (see `luna.log`) drains them.
struct Forwarder {
    levels: RwLock<Vec<(String, u8)>>,
    queue: Mutex<VecDeque<LogEvent>>,
    ready: Condvar,
    queued: AtomicU64,
    dropped: AtomicU64,
    next_span: AtomicU64,
}

static FORWARDER: OnceLock<&'static Forwarder> = OnceLock::new();

impl Forwarder {
    fn wants(&self, metadata: &Metadata<'_>) -> bool {
        python_level(*metadata.level()) >= threshold(&self.levels.read(), &logger_name(metadata.target()))
    }

    fn push(&self, event: LogEvent) {
        let mut queue = self.queue.lock();
        if queue.len() >= QUEUE_CAPACITY {
            drop(queue);
            self.dropped.fetch_add(1, Ordering::Relaxed);
            return;
        }
        queue.push_back(event);
        drop(queue);
        self.queued.fetch_add(1, Ordering::Relaxed);
        self.ready.notify_one();
    }
}

struct Fields {
    message: String,
    fields: Vec<(String, String)>,
}

impl Visit for Fields {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.message.push_str(value);
        } else {
            self.fields.push((field.name().to_owned(), value.to_owned()));
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            let _ = write!(self.message, "{value:?}");
        } else {
            self.fields.push((field.name().to_owned(), format!("{value:?}")));
        }
    }
}

impl Subscriber for &'static Forwarder {
    fn register_callsite(&self, metadata: &'static Metadata<'static>) -> Interest {
        // Decided once per callsite, so an unwanted level costs nothing; `log_configure` forces a re-evaluation.
        if self.wants(metadata) { Interest::always() } else { Interest::never() }
    }

    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        self.wants(metadata)
    }

    fn max_level_hint(&self) -> Option<LevelFilter> {
        let lowest = self.levels.read().iter().map(|(_, level)| *level).min().unwrap_or(DISABLED);
        Some(match lowest {
            0..=5 => LevelFilter::TRACE,
            6..=10 => LevelFilter::DEBUG,
            11..=20 => LevelFilter::INFO,
            21..=30 => LevelFilter::WARN,
            31..=40 => LevelFilter::ERROR,
            _ => LevelFilter::OFF,
        })
    }

    // Spans are not forwarded; ids only need to be non-zero.
    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(self.next_span.fetch_add(1, Ordering::Relaxed).max(1))
    }

    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}

    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}

    fn event(&self, event: &Event<'_>) {
        let metadata = event.metadata();
        let mut visitor = Fields { message: String::new(), fields: Vec::new() };
        event.record(&mut visitor);

        let mut message = visitor.message;
        for (name, value) in &visitor.fields {
            let _ = write!(message, " {name}={value}");
        }

        self.push(LogEvent {
            logger: logger_name(metadata.target()),
            level: python_level(*metadata.level()),
            message,
            fields: visitor.fields,
            file: metadata.file().map(str::to_owned),
            line: metadata.line(),
            thread: std::thread::current().name().map(str::to_owned),
            created: SystemTime::now().duration_since(UNIX_EPOCH).map_or(0.0, |elapsed| elapsed.as_secs_f64()),
        });
    }

    fn enter(&self, _: &span::Id) {}

    fn exit(&self, _: &span::Id) {}
}

/// Every callsite stays disabled until Python calls `log_configure`. Returns false if another subscriber was
/// installed first.
pub fn install() -> bool {
    let forwarder: &'static Forwarder = FORWARDER.get_or_init(|| {
        Box::leak(Box::new(Forwarder {
            levels: RwLock::new(Vec::new()),
            queue: Mutex::new(VecDeque::new()),
            ready: Condvar::new(),
            queued: AtomicU64::new(0),
            dropped: AtomicU64::new(0),
            next_span: AtomicU64::new(1),
        }))
    });
    tracing::subscriber::set_global_default(forwarder).is_ok()
}

fn forwarder() -> PyResult<&'static Forwarder> {
    FORWARDER
        .get()
        .copied()
        .ok_or_else(|| pyo3::exceptions::PyRuntimeError::new_err("the log forwarder is not installed"))
}

/// Replaces the `(logger name, effective level)` table. Events below their logger's level are
/// not recorded from then on.
#[pyfunction]
fn log_configure(levels: Vec<(String, u8)>) -> PyResult<()> {
    let forwarder = forwarder()?;
    *forwarder.levels.write() = levels;
    // Must run after the write lock is released: it calls back into `register_callsite`.
    tracing::callsite::rebuild_interest_cache();
    Ok(())
}

/// Blocks without the GIL until an event is queued or `timeout` seconds pass.
#[pyfunction]
fn log_wait(py: Python<'_>, timeout: f64) -> PyResult<bool> {
    let forwarder = forwarder()?;
    let timeout = Duration::try_from_secs_f64(timeout.max(0.0)).unwrap_or(Duration::MAX);

    Ok(py.detach(|| {
        let mut queue = forwarder.queue.lock();
        if queue.is_empty() {
            let _ = forwarder.ready.wait_for(&mut queue, timeout);
        }
        !queue.is_empty()
    }))
}

/// Takes up to 1000 queued events, oldest first.
#[pyfunction]
fn log_drain() -> PyResult<Vec<LogEvent>> {
    let forwarder = forwarder()?;
    let mut queue = forwarder.queue.lock();
    let batch_size = queue.len().min(1_000);

    Ok(queue.drain(..batch_size).collect())
}

#[pyfunction]
fn log_stats() -> PyResult<LogStats> {
    let forwarder = forwarder()?;
    Ok(LogStats {
        queued: forwarder.queued.load(Ordering::Relaxed),
        dropped: forwarder.dropped.load(Ordering::Relaxed),
        pending: forwarder.queue.lock().len(),
    })
}

pub fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    // Losing to another subscriber leaves the forwarder idle, which is better than failing the import.
    let _ = install();

    module.add_class::<LogEvent>()?;
    module.add_class::<LogStats>()?;
    module.add_function(wrap_pyfunction!(log_configure, module)?)?;
    module.add_function(wrap_pyfunction!(log_wait, module)?)?;
    module.add_function(wrap_pyfunction!(log_drain, module)?)?;
    module.add_function(wrap_pyfunction!(log_stats, module)?)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_targets_to_logger_names() {
        assert_eq!(logger_name("luna_core::gateway::shard"), "luna.core.gateway.shard");
        assert_eq!(logger_name("luna_core"), "luna.core");
        assert_eq!(logger_name("luna_db::memory"), "luna.core.db.memory");
        assert_eq!(logger_name("hyper::proto"), "luna.core.hyper.proto");
    }

    #[test]
    fn closest_configured_ancestor_wins() {
        let table = vec![("luna.core".to_owned(), 30), ("luna.core.gateway".to_owned(), 10)];
        assert_eq!(threshold(&table, "luna.core.gateway.shard"), 10);
        assert_eq!(threshold(&table, "luna.core.http"), 30);
        assert_eq!(threshold(&table, "luna.core.gatewayx"), 30, "prefix must stop at a dot");
        assert_eq!(threshold(&[], "luna.core"), DISABLED);
    }
}
