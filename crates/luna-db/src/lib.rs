//! Storage engine behind `luna.database`.
//!
//! Models are declared in Python and sent here as a [`Schema`]. Queries use Prisma's
//! vocabulary (`find_many`, `where`, `order_by`, `upsert`, ...) and run unchanged on every
//! backend: an in-memory store, a JSON file, SQLite, Postgres or Scylla. Where a backend cannot
//! do something natively, it either emulates it with the same semantics or refuses with
//! [`DbError::Unsupported`]; it never silently does something different.

mod casefold;
mod client;
mod error;
mod eval;
mod memory;
pub mod query;
pub mod schema;
#[cfg(feature = "scylla")]
mod scylla;
#[cfg(any(feature = "sqlite", feature = "postgres"))]
mod sql;
pub mod store;
pub mod value;

use std::path::PathBuf;
use std::sync::Arc;

pub use error::{DbError, Result};
pub use schema::Schema;
pub use store::{Executor, Store, Transaction};

/// A connected database and the models registered with it.
#[derive(Clone)]
pub struct Database {
    store: Arc<dyn Store>,
    schema: Arc<Schema>,
}

impl std::fmt::Debug for Database {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Database").field("backend", &self.store.backend()).finish_non_exhaustive()
    }
}

impl Database {
    /// Connects to `url`:
    ///
    /// - `memory://`
    /// - `json://path/to/file.json`
    /// - `sqlite://path/to/file.db` or `sqlite::memory:`
    /// - `postgres://user:password@host/database`
    /// - `scylla://user:password@host1,host2/keyspace` (also `cassandra://`)
    pub async fn connect(url: &str, schema: Schema) -> Result<Self> {
        let schema = Arc::new(schema);
        let (prefix, after_scheme) = url
            .split_once(':')
            .ok_or_else(|| DbError::Connect("the URL needs a scheme such as sqlite:// or postgres://".into()))?;
        let store: Arc<dyn Store> = match prefix.to_ascii_lowercase().as_str() {
            "memory" => Arc::new(memory::MemoryStore::new(Arc::clone(&schema))),
            "json" => {
                let path = after_scheme.strip_prefix("//").unwrap_or(after_scheme);
                if path.is_empty() {
                    return Err(DbError::Connect("json:// needs a file path".into()));
                }
                Arc::new(memory::MemoryStore::open(PathBuf::from(path), Arc::clone(&schema)).await?)
            }
            #[cfg(feature = "sqlite")]
            "sqlite" => Arc::new(sql::sqlite::connect(url).await?),
            #[cfg(feature = "postgres")]
            "postgres" | "postgresql" => Arc::new(sql::postgres::connect(url).await?),
            #[cfg(feature = "scylla")]
            "scylla" | "cassandra" => Arc::new(scylla::ScyllaStore::connect(url, &schema).await?),
            other => return Err(DbError::Connect(format!("unsupported database scheme {other:?}"))),
        };
        Ok(Self { store, schema })
    }

    pub fn backend(&self) -> &'static str {
        self.store.backend()
    }

    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    /// Runs one JSON-encoded Prisma-style request; see `client.rs` for the shape.
    pub async fn run(&self, request: &[u8]) -> Result<Vec<u8>> {
        client::run(&*self.store, &self.schema, request).await
    }

    pub async fn push(&self) -> Result<Vec<String>> {
        self.store.push(&self.schema).await
    }

    pub async fn begin(&self) -> Result<Session> {
        Ok(Session { tx: Arc::from(self.store.begin().await?), schema: Arc::clone(&self.schema) })
    }

    pub async fn close(&self) {
        self.store.close().await;
    }
}

/// An open transaction. Dropping it without `commit` rolls it back.
#[derive(Clone)]
pub struct Session {
    tx: Arc<dyn Transaction>,
    schema: Arc<Schema>,
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session").finish_non_exhaustive()
    }
}

impl Session {
    pub async fn run(&self, request: &[u8]) -> Result<Vec<u8>> {
        client::run(&*self.tx, &self.schema, request).await
    }

    pub async fn commit(&self) -> Result<()> {
        self.tx.commit().await
    }

    pub async fn rollback(&self) -> Result<()> {
        self.tx.rollback().await
    }
}
