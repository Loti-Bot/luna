//! SQLite and Postgres: one statement builder with two dialects, and one store generic over a
//! small [`Driver`] trait that binds values and decodes rows.

#[cfg(feature = "postgres")]
pub mod postgres;
#[cfg(feature = "sqlite")]
pub mod sqlite;
mod statement;

use std::marker::PhantomData;

use async_trait::async_trait;

pub use self::statement::{Dialect, Stmt, count, create_table, delete, insert, select, update, upsert};
use self::statement::{column_def, quote};
use crate::error::{DbError, Result};
use crate::query::{Change, Filter, Find};
use crate::schema::{Model, Schema};
use crate::store::{Affected, Executor, Output, Store, Transaction};
use crate::value::Row;

/// Pool-or-transaction plumbing for one SQL server.
#[async_trait]
pub trait Driver: Send + Sync + 'static {
    type Db: sqlx::Database;
    const DIALECT: Dialect;
    const NAME: &'static str;

    async fn fetch(conn: &mut <Self::Db as sqlx::Database>::Connection, stmt: &Stmt, model: &Model)
    -> Result<Vec<Row>>;

    /// Returns the driver's error, so a caller that knows the model can map it with
    /// [`Self::map_error`].
    async fn execute(conn: &mut <Self::Db as sqlx::Database>::Connection, stmt: &Stmt) -> Result<u64, sqlx::Error>;

    /// Runs fixed SQL without parameters; may hold several statements.
    async fn raw(conn: &mut <Self::Db as sqlx::Database>::Connection, sql: &'static str) -> Result<()>;

    async fn fetch_count(conn: &mut <Self::Db as sqlx::Database>::Connection, stmt: &Stmt) -> Result<u64>;

    /// Runs a query with one text parameter and returns its first column as strings.
    async fn strings(
        conn: &mut <Self::Db as sqlx::Database>::Connection,
        sql: &'static str,
        arg: &str,
    ) -> Result<Vec<String>>;

    async fn begin(pool: &sqlx::Pool<Self::Db>) -> Result<sqlx::Transaction<'static, Self::Db>>;

    /// Called after rows were inserted with explicit values for the auto field.
    async fn after_explicit_ids(_conn: &mut <Self::Db as sqlx::Database>::Connection, _model: &Model) -> Result<()> {
        Ok(())
    }

    fn columns_sql() -> &'static str;
    fn indexes_sql() -> &'static str;

    fn map_error(model: &Model, err: sqlx::Error) -> DbError {
        if let sqlx::Error::Database(db) = &err {
            if db.is_unique_violation() {
                return unique_violation(model, db.constraint(), db.message());
            }
            // Postgres's numeric_value_out_of_range, and SQLite's from the guard in `assignments`.
            if db.code().as_deref() == Some("22003") || db.message() == "integer overflow" {
                return DbError::query(format!("{}: an arithmetic update does not fit in a 64-bit number", model.name));
            }
        }
        err.into()
    }
}

/// Postgres names the constraint; SQLite lists the columns in its message.
fn unique_violation(model: &Model, constraint: Option<&str>, message: &str) -> DbError {
    let by_name = constraint.and_then(|c| {
        if c == format!("{}_pkey", model.table) {
            return Some(0);
        }
        model.keys.iter().position(|k| model.index_name(k, "key") == c)
    });
    let by_columns = || {
        let cols: Vec<&str> = message
            .split_once("failed: ")?
            .1
            .split(", ")
            .map(|c| c.rsplit_once('.').map_or(c, |(_, col)| col).trim())
            .collect();
        model
            .keys
            .iter()
            .position(|k| k.len() == cols.len() && k.iter().all(|&f| cols.contains(&model.fields[f].column.as_str())))
    };
    let fields = by_name.or_else(by_columns).map(|k| model.names(&model.keys[k])).unwrap_or_default();
    DbError::UniqueViolation { model: model.name.clone(), fields }
}

type Conn<D> = <<D as Driver>::Db as sqlx::Database>::Connection;

async fn insert_on<D: Driver>(conn: &mut Conn<D>, model: &Model, rows: &[Row], skip: bool) -> Result<Vec<Row>> {
    let explicit_ids = model.auto_field().is_some_and(|a| rows.iter().any(|r| !r[a].is_null()));
    let mut out = Vec::with_capacity(rows.len());
    for stmt in insert(D::DIALECT, model, rows, skip) {
        out.extend(D::fetch(conn, &stmt, model).await?);
    }
    if explicit_ids {
        D::after_explicit_ids(conn, model).await?;
    }
    Ok(out)
}

async fn update_on<D: Driver>(
    conn: &mut Conn<D>,
    model: &Model,
    filter: &Filter,
    changes: &[Change],
    output: Output,
) -> Result<Affected> {
    let stmt = update(D::DIALECT, model, filter, changes, output);
    if output == Output::Rows {
        let rows = D::fetch(conn, &stmt, model).await?;
        Ok(Affected { count: rows.len() as u64, rows })
    } else {
        Ok(Affected { count: D::execute(conn, &stmt).await.map_err(|e| D::map_error(model, e))?, rows: Vec::new() })
    }
}

async fn delete_on<D: Driver>(conn: &mut Conn<D>, model: &Model, filter: &Filter, output: Output) -> Result<Affected> {
    let stmt = delete(D::DIALECT, model, filter, output);
    if output == Output::Rows {
        let rows = D::fetch(conn, &stmt, model).await?;
        Ok(Affected { count: rows.len() as u64, rows })
    } else {
        Ok(Affected { count: D::execute(conn, &stmt).await.map_err(|e| D::map_error(model, e))?, rows: Vec::new() })
    }
}

async fn upsert_on<D: Driver>(
    conn: &mut Conn<D>,
    model: &Model,
    key: usize,
    create: &Row,
    changes: &[Change],
) -> Result<Row> {
    let stmt = upsert(D::DIALECT, model, key, create, changes);
    let row = D::fetch(conn, &stmt, model)
        .await?
        .pop()
        .ok_or_else(|| DbError::Backend("upsert returned no record".into()))?;
    if model.auto_field().is_some_and(|a| !create[a].is_null()) {
        D::after_explicit_ids(conn, model).await?;
    }
    Ok(row)
}

async fn push_on<D: Driver>(conn: &mut Conn<D>, schema: &Schema) -> Result<Vec<String>> {
    let d = D::DIALECT;
    let mut changes = Vec::new();
    for model in &schema.models {
        let existing = D::strings(conn, D::columns_sql(), &model.table).await?;
        if existing.is_empty() {
            D::execute(conn, &Stmt { sql: create_table(d, model), params: Vec::new() }).await?;
            changes.push(format!("created table {}", model.table));
        } else {
            for (i, f) in model.fields.iter().enumerate() {
                if existing.iter().any(|c| c == &f.column) {
                    continue;
                }
                if !f.nullable && model.defaults[i].is_none() {
                    return Err(DbError::schema(format!(
                        "{}.{} is new and required: give it a default or make it optional so existing rows can be filled",
                        model.name, f.name
                    )));
                }
                if f.auto {
                    return Err(DbError::schema(format!(
                        "{}.{}: an auto field cannot be added to an existing table",
                        model.name, f.name
                    )));
                }
                let sql = format!("ALTER TABLE {} ADD COLUMN {}", quote(&model.table), column_def(d, model, i, false));
                D::execute(conn, &Stmt { sql, params: Vec::new() }).await?;
                changes.push(format!("added column {}.{}", model.table, f.column));
            }
        }
        let indexes = D::strings(conn, D::indexes_sql(), &model.table).await?;
        let wanted = model.keys.iter().skip(1).map(|k| (k, true)).chain(model.indexes.iter().map(|k| (k, false)));
        for (fields, unique) in wanted {
            let name = model.index_name(fields, if unique { "key" } else { "idx" });
            if indexes.contains(&name) {
                continue;
            }
            let cols: Vec<String> = fields.iter().map(|&f| quote(&model.fields[f].column)).collect();
            let sql = format!(
                "CREATE {}INDEX IF NOT EXISTS {} ON {} ({})",
                if unique { "UNIQUE " } else { "" },
                quote(&name),
                quote(&model.table),
                cols.join(", ")
            );
            D::execute(conn, &Stmt { sql, params: Vec::new() }).await.map_err(|e| match D::map_error(model, e) {
                DbError::UniqueViolation { .. } => {
                    DbError::schema(format!("{name}: existing rows already break this unique constraint"))
                }
                other => other,
            })?;
            changes.push(format!("created {}index {name}", if unique { "unique " } else { "" }));
        }
    }
    Ok(changes)
}

pub struct SqlStore<D: Driver> {
    pool: sqlx::Pool<D::Db>,
    _driver: PhantomData<D>,
}

impl<D: Driver> std::fmt::Debug for SqlStore<D> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlStore").field("backend", &D::NAME).finish_non_exhaustive()
    }
}

impl<D: Driver> SqlStore<D> {
    pub fn new(pool: sqlx::Pool<D::Db>) -> Self {
        Self { pool, _driver: PhantomData }
    }

    async fn conn(&self) -> Result<sqlx::pool::PoolConnection<D::Db>> {
        Ok(self.pool.acquire().await?)
    }
}

#[async_trait]
impl<D: Driver> Executor for SqlStore<D> {
    async fn find(&self, model: &Model, find: &Find) -> Result<Vec<Row>> {
        D::fetch(&mut *self.conn().await?, &select(D::DIALECT, model, find), model).await
    }

    async fn count(&self, model: &Model, filter: &Filter) -> Result<u64> {
        D::fetch_count(&mut *self.conn().await?, &count(D::DIALECT, model, filter)).await
    }

    async fn insert(&self, model: &Model, rows: Vec<Row>, skip_duplicates: bool) -> Result<Vec<Row>> {
        if rows.len() == 1 {
            return insert_on::<D>(&mut *self.conn().await?, model, &rows, skip_duplicates).await;
        }
        // Several statements: run them in one transaction so a failure inserts nothing.
        let mut tx = D::begin(&self.pool).await?;
        let out = insert_on::<D>(&mut *tx, model, &rows, skip_duplicates).await?;
        tx.commit().await?;
        Ok(out)
    }

    async fn update(&self, model: &Model, filter: &Filter, changes: &[Change], output: Output) -> Result<Affected> {
        update_on::<D>(&mut *self.conn().await?, model, filter, changes, output).await
    }

    async fn delete(&self, model: &Model, filter: &Filter, output: Output) -> Result<Affected> {
        delete_on::<D>(&mut *self.conn().await?, model, filter, output).await
    }

    async fn upsert(&self, model: &Model, key: usize, create: Row, changes: &[Change]) -> Result<Row> {
        upsert_on::<D>(&mut *self.conn().await?, model, key, &create, changes).await
    }
}

#[async_trait]
impl<D: Driver> Store for SqlStore<D> {
    fn backend(&self) -> &'static str {
        D::NAME
    }

    async fn push(&self, schema: &Schema) -> Result<Vec<String>> {
        let mut tx = D::begin(&self.pool).await?;
        let changes = push_on::<D>(&mut *tx, schema).await?;
        tx.commit().await?;
        Ok(changes)
    }

    async fn begin(&self) -> Result<Box<dyn Transaction>> {
        let tx = D::begin(&self.pool).await?;
        Ok(Box::new(SqlTransaction::<D> { state: tokio::sync::Mutex::new(Some(TxState { tx, savepoint: false })) }))
    }

    async fn close(&self) {
        self.pool.close().await;
    }
}

pub struct SqlTransaction<D: Driver> {
    state: tokio::sync::Mutex<Option<TxState<D>>>,
}

struct TxState<D: Driver> {
    tx: sqlx::Transaction<'static, D::Db>,
    /// Whether `luna_request` exists, so the next request releases it before setting a new one.
    savepoint: bool,
}

impl<D: Driver> std::fmt::Debug for SqlTransaction<D> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlTransaction").field("backend", &D::NAME).finish_non_exhaustive()
    }
}

/// Each request inside a transaction runs under a savepoint, so a failed one undoes only its
/// own writes and the transaction stays usable. Without it a failed statement aborts the whole
/// Postgres transaction, while SQLite and memory carry on; and a `create_many` split into
/// several statements could leave its first rows behind. Releasing the previous savepoint in
/// the same round trip keeps the cost at one extra round trip per request.
macro_rules! in_tx {
    ($self:ident, $conn:ident => $body:expr) => {{
        let mut guard = $self.state.lock().await;
        let state = guard.as_mut().ok_or(DbError::TransactionClosed)?;
        let open = if state.savepoint {
            "RELEASE SAVEPOINT luna_request; SAVEPOINT luna_request"
        } else {
            "SAVEPOINT luna_request"
        };
        D::raw(&mut *state.tx, open).await?;
        state.savepoint = true;
        let $conn: &mut Conn<D> = &mut *state.tx;
        let result = $body;
        if result.is_err() {
            // The request's own error is the one worth reporting; if this fails as well, the
            // connection is gone and the next request says so.
            let _ = D::raw($conn, "ROLLBACK TO SAVEPOINT luna_request").await;
        }
        result
    }};
}

#[async_trait]
impl<D: Driver> Executor for SqlTransaction<D> {
    async fn find(&self, model: &Model, find: &Find) -> Result<Vec<Row>> {
        in_tx!(self, conn => D::fetch(conn, &select(D::DIALECT, model, find), model).await)
    }

    async fn count(&self, model: &Model, filter: &Filter) -> Result<u64> {
        in_tx!(self, conn => D::fetch_count(conn, &count(D::DIALECT, model, filter)).await)
    }

    async fn insert(&self, model: &Model, rows: Vec<Row>, skip_duplicates: bool) -> Result<Vec<Row>> {
        in_tx!(self, conn => insert_on::<D>(conn, model, &rows, skip_duplicates).await)
    }

    async fn update(&self, model: &Model, filter: &Filter, changes: &[Change], output: Output) -> Result<Affected> {
        in_tx!(self, conn => update_on::<D>(conn, model, filter, changes, output).await)
    }

    async fn delete(&self, model: &Model, filter: &Filter, output: Output) -> Result<Affected> {
        in_tx!(self, conn => delete_on::<D>(conn, model, filter, output).await)
    }

    async fn upsert(&self, model: &Model, key: usize, create: Row, changes: &[Change]) -> Result<Row> {
        in_tx!(self, conn => upsert_on::<D>(conn, model, key, &create, changes).await)
    }
}

#[async_trait]
impl<D: Driver> Transaction for SqlTransaction<D> {
    async fn commit(&self) -> Result<()> {
        let state = self.state.lock().await.take().ok_or(DbError::TransactionClosed)?;
        Ok(state.tx.commit().await?)
    }

    async fn rollback(&self) -> Result<()> {
        let state = self.state.lock().await.take().ok_or(DbError::TransactionClosed)?;
        Ok(state.tx.rollback().await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema() -> Schema {
        Schema::from_json(
            br#"{"models":[{"name":"Warn","table":"warns","primary_key":["id"],"unique":[["guild_id","case"]],"indexes":[["user_id"]],"fields":[
                {"name":"id","column":"id","kind":"int","auto":true},
                {"name":"guild_id","column":"guild_id","kind":"int"},
                {"name":"case","column":"case","kind":"int"},
                {"name":"user_id","column":"user_id","kind":"int"},
                {"name":"reason","column":"reason","kind":"text","nullable":true,"default":"none given"}]}]}"#,
        )
        .unwrap()
    }

    #[test]
    fn maps_unique_violations_to_fields() {
        let s = schema();
        let m = s.model("Warn").unwrap();
        let e = unique_violation(m, None, "UNIQUE constraint failed: warns.guild_id, warns.case");
        assert!(matches!(e, DbError::UniqueViolation { ref fields, .. } if fields == &["guild_id", "case"]));
        let e = unique_violation(m, Some("warns_guild_id_case_key"), "");
        assert!(matches!(e, DbError::UniqueViolation { ref fields, .. } if fields == &["guild_id", "case"]));
    }
}
