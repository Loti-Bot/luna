//! SQLite and Postgres: one statement builder with two dialects, and one store over [`Driver`].

#[cfg(feature = "postgres")]
pub mod postgres;
#[cfg(feature = "sqlite")]
pub mod sqlite;
mod statement;

use std::marker::PhantomData;

use async_trait::async_trait;

pub use self::statement::{Dialect, Stmt, count, create_table, delete, insert, select, update, upsert};
use self::statement::{column_definition, quote};
use crate::error::{DbError, Result};
use crate::query::{Change, Filter, Find};
use crate::schema::{Model, Schema};
use crate::store::{Affected, Executor, Output, Store, Transaction};
use crate::value::Row;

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

    fn map_error(model: &Model, error: sqlx::Error) -> DbError {
        let sqlx::Error::Database(database_error) = &error else { return error.into() };

        if database_error.is_unique_violation() {
            return unique_violation(model, database_error.constraint(), database_error.message());
        }

        // Postgres's numeric_value_out_of_range, and SQLite's from the guard in `checked_arith`.
        if database_error.code().as_deref() == Some("22003") || database_error.message() == "integer overflow" {
            return DbError::query(format!("{}: an arithmetic update does not fit in a 64-bit number", model.name));
        }

        error.into()
    }
}

/// Postgres names the constraint; SQLite lists the columns in its message.
fn unique_violation(model: &Model, constraint: Option<&str>, message: &str) -> DbError {
    let key = constraint
        .and_then(|constraint| key_by_constraint(model, constraint))
        .or_else(|| key_by_message(model, message));

    DbError::UniqueViolation { model: model.name.clone(), fields: key.map(|key| model.names(key)).unwrap_or_default() }
}

fn key_by_constraint<'m>(model: &'m Model, constraint: &str) -> Option<&'m [usize]> {
    if constraint == format!("{}_pkey", model.table) {
        return Some(model.primary_key());
    }

    model.keys.iter().find(|key| model.index_name(key, "key") == constraint).map(Vec::as_slice)
}

fn key_by_message<'m>(model: &'m Model, message: &str) -> Option<&'m [usize]> {
    let (_, column_list) = message.split_once("failed: ")?;
    let columns: Vec<&str> =
        column_list.split(", ").map(|column| column.rsplit_once('.').map_or(column, |(_, name)| name).trim()).collect();

    let is_violated = |key: &Vec<usize>| {
        key.len() == columns.len() && key.iter().all(|&field| columns.contains(&model.fields[field].column.as_str()))
    };
    model.keys.iter().find(|key| is_violated(key)).map(Vec::as_slice)
}

type Conn<D> = <<D as Driver>::Db as sqlx::Database>::Connection;

async fn insert_on<D: Driver>(
    conn: &mut Conn<D>,
    model: &Model,
    rows: &[Row],
    skip_duplicates: bool,
) -> Result<Vec<Row>> {
    let mut inserted = Vec::with_capacity(rows.len());
    for stmt in insert(D::DIALECT, model, rows, skip_duplicates) {
        inserted.extend(D::fetch(conn, &stmt, model).await?);
    }

    let has_explicit_ids = model.auto_field().is_some_and(|auto| rows.iter().any(|row| !row[auto].is_null()));
    if has_explicit_ids {
        D::after_explicit_ids(conn, model).await?;
    }

    Ok(inserted)
}

/// Runs an update or a delete, whose statement returns rows when `output` asks for them.
async fn write_on<D: Driver>(conn: &mut Conn<D>, model: &Model, stmt: &Stmt, output: Output) -> Result<Affected> {
    if output == Output::Rows {
        let rows = D::fetch(conn, stmt, model).await?;
        return Ok(Affected { count: rows.len() as u64, rows });
    }

    let count = D::execute(conn, stmt).await.map_err(|error| D::map_error(model, error))?;
    Ok(Affected { count, rows: Vec::new() })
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

    if model.auto_field().is_some_and(|auto| !create[auto].is_null()) {
        D::after_explicit_ids(conn, model).await?;
    }

    Ok(row)
}

async fn push_on<D: Driver>(conn: &mut Conn<D>, schema: &Schema) -> Result<Vec<String>> {
    let mut changes = Vec::new();
    for model in &schema.models {
        let existing_columns = D::strings(conn, D::columns_sql(), &model.table).await?;
        if existing_columns.is_empty() {
            let sql = create_table(D::DIALECT, model);
            D::execute(conn, &Stmt { sql, params: Vec::new() }).await?;
            changes.push(format!("created table {}", model.table));
        } else {
            add_missing_columns::<D>(conn, model, &existing_columns, &mut changes).await?;
        }

        add_missing_indexes::<D>(conn, model, &mut changes).await?;
    }

    Ok(changes)
}

async fn add_missing_columns<D: Driver>(
    conn: &mut Conn<D>,
    model: &Model,
    existing: &[String],
    changes: &mut Vec<String>,
) -> Result<()> {
    for (index, field) in model.fields.iter().enumerate() {
        if existing.contains(&field.column) {
            continue;
        }

        if !field.nullable && model.defaults[index].is_none() {
            return Err(DbError::schema(format!(
                "{}.{} is new and required: give it a default or make it optional so existing rows can be filled",
                model.name, field.name
            )));
        }
        if field.auto {
            return Err(DbError::schema(format!(
                "{}.{}: an auto field cannot be added to an existing table",
                model.name, field.name
            )));
        }

        let definition = column_definition(D::DIALECT, model, index);
        let sql = format!("ALTER TABLE {} ADD COLUMN {definition}", quote(&model.table));
        D::execute(conn, &Stmt { sql, params: Vec::new() }).await?;
        changes.push(format!("added column {}.{}", model.table, field.column));
    }

    Ok(())
}

async fn add_missing_indexes<D: Driver>(conn: &mut Conn<D>, model: &Model, changes: &mut Vec<String>) -> Result<()> {
    let existing = D::strings(conn, D::indexes_sql(), &model.table).await?;
    let unique_keys = model.keys.iter().skip(1).map(|key| (key, true));
    let plain_indexes = model.indexes.iter().map(|index| (index, false));

    for (fields, is_unique) in unique_keys.chain(plain_indexes) {
        let name = model.index_name(fields, if is_unique { "key" } else { "idx" });
        if existing.contains(&name) {
            continue;
        }

        let columns: Vec<String> = fields.iter().map(|&field| quote(&model.fields[field].column)).collect();
        let sql = format!(
            "CREATE {}INDEX IF NOT EXISTS {} ON {} ({})",
            if is_unique { "UNIQUE " } else { "" },
            quote(&name),
            quote(&model.table),
            columns.join(", ")
        );
        D::execute(conn, &Stmt { sql, params: Vec::new() }).await.map_err(|error| {
            match D::map_error(model, error) {
                DbError::UniqueViolation { .. } => {
                    DbError::schema(format!("{name}: existing rows already break this unique constraint"))
                }
                other => other,
            }
        })?;
        changes.push(format!("created {}index {name}", if is_unique { "unique " } else { "" }));
    }

    Ok(())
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
        // Several statements may be needed, and a failure must insert nothing.
        let mut tx = D::begin(&self.pool).await?;
        let inserted = insert_on::<D>(&mut *tx, model, &rows, skip_duplicates).await?;
        tx.commit().await?;

        Ok(inserted)
    }

    async fn update(&self, model: &Model, filter: &Filter, changes: &[Change], output: Output) -> Result<Affected> {
        let stmt = update(D::DIALECT, model, filter, changes, output);
        write_on::<D>(&mut *self.conn().await?, model, &stmt, output).await
    }

    async fn delete(&self, model: &Model, filter: &Filter, output: Output) -> Result<Affected> {
        let stmt = delete(D::DIALECT, model, filter, output);
        write_on::<D>(&mut *self.conn().await?, model, &stmt, output).await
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
        let state = TxState { tx, has_savepoint: false };
        Ok(Box::new(SqlTransaction::<D> { state: tokio::sync::Mutex::new(Some(state)) }))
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
    /// Whether a previous request left the `luna_request` savepoint, which the next one releases.
    has_savepoint: bool,
}

impl<D: Driver> std::fmt::Debug for SqlTransaction<D> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlTransaction").field("backend", &D::NAME).finish_non_exhaustive()
    }
}

/// Runs a request under a savepoint, so a failed one undoes only its own writes and the
/// transaction stays usable. Otherwise a failed statement aborts the whole Postgres transaction,
/// and a `create_many` split into several statements could leave its first rows behind on SQLite.
/// Both savepoint commands share one round trip, so that is the whole extra cost of a request.
macro_rules! in_tx {
    ($self:ident, $conn:ident => $body:expr) => {{
        let mut guard = $self.state.lock().await;
        let state = guard.as_mut().ok_or(DbError::TransactionClosed)?;

        let open = if state.has_savepoint {
            "RELEASE SAVEPOINT luna_request; SAVEPOINT luna_request"
        } else {
            "SAVEPOINT luna_request"
        };
        D::raw(&mut *state.tx, open).await?;
        state.has_savepoint = true;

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
        let stmt = update(D::DIALECT, model, filter, changes, output);
        in_tx!(self, conn => write_on::<D>(conn, model, &stmt, output).await)
    }

    async fn delete(&self, model: &Model, filter: &Filter, output: Output) -> Result<Affected> {
        let stmt = delete(D::DIALECT, model, filter, output);
        in_tx!(self, conn => write_on::<D>(conn, model, &stmt, output).await)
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
        let schema = schema();
        let model = schema.model("Warn").unwrap();

        let from_message = unique_violation(model, None, "UNIQUE constraint failed: warns.guild_id, warns.case");
        assert!(matches!(from_message, DbError::UniqueViolation { ref fields, .. } if fields == &["guild_id", "case"]));

        let from_name = unique_violation(model, Some("warns_guild_id_case_key"), "");
        assert!(matches!(from_name, DbError::UniqueViolation { ref fields, .. } if fields == &["guild_id", "case"]));
    }
}
