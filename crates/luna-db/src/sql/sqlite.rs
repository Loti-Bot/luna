use std::str::FromStr as _;
use std::time::Duration;

use async_trait::async_trait;
use sqlx::sqlite::{
    SqliteArguments, SqliteConnectOptions, SqliteConnection, SqliteJournalMode, SqlitePoolOptions, SqliteRow,
};
use sqlx::{Arguments as _, AssertSqlSafe, Row as _, Sqlite};
use uuid::Uuid;

use super::{Dialect, Driver, SqlStore, Stmt};
use crate::error::{DbError, Result};
use crate::schema::{Kind, Model};
use crate::value::{Row, Value, format_timestamp, parse_timestamp};

#[derive(Debug)]
pub struct Lite;

pub async fn connect(url: &str) -> Result<SqlStore<Lite>> {
    let mut options = SqliteConnectOptions::from_str(url)
        .map_err(|error| DbError::Connect(error.to_string()))?
        .create_if_missing(true)
        .foreign_keys(true)
        .busy_timeout(Duration::from_secs(10));
    let mut pool_options = SqlitePoolOptions::new();

    let is_in_memory = url.contains(":memory:") || url.contains("mode=memory");
    if is_in_memory {
        // Every connection to :memory: is a separate database, so keep exactly one, forever.
        pool_options = pool_options.max_connections(1).min_connections(1).idle_timeout(None).max_lifetime(None);
    } else {
        options = options.journal_mode(SqliteJournalMode::Wal);
    }

    let pool = pool_options.connect_with(options).await.map_err(|error| DbError::Connect(error.to_string()))?;
    Ok(SqlStore::new(pool))
}

/// SQLite has no native timestamp, UUID or JSON type, so they are stored as text.
fn bind(args: &mut SqliteArguments, value: &Value) -> Result<()> {
    let bound = match value {
        Value::Null => args.add(None::<i64>),
        Value::Int(number) => args.add(*number),
        Value::Float(number) => args.add(*number),
        Value::Bool(flag) => args.add(*flag),
        Value::Text(text) => args.add(text.clone()),
        Value::Bytes(bytes) => args.add(bytes.clone()),
        Value::Json(document) => args.add(document.to_string()),
        Value::Timestamp(timestamp) => args.add(format_timestamp(timestamp)),
        Value::Uuid(uuid) => args.add(uuid.to_string()),
    };

    bound.map_err(|error| DbError::query(error.to_string()))
}

fn arguments(stmt: &Stmt) -> Result<SqliteArguments> {
    let mut args = SqliteArguments::default();
    for (value, _) in &stmt.params {
        bind(&mut args, value)?;
    }

    Ok(args)
}

fn decode(model: &Model, row: &SqliteRow) -> Result<Row> {
    (0..model.fields.len()).map(|index| decode_cell(model, row, index)).collect()
}

/// Reads unchecked: SQLite columns are dynamically typed, and REAL affinity may hold integers.
fn decode_cell(model: &Model, row: &SqliteRow, index: usize) -> Result<Value> {
    let field = &model.fields[index];
    let unreadable = |error: sqlx::Error| DbError::Backend(format!("{}.{}: {error}", model.name, field.name));
    let corrupt =
        || DbError::Backend(format!("{}.{} holds a value that does not match the model", model.name, field.name));
    let read_text = || row.try_get_unchecked::<Option<String>, _>(index).map_err(unreadable);

    let cell = match field.kind {
        Kind::Int => row.try_get_unchecked::<Option<i64>, _>(index).map_err(unreadable)?.map(Value::Int),
        Kind::Float => row.try_get_unchecked::<Option<f64>, _>(index).map_err(unreadable)?.map(Value::Float),
        Kind::Bool => row.try_get_unchecked::<Option<bool>, _>(index).map_err(unreadable)?.map(Value::Bool),
        Kind::Text => read_text()?.map(Value::Text),
        Kind::Bytes => row.try_get_unchecked::<Option<Vec<u8>>, _>(index).map_err(unreadable)?.map(Value::Bytes),
        Kind::Json => {
            read_text()?.map(|text| serde_json::from_str(&text).map(Value::Json).map_err(|_| corrupt())).transpose()?
        }
        Kind::Timestamp => {
            read_text()?.map(|text| parse_timestamp(&text).map(Value::Timestamp).ok_or_else(corrupt)).transpose()?
        }
        Kind::Uuid => {
            read_text()?.map(|text| Uuid::parse_str(&text).map(Value::Uuid).map_err(|_| corrupt())).transpose()?
        }
    };

    Ok(cell.unwrap_or(Value::Null))
}

#[async_trait]
impl Driver for Lite {
    type Db = Sqlite;
    const DIALECT: Dialect = Dialect::Sqlite;
    const NAME: &'static str = "sqlite";

    async fn fetch(conn: &mut SqliteConnection, stmt: &Stmt, model: &Model) -> Result<Vec<Row>> {
        let rows = sqlx::query_with(AssertSqlSafe(stmt.sql.as_str()), arguments(stmt)?)
            .fetch_all(conn)
            .await
            .map_err(|error| Self::map_error(model, error))?;

        rows.iter().map(|row| decode(model, row)).collect()
    }

    async fn execute(conn: &mut SqliteConnection, stmt: &Stmt) -> Result<u64, sqlx::Error> {
        let args = arguments(stmt).map_err(|error| sqlx::Error::Encode(error.to_string().into()))?;
        let done = sqlx::query_with(AssertSqlSafe(stmt.sql.as_str()), args).execute(conn).await?;

        Ok(done.rows_affected())
    }

    async fn raw(conn: &mut SqliteConnection, sql: &'static str) -> Result<()> {
        sqlx::raw_sql(sql).execute(conn).await?;
        Ok(())
    }

    async fn fetch_count(conn: &mut SqliteConnection, stmt: &Stmt) -> Result<u64> {
        let row = sqlx::query_with(AssertSqlSafe(stmt.sql.as_str()), arguments(stmt)?).fetch_one(conn).await?;
        Ok(u64::try_from(row.try_get::<i64, _>(0)?).unwrap_or(0))
    }

    async fn strings(conn: &mut SqliteConnection, sql: &'static str, arg: &str) -> Result<Vec<String>> {
        let rows = sqlx::query(sql).bind(arg.to_owned()).fetch_all(conn).await?;
        rows.iter().map(|row| row.try_get::<String, _>(0).map_err(Into::into)).collect()
    }

    /// IMMEDIATE takes the write lock up front. A deferred transaction that reads and then
    /// writes can fail with `SQLITE_BUSY` when another connection wrote in between.
    async fn begin(pool: &sqlx::SqlitePool) -> Result<sqlx::Transaction<'static, Sqlite>> {
        Ok(pool.begin_with("BEGIN IMMEDIATE").await?)
    }

    fn columns_sql() -> &'static str {
        "SELECT name FROM pragma_table_info(?)"
    }

    fn indexes_sql() -> &'static str {
        "SELECT name FROM pragma_index_list(?)"
    }
}
