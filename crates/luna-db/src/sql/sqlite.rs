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
    let options = SqliteConnectOptions::from_str(url)
        .map_err(|e| DbError::Connect(e.to_string()))?
        .create_if_missing(true)
        .foreign_keys(true)
        .busy_timeout(Duration::from_secs(10));
    let in_memory = url.contains(":memory:") || url.contains("mode=memory");
    let pool = if in_memory {
        // Every connection to :memory: is a separate database, so keep exactly one, forever.
        SqlitePoolOptions::new().max_connections(1).min_connections(1).idle_timeout(None).max_lifetime(None)
    } else {
        SqlitePoolOptions::new()
    };
    let options = if in_memory { options } else { options.journal_mode(SqliteJournalMode::Wal) };
    let pool = pool.connect_with(options).await.map_err(|e| DbError::Connect(e.to_string()))?;
    Ok(SqlStore::new(pool))
}

/// SQLite has no native timestamp, UUID or JSON type: they are stored as text, timestamps in a
/// fixed-width UTC format so they sort chronologically.
fn bind(args: &mut SqliteArguments, value: &Value) -> Result<()> {
    let r = match value {
        Value::Null => args.add(None::<i64>),
        Value::Int(i) => args.add(*i),
        Value::Float(f) => args.add(*f),
        Value::Bool(b) => args.add(*b),
        Value::Text(s) => args.add(s.clone()),
        Value::Bytes(b) => args.add(b.clone()),
        Value::Json(j) => args.add(j.to_string()),
        Value::Timestamp(t) => args.add(format_timestamp(t)),
        Value::Uuid(u) => args.add(u.to_string()),
    };
    r.map_err(|e| DbError::query(e.to_string()))
}

fn arguments(stmt: &Stmt) -> Result<SqliteArguments> {
    let mut args = SqliteArguments::default();
    for (value, _) in &stmt.params {
        bind(&mut args, value)?;
    }
    Ok(args)
}

fn decode(model: &Model, row: &SqliteRow) -> Result<Row> {
    let corrupt = |f: &str| DbError::Backend(format!("{}.{f} holds a value that does not match the model", model.name));
    let mut out = Vec::with_capacity(model.fields.len());
    for (i, f) in model.fields.iter().enumerate() {
        // Unchecked: SQLite columns are dynamically typed, and REAL affinity may hold integers.
        let get_err = |e: sqlx::Error| DbError::Backend(format!("{}.{}: {e}", model.name, f.name));
        let v = match f.kind {
            Kind::Int => row.try_get_unchecked::<Option<i64>, _>(i).map_err(get_err)?.map(Value::Int),
            Kind::Float => row.try_get_unchecked::<Option<f64>, _>(i).map_err(get_err)?.map(Value::Float),
            Kind::Bool => row.try_get_unchecked::<Option<bool>, _>(i).map_err(get_err)?.map(Value::Bool),
            Kind::Text => row.try_get_unchecked::<Option<String>, _>(i).map_err(get_err)?.map(Value::Text),
            Kind::Bytes => row.try_get_unchecked::<Option<Vec<u8>>, _>(i).map_err(get_err)?.map(Value::Bytes),
            Kind::Json => match row.try_get_unchecked::<Option<String>, _>(i).map_err(get_err)? {
                Some(s) => Some(Value::Json(serde_json::from_str(&s).map_err(|_| corrupt(&f.name))?)),
                None => None,
            },
            Kind::Timestamp => match row.try_get_unchecked::<Option<String>, _>(i).map_err(get_err)? {
                Some(s) => Some(Value::Timestamp(parse_timestamp(&s).ok_or_else(|| corrupt(&f.name))?)),
                None => None,
            },
            Kind::Uuid => match row.try_get_unchecked::<Option<String>, _>(i).map_err(get_err)? {
                Some(s) => Some(Value::Uuid(Uuid::parse_str(&s).map_err(|_| corrupt(&f.name))?)),
                None => None,
            },
        };
        out.push(v.unwrap_or(Value::Null));
    }
    Ok(out)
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
            .map_err(|e| Self::map_error(model, e))?;
        rows.iter().map(|r| decode(model, r)).collect()
    }

    async fn execute(conn: &mut SqliteConnection, stmt: &Stmt) -> Result<u64, sqlx::Error> {
        let args = arguments(stmt).map_err(|e| sqlx::Error::Encode(e.to_string().into()))?;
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
        rows.iter().map(|r| r.try_get::<String, _>(0).map_err(Into::into)).collect()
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
