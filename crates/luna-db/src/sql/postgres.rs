use async_trait::async_trait;
use chrono::{DateTime, Utc};
use sqlx::postgres::{PgArguments, PgConnection, PgPoolOptions, PgRow};
use sqlx::{Arguments as _, AssertSqlSafe, Postgres, Row as _};
use uuid::Uuid;

use super::{Dialect, Driver, SqlStore, Stmt, quote};
use crate::error::{DbError, Result};
use crate::schema::{Kind, Model};
use crate::value::{Row, Value};

#[derive(Debug)]
pub struct Pg;

pub async fn connect(url: &str) -> Result<SqlStore<Pg>> {
    let pool = PgPoolOptions::new().connect(url).await.map_err(|error| DbError::Connect(error.to_string()))?;
    Ok(SqlStore::new(pool))
}

fn bind(args: &mut PgArguments, value: &Value, kind: Kind) -> Result<()> {
    let bound = match value {
        Value::Null => match kind {
            Kind::Int => args.add(None::<i64>),
            Kind::Float => args.add(None::<f64>),
            Kind::Bool => args.add(None::<bool>),
            Kind::Text => args.add(None::<String>),
            Kind::Bytes => args.add(None::<Vec<u8>>),
            Kind::Json => args.add(None::<serde_json::Value>),
            Kind::Timestamp => args.add(None::<DateTime<Utc>>),
            Kind::Uuid => args.add(None::<Uuid>),
        },
        Value::Int(number) => args.add(*number),
        Value::Float(number) => args.add(*number),
        Value::Bool(flag) => args.add(*flag),
        Value::Text(text) => args.add(text.as_str()),
        Value::Bytes(bytes) => args.add(bytes.as_slice()),
        Value::Json(document) => args.add(sqlx::types::Json(document)),
        Value::Timestamp(timestamp) => args.add(*timestamp),
        Value::Uuid(uuid) => args.add(*uuid),
    };

    bound.map_err(|error| DbError::query(error.to_string()))
}

fn arguments(stmt: &Stmt) -> Result<PgArguments> {
    let mut args = PgArguments::default();
    for (value, kind) in &stmt.params {
        bind(&mut args, value, *kind)?;
    }

    Ok(args)
}

fn decode(model: &Model, row: &PgRow) -> Result<Row> {
    let cells = model.fields.iter().enumerate().map(|(index, field)| decode_cell(row, index, field.kind));

    cells.collect::<Result<_, sqlx::Error>>().map_err(|error| {
        DbError::Backend(format!("{}: {error}; the table may not match the model, run push()", model.name))
    })
}

fn decode_cell(row: &PgRow, index: usize, kind: Kind) -> Result<Value, sqlx::Error> {
    let cell = match kind {
        Kind::Int => row.try_get::<Option<i64>, _>(index)?.map(Value::Int),
        Kind::Float => row.try_get::<Option<f64>, _>(index)?.map(Value::Float),
        Kind::Bool => row.try_get::<Option<bool>, _>(index)?.map(Value::Bool),
        Kind::Text => row.try_get::<Option<String>, _>(index)?.map(Value::Text),
        Kind::Bytes => row.try_get::<Option<Vec<u8>>, _>(index)?.map(Value::Bytes),
        Kind::Json => row.try_get::<Option<serde_json::Value>, _>(index)?.map(Value::Json),
        Kind::Timestamp => row.try_get::<Option<DateTime<Utc>>, _>(index)?.map(Value::Timestamp),
        Kind::Uuid => row.try_get::<Option<Uuid>, _>(index)?.map(Value::Uuid),
    };

    Ok(cell.unwrap_or(Value::Null))
}

#[async_trait]
impl Driver for Pg {
    type Db = Postgres;
    const DIALECT: Dialect = Dialect::Postgres;
    const NAME: &'static str = "postgres";

    async fn fetch(conn: &mut PgConnection, stmt: &Stmt, model: &Model) -> Result<Vec<Row>> {
        let rows = sqlx::query_with(AssertSqlSafe(stmt.sql.as_str()), arguments(stmt)?)
            .fetch_all(conn)
            .await
            .map_err(|error| Self::map_error(model, error))?;

        rows.iter().map(|row| decode(model, row)).collect()
    }

    async fn execute(conn: &mut PgConnection, stmt: &Stmt) -> Result<u64, sqlx::Error> {
        let args = arguments(stmt).map_err(|error| sqlx::Error::Encode(error.to_string().into()))?;
        let done = sqlx::query_with(AssertSqlSafe(stmt.sql.as_str()), args).execute(conn).await?;

        Ok(done.rows_affected())
    }

    async fn raw(conn: &mut PgConnection, sql: &'static str) -> Result<()> {
        sqlx::raw_sql(sql).execute(conn).await?;
        Ok(())
    }

    async fn fetch_count(conn: &mut PgConnection, stmt: &Stmt) -> Result<u64> {
        let row = sqlx::query_with(AssertSqlSafe(stmt.sql.as_str()), arguments(stmt)?).fetch_one(conn).await?;
        Ok(u64::try_from(row.try_get::<i64, _>(0)?).unwrap_or(0))
    }

    async fn strings(conn: &mut PgConnection, sql: &'static str, arg: &str) -> Result<Vec<String>> {
        let rows = sqlx::query(sql).bind(arg).fetch_all(conn).await?;
        rows.iter().map(|row| row.try_get::<String, _>(0).map_err(Into::into)).collect()
    }

    async fn begin(pool: &sqlx::PgPool) -> Result<sqlx::Transaction<'static, Postgres>> {
        Ok(pool.begin().await?)
    }

    /// Identity sequences do not move when a row sets the id itself, so catch the sequence up or
    /// the next generated id collides. It never moves backwards.
    async fn after_explicit_ids(conn: &mut PgConnection, model: &Model) -> Result<()> {
        let Some(auto) = model.auto_field() else { return Ok(()) };

        let table = &model.table;
        let column = &model.fields[auto].column;
        let sql = format!(
            "SELECT setval(s.seq::regclass, GREATEST(s.top, COALESCE(pg_sequence_last_value(s.seq::regclass), 1))) \
             FROM (SELECT pg_get_serial_sequence('{}', '{column}') AS seq, MAX({}) AS top FROM {}) s \
             WHERE s.top IS NOT NULL AND s.seq IS NOT NULL",
            quote(table),
            quote(column),
            quote(table),
        );
        sqlx::query(AssertSqlSafe(sql)).execute(conn).await?;
        Ok(())
    }

    fn columns_sql() -> &'static str {
        "SELECT column_name::text FROM information_schema.columns WHERE table_schema = current_schema() AND table_name = $1"
    }

    fn indexes_sql() -> &'static str {
        "SELECT indexname::text FROM pg_indexes WHERE schemaname = current_schema() AND tablename = $1"
    }
}
