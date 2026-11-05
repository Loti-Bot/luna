//! SQLite and Postgres: one statement builder with two dialects, and one store generic over a
//! small [`Driver`] trait that binds values and decodes rows.

#[cfg(feature = "postgres")]
pub mod postgres;
#[cfg(feature = "sqlite")]
pub mod sqlite;

use std::fmt::Write as _;
use std::marker::PhantomData;

use async_trait::async_trait;

use crate::error::{DbError, Result};
use crate::query::{Arith, Change, CmpOp, Direction, Filter, Find, TextOp};
use crate::schema::{Kind, Model, Schema};
use crate::store::{Affected, Executor, Output, Store, Transaction};
use crate::value::{Row, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dialect {
    Postgres,
    Sqlite,
}

/// Both servers accept more, but this keeps a multi-row insert well under either limit.
const MAX_PARAMS: usize = 30_000;

#[derive(Debug, Default)]
pub struct Stmt {
    pub sql: String,
    pub params: Vec<(Value, Kind)>,
}

struct Builder<'m> {
    dialect: Dialect,
    model: &'m Model,
    stmt: Stmt,
}

fn quote(name: &str) -> String {
    format!("\"{name}\"")
}

impl<'m> Builder<'m> {
    fn new(dialect: Dialect, model: &'m Model) -> Self {
        Self { dialect, model, stmt: Stmt::default() }
    }

    fn push(&mut self, s: &str) {
        self.stmt.sql.push_str(s);
    }

    fn param(&mut self, value: Value, kind: Kind) {
        self.stmt.params.push((value, kind));
        match self.dialect {
            Dialect::Postgres => {
                let _ = write!(self.stmt.sql, "${}", self.stmt.params.len());
            }
            Dialect::Sqlite => self.stmt.sql.push('?'),
        }
    }

    fn column(&mut self, field: usize) {
        let col = quote(&self.model.fields[field].column);
        self.push(&col);
    }

    fn columns(&self, fields: impl IntoIterator<Item = usize>) -> String {
        fields.into_iter().map(|f| quote(&self.model.fields[f].column)).collect::<Vec<_>>().join(", ")
    }

    fn all_columns(&self) -> String {
        self.columns(0..self.model.fields.len())
    }

    fn table(&self) -> String {
        quote(&self.model.table)
    }

    fn filter(&mut self, filter: &Filter) {
        match filter {
            Filter::All => self.push("1 = 1"),
            Filter::And(parts) | Filter::Or(parts) if parts.is_empty() => {
                self.push(if matches!(filter, Filter::And(_)) { "1 = 1" } else { "1 = 0" });
            }
            Filter::And(parts) | Filter::Or(parts) => {
                let sep = if matches!(filter, Filter::And(_)) { " AND " } else { " OR " };
                self.push("(");
                for (i, p) in parts.iter().enumerate() {
                    if i > 0 {
                        self.push(sep);
                    }
                    self.filter(p);
                }
                self.push(")");
            }
            Filter::Not(inner) => {
                self.push("NOT (");
                self.filter(inner);
                self.push(")");
            }
            Filter::Null { field, negated } => {
                self.column(*field);
                self.push(if *negated { " IS NOT NULL" } else { " IS NULL" });
            }
            Filter::Compare { field, op, value } => {
                self.column(*field);
                self.push(match op {
                    CmpOp::Eq => " = ",
                    CmpOp::Ne => " <> ",
                    CmpOp::Lt => " < ",
                    CmpOp::Lte => " <= ",
                    CmpOp::Gt => " > ",
                    CmpOp::Gte => " >= ",
                });
                self.param(value.clone(), self.model.fields[*field].kind);
            }
            Filter::In { field, values, negated } => {
                if values.is_empty() {
                    // Keeps the null semantics of the non-empty case: a null column never matches.
                    if *negated {
                        self.column(*field);
                        self.push(" IS NOT NULL");
                    } else {
                        self.push("1 = 0");
                    }
                    return;
                }
                self.column(*field);
                self.push(if *negated { " NOT IN (" } else { " IN (" });
                let kind = self.model.fields[*field].kind;
                for (i, v) in values.iter().enumerate() {
                    if i > 0 {
                        self.push(", ");
                    }
                    self.param(v.clone(), kind);
                }
                self.push(")");
            }
            Filter::Text { field, op, value, insensitive } => self.text(*field, *op, value, *insensitive),
        }
    }

    /// Postgres uses LIKE and ILIKE. SQLite's LIKE ignores ASCII case, so case-sensitive
    /// matching uses GLOB there.
    fn text(&mut self, field: usize, op: TextOp, value: &str, insensitive: bool) {
        if op == TextOp::Equals {
            match self.dialect {
                Dialect::Postgres => {
                    self.push("lower(");
                    self.column(field);
                    self.push(") = lower(");
                    self.param(Value::Text(value.to_owned()), Kind::Text);
                    self.push(")");
                }
                Dialect::Sqlite => {
                    self.column(field);
                    self.push(" = ");
                    self.param(Value::Text(value.to_owned()), Kind::Text);
                    self.push(" COLLATE NOCASE");
                }
            }
            return;
        }
        self.column(field);
        let glob = self.dialect == Dialect::Sqlite && !insensitive;
        let escaped = if glob { escape_glob(value) } else { escape_like(value) };
        let wild = if glob { "*" } else { "%" };
        let pattern = match op {
            TextOp::Contains => format!("{wild}{escaped}{wild}"),
            TextOp::StartsWith => format!("{escaped}{wild}"),
            TextOp::EndsWith => format!("{wild}{escaped}"),
            TextOp::Equals => unreachable!(),
        };
        self.push(match (glob, insensitive && self.dialect == Dialect::Postgres) {
            (true, _) => " GLOB ",
            (false, true) => " ILIKE ",
            (false, false) => " LIKE ",
        });
        self.param(Value::Text(pattern), Kind::Text);
        if !glob {
            self.push(" ESCAPE '\\'");
        }
    }

    fn order(&mut self, order: &[(usize, Direction)]) {
        self.push(" ORDER BY ");
        for (i, &(field, dir)) in order.iter().enumerate() {
            if i > 0 {
                self.push(", ");
            }
            self.column(field);
            // Nulls sort as the largest value everywhere, which is Postgres's default.
            self.push(if dir == Direction::Asc { " ASC NULLS LAST" } else { " DESC NULLS FIRST" });
        }
    }

    fn assignments(&mut self, changes: &[Change], qualify: bool) {
        for (i, change) in changes.iter().enumerate() {
            if i > 0 {
                self.push(", ");
            }
            let field = change.field();
            self.column(field);
            self.push(" = ");
            let kind = self.model.fields[field].kind;
            match change {
                Change::Set(_, v) => self.param(v.clone(), kind),
                Change::Arith(_, op, v) => {
                    if qualify {
                        let t = self.table();
                        self.push(&t);
                        self.push(".");
                    }
                    self.column(field);
                    self.push(match op {
                        Arith::Increment => " + ",
                        Arith::Decrement => " - ",
                        Arith::Multiply => " * ",
                        Arith::Divide => " / ",
                    });
                    self.param(v.clone(), kind);
                }
            }
        }
    }

    fn returning(&mut self) {
        let cols = self.all_columns();
        self.push(" RETURNING ");
        self.push(&cols);
    }

    fn values(&mut self, fields: &[usize], rows: &[Row]) {
        for (r, row) in rows.iter().enumerate() {
            self.push(if r == 0 { "(" } else { ", (" });
            for (i, &f) in fields.iter().enumerate() {
                if i > 0 {
                    self.push(", ");
                }
                self.param(row[f].clone(), self.model.fields[f].kind);
            }
            self.push(")");
        }
    }

    fn finish(self) -> Stmt {
        self.stmt
    }
}

fn escape_like(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        if matches!(c, '%' | '_' | '\\') {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

fn escape_glob(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        if matches!(c, '*' | '?' | '[') {
            out.push('[');
            out.push(c);
            out.push(']');
        } else {
            out.push(c);
        }
    }
    out
}

pub fn select(d: Dialect, model: &Model, find: &Find) -> Stmt {
    let mut b = Builder::new(d, model);
    let (cols, table) = (b.all_columns(), b.table());
    b.push(&format!("SELECT {cols} FROM {table}"));
    if find.filter != Filter::All {
        b.push(" WHERE ");
        b.filter(&find.filter);
    }
    b.order(&find.full_order(model));
    let clamp = |n: u64| n.min(i64::MAX as u64);
    match (find.take, d) {
        (Some(take), _) => b.push(&format!(" LIMIT {}", clamp(take))),
        (None, Dialect::Sqlite) if find.skip > 0 => b.push(" LIMIT -1"),
        (None, _) => {}
    }
    if find.skip > 0 {
        b.push(&format!(" OFFSET {}", clamp(find.skip)));
    }
    b.finish()
}

pub fn count(d: Dialect, model: &Model, filter: &Filter) -> Stmt {
    let mut b = Builder::new(d, model);
    let table = b.table();
    b.push(&format!("SELECT COUNT(*) FROM {table}"));
    if *filter != Filter::All {
        b.push(" WHERE ");
        b.filter(filter);
    }
    b.finish()
}

/// One statement per chunk of rows. Rows that leave the auto field to the database are kept
/// apart from rows that set it, since the two have different column lists.
pub fn insert(d: Dialect, model: &Model, rows: &[Row], skip_duplicates: bool) -> Vec<Stmt> {
    let auto = model.auto_field();
    let (generated, given): (Vec<&Row>, Vec<&Row>) = rows.iter().partition(|r| auto.is_some_and(|a| r[a].is_null()));
    let mut out = Vec::new();
    for (group, skip_auto) in [(given, false), (generated, true)] {
        if group.is_empty() {
            continue;
        }
        let fields: Vec<usize> = (0..model.fields.len()).filter(|&f| !(skip_auto && Some(f) == auto)).collect();
        let per_stmt = (MAX_PARAMS / fields.len().max(1)).clamp(1, 1000);
        for chunk in group.chunks(per_stmt) {
            let chunk: Vec<Row> = chunk.iter().map(|r| (*r).clone()).collect();
            let mut b = Builder::new(d, model);
            let (table, cols) = (b.table(), b.columns(fields.iter().copied()));
            b.push(&format!("INSERT INTO {table} ({cols}) VALUES "));
            b.values(&fields, &chunk);
            if skip_duplicates {
                b.push(" ON CONFLICT DO NOTHING");
            }
            b.returning();
            out.push(b.finish());
        }
    }
    out
}

pub fn update(d: Dialect, model: &Model, filter: &Filter, changes: &[Change], output: Output) -> Stmt {
    let mut b = Builder::new(d, model);
    let table = b.table();
    b.push(&format!("UPDATE {table} SET "));
    b.assignments(changes, false);
    if *filter != Filter::All {
        b.push(" WHERE ");
        b.filter(filter);
    }
    if output == Output::Rows {
        b.returning();
    }
    b.finish()
}

pub fn delete(d: Dialect, model: &Model, filter: &Filter, output: Output) -> Stmt {
    let mut b = Builder::new(d, model);
    let table = b.table();
    b.push(&format!("DELETE FROM {table}"));
    if *filter != Filter::All {
        b.push(" WHERE ");
        b.filter(filter);
    }
    if output == Output::Rows {
        b.returning();
    }
    b.finish()
}

pub fn upsert(d: Dialect, model: &Model, key: usize, create: &Row, changes: &[Change]) -> Stmt {
    let auto = model.auto_field().filter(|&a| create[a].is_null());
    let fields: Vec<usize> = (0..model.fields.len()).filter(|&f| Some(f) != auto).collect();
    let mut b = Builder::new(d, model);
    let (table, cols, target) =
        (b.table(), b.columns(fields.iter().copied()), b.columns(model.keys[key].iter().copied()));
    b.push(&format!("INSERT INTO {table} ({cols}) VALUES "));
    b.values(&fields, std::slice::from_ref(create));
    b.push(&format!(" ON CONFLICT ({target}) DO UPDATE SET "));
    if changes.is_empty() {
        // A no-op assignment, so RETURNING still yields the existing row.
        let first = quote(&model.fields[model.keys[key][0]].column);
        b.push(&format!("{first} = excluded.{first}"));
    } else {
        b.assignments(changes, true);
    }
    b.returning();
    b.finish()
}

fn type_name(d: Dialect, kind: Kind) -> &'static str {
    match (d, kind) {
        (Dialect::Postgres, Kind::Int) => "BIGINT",
        (Dialect::Postgres, Kind::Float) => "DOUBLE PRECISION",
        (Dialect::Postgres, Kind::Bool) => "BOOLEAN",
        (Dialect::Postgres, Kind::Bytes) => "BYTEA",
        (Dialect::Postgres, Kind::Json) => "JSONB",
        (Dialect::Postgres, Kind::Timestamp) => "TIMESTAMPTZ",
        (Dialect::Postgres, Kind::Uuid) => "UUID",
        (Dialect::Sqlite, Kind::Int | Kind::Bool) => "INTEGER",
        (Dialect::Sqlite, Kind::Float) => "REAL",
        (Dialect::Sqlite, Kind::Bytes) => "BLOB",
        (Dialect::Postgres, Kind::Text) | (Dialect::Sqlite, Kind::Text | Kind::Json | Kind::Timestamp | Kind::Uuid) => {
            "TEXT"
        }
    }
}

/// A default inlined into DDL, where parameters are not allowed.
fn literal(d: Dialect, value: &Value) -> Option<String> {
    let text = |s: &str| format!("'{}'", s.replace('\'', "''"));
    Some(match value {
        Value::Null => "NULL".into(),
        Value::Int(i) => i.to_string(),
        Value::Float(f) if f.is_finite() => format!("{f:?}"),
        Value::Float(_) => return None,
        Value::Bool(b) => match d {
            Dialect::Postgres => if *b { "TRUE" } else { "FALSE" }.into(),
            Dialect::Sqlite => if *b { "1" } else { "0" }.into(),
        },
        Value::Text(s) => text(s),
        Value::Bytes(b) => {
            let hex = b.iter().fold(String::with_capacity(b.len() * 2), |mut s, x| {
                let _ = write!(s, "{x:02x}");
                s
            });
            match d {
                Dialect::Postgres => format!("'\\x{hex}'::bytea"),
                Dialect::Sqlite => format!("X'{hex}'"),
            }
        }
        Value::Json(j) => match d {
            Dialect::Postgres => format!("{}::jsonb", text(&j.to_string())),
            Dialect::Sqlite => text(&j.to_string()),
        },
        Value::Timestamp(t) => text(&crate::value::format_timestamp(t)),
        Value::Uuid(u) => text(&u.to_string()),
    })
}

fn column_def(d: Dialect, model: &Model, field: usize, inline_pk: bool) -> String {
    let f = &model.fields[field];
    let mut def = format!("{} {}", quote(&f.column), type_name(d, f.kind));
    if f.auto {
        match d {
            Dialect::Postgres => def.push_str(" GENERATED BY DEFAULT AS IDENTITY"),
            // AUTOINCREMENT stops SQLite from reusing the ids of deleted rows.
            Dialect::Sqlite => def.push_str(" PRIMARY KEY AUTOINCREMENT"),
        }
    } else if inline_pk {
        def.push_str(" PRIMARY KEY");
    }
    if !f.nullable {
        def.push_str(" NOT NULL");
    }
    // An identity column takes its value from the database; Postgres rejects a DEFAULT beside it,
    // and the model's `0` only means "assign one".
    if let Some(lit) = model.defaults[field].as_ref().filter(|_| !f.auto).and_then(|v| literal(d, v)) {
        let _ = write!(def, " DEFAULT {lit}");
    }
    def
}

pub fn create_table(d: Dialect, model: &Model) -> String {
    let sqlite_auto = d == Dialect::Sqlite && model.auto_field().is_some();
    let mut defs: Vec<String> = (0..model.fields.len()).map(|f| column_def(d, model, f, false)).collect();
    if !sqlite_auto {
        let cols: Vec<String> = model.primary_key().iter().map(|&f| quote(&model.fields[f].column)).collect();
        defs.push(format!("PRIMARY KEY ({})", cols.join(", ")));
    }
    format!("CREATE TABLE {} ({})", quote(&model.table), defs.join(", "))
}

/// Pool-or-transaction plumbing for one SQL server.
#[async_trait]
pub trait Driver: Send + Sync + 'static {
    type Db: sqlx::Database;
    const DIALECT: Dialect;
    const NAME: &'static str;

    async fn fetch(conn: &mut <Self::Db as sqlx::Database>::Connection, stmt: &Stmt, model: &Model)
    -> Result<Vec<Row>>;

    async fn execute(conn: &mut <Self::Db as sqlx::Database>::Connection, stmt: &Stmt) -> Result<u64>;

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
        if let sqlx::Error::Database(db) = &err
            && db.is_unique_violation()
        {
            return unique_violation(model, db.constraint(), db.message());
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
        Ok(Affected { count: D::execute(conn, &stmt).await?, rows: Vec::new() })
    }
}

async fn delete_on<D: Driver>(conn: &mut Conn<D>, model: &Model, filter: &Filter, output: Output) -> Result<Affected> {
    let stmt = delete(D::DIALECT, model, filter, output);
    if output == Output::Rows {
        let rows = D::fetch(conn, &stmt, model).await?;
        Ok(Affected { count: rows.len() as u64, rows })
    } else {
        Ok(Affected { count: D::execute(conn, &stmt).await?, rows: Vec::new() })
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
            D::execute(conn, &Stmt { sql, params: Vec::new() }).await.map_err(|e| match e {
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
        Ok(Box::new(SqlTransaction::<D> { tx: tokio::sync::Mutex::new(Some(D::begin(&self.pool).await?)) }))
    }

    async fn close(&self) {
        self.pool.close().await;
    }
}

pub struct SqlTransaction<D: Driver> {
    tx: tokio::sync::Mutex<Option<sqlx::Transaction<'static, D::Db>>>,
}

impl<D: Driver> std::fmt::Debug for SqlTransaction<D> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlTransaction").field("backend", &D::NAME).finish_non_exhaustive()
    }
}

macro_rules! in_tx {
    ($self:ident, $conn:ident => $body:expr) => {{
        let mut guard = $self.tx.lock().await;
        let $conn: &mut Conn<D> = &mut *guard.as_mut().ok_or(DbError::TransactionClosed)?;
        $body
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
        let tx = self.tx.lock().await.take().ok_or(DbError::TransactionClosed)?;
        Ok(tx.commit().await?)
    }

    async fn rollback(&self) -> Result<()> {
        let tx = self.tx.lock().await.take().ok_or(DbError::TransactionClosed)?;
        Ok(tx.rollback().await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::Change;
    use serde_json::json;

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
    fn builds_postgres_select() {
        let s = schema();
        let m = s.model("Warn").unwrap();
        let find = Find {
            filter: Filter::parse(
                m,
                Some(&json!({"guild_id": 1, "reason": {"contains": "50%", "mode": "insensitive"}})),
            )
            .unwrap(),
            order: Find::parse_order(m, Some(&json!({"case": "desc"}))).unwrap(),
            skip: 5,
            take: Some(10),
        };
        let stmt = select(Dialect::Postgres, m, &find);
        assert_eq!(
            stmt.sql,
            r#"SELECT "id", "guild_id", "case", "user_id", "reason" FROM "warns" WHERE ("guild_id" = $1 AND "reason" ILIKE $2 ESCAPE '\') ORDER BY "case" DESC NULLS FIRST, "id" ASC NULLS LAST LIMIT 10 OFFSET 5"#
        );
        assert_eq!(stmt.params[1].0, Value::Text("%50\\%%".into()));
    }

    #[test]
    fn identity_columns_get_no_default() {
        let s = Schema::from_json(
            br#"{"models":[{"name":"Note","table":"notes","primary_key":["id"],"fields":[
                {"name":"id","column":"id","kind":"int","auto":true,"default":0},
                {"name":"body","column":"body","kind":"text","default":""}]}]}"#,
        )
        .unwrap();
        let m = s.model("Note").unwrap();
        for d in [Dialect::Postgres, Dialect::Sqlite] {
            let sql = create_table(d, m);
            assert!(!sql.contains("DEFAULT 0"), "{sql}");
            assert!(sql.contains(r#""body" TEXT NOT NULL DEFAULT ''"#), "{sql}");
        }
    }

    #[test]
    fn sqlite_uses_glob_for_case_sensitive_matching() {
        let s = schema();
        let m = s.model("Warn").unwrap();
        let find = Find {
            filter: Filter::parse(m, Some(&json!({"reason": {"starts_with": "a*"}}))).unwrap(),
            skip: 2,
            ..Find::default()
        };
        let stmt = select(Dialect::Sqlite, m, &find);
        assert!(stmt.sql.contains(r#""reason" GLOB ?"#), "{}", stmt.sql);
        assert!(stmt.sql.ends_with("LIMIT -1 OFFSET 2"));
        assert_eq!(stmt.params[0].0, Value::Text("a[*]*".into()));
    }

    #[test]
    fn insensitive_equality_lowers_both_sides_on_postgres() {
        let s = schema();
        let m = s.model("Warn").unwrap();
        let f = Filter::parse(m, Some(&json!({"reason": {"equals": "Spam", "mode": "insensitive"}}))).unwrap();
        let stmt = count(Dialect::Postgres, m, &f);
        assert_eq!(stmt.sql, r#"SELECT COUNT(*) FROM "warns" WHERE lower("reason") = lower($1)"#);
    }

    #[test]
    fn builds_upsert_with_arithmetic() {
        let s = schema();
        let m = s.model("Warn").unwrap();
        let row = vec![Value::Null, Value::Int(1), Value::Int(7), Value::Int(9), Value::Null];
        let changes = Change::parse(m, &json!({"user_id": {"increment": 1}})).unwrap();
        let stmt = upsert(Dialect::Sqlite, m, 1, &row, &changes);
        assert_eq!(
            stmt.sql,
            r#"INSERT INTO "warns" ("guild_id", "case", "user_id", "reason") VALUES (?, ?, ?, ?) ON CONFLICT ("guild_id", "case") DO UPDATE SET "user_id" = "warns"."user_id" + ? RETURNING "id", "guild_id", "case", "user_id", "reason""#
        );
    }

    #[test]
    fn creates_tables_per_dialect() {
        let s = schema();
        let m = s.model("Warn").unwrap();
        assert_eq!(
            create_table(Dialect::Sqlite, m),
            r#"CREATE TABLE "warns" ("id" INTEGER PRIMARY KEY AUTOINCREMENT NOT NULL, "guild_id" INTEGER NOT NULL, "case" INTEGER NOT NULL, "user_id" INTEGER NOT NULL, "reason" TEXT DEFAULT 'none given')"#
        );
        assert!(
            create_table(Dialect::Postgres, m).contains(r#""id" BIGINT GENERATED BY DEFAULT AS IDENTITY NOT NULL"#)
        );
        assert!(create_table(Dialect::Postgres, m).ends_with(r#"PRIMARY KEY ("id"))"#));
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
