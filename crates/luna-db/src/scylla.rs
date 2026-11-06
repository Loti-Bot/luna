//! `scylla://` and `cassandra://`.
//!
//! CQL can only filter by partition key, clustering prefix or a secondary index, so the store
//! sends those conditions to the server and evaluates the full filter on the rows it gets
//! back. A filter with none of them scans the table. Writes are lightweight transactions:
//! `create` fails on an existing key and arithmetic updates compare-and-set, as on the other
//! backends. Unique constraints besides the primary key, auto ids and multi-statement
//! transactions have no Scylla equivalent and are refused.

use std::borrow::Cow;
use std::fmt::{Display, Write as _};
use std::sync::Arc;

use async_trait::async_trait;
use futures_util::StreamExt as _;
use scylla::client::caching_session::CachingSession;
use scylla::client::session_builder::SessionBuilder;
use scylla::value::{CqlTimestamp, CqlValue, Row as CqlRow};

use crate::error::{DbError, Result};
use crate::eval;
use crate::query::{Change, CmpOp, Filter, Find};
use crate::schema::{Kind, Model, Schema};
use crate::store::{Affected, Executor, Output, Store, Transaction};
use crate::value::{Row, Value};

/// Compare-and-set attempts before an update under contention gives up.
const CAS_ATTEMPTS: usize = 16;

fn backend(e: impl Display) -> DbError {
    DbError::Backend(e.to_string())
}

fn quote(name: &str) -> String {
    format!("\"{name}\"")
}

#[derive(Debug)]
pub struct ScyllaStore {
    session: CachingSession,
    keyspace: String,
    replication_factor: u32,
}

struct Target {
    hosts: Vec<String>,
    user: Option<(String, String)>,
    keyspace: String,
    tls: bool,
    replication_factor: u32,
}

fn percent_decode(s: &str) -> Result<String> {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            let hex = s.get(i + 1..i + 3).and_then(|h| u8::from_str_radix(h, 16).ok());
            out.push(hex.ok_or_else(|| DbError::Connect("bad percent-encoding in the URL".into()))?);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| DbError::Connect("the URL credentials are not UTF-8".into()))
}

/// `scylla://user:password@host1:9042,host2/keyspace?tls=true&replication_factor=3`.
/// Several hosts are allowed, so this is parsed by hand rather than as a single-authority URL.
fn parse_url(url: &str) -> Result<Target> {
    let bad = |msg: &str| DbError::Connect(format!("invalid Scylla URL: {msg}"));
    let rest = url.split_once("://").ok_or_else(|| bad("expected scylla://"))?.1;
    let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
    let (authority, keyspace) = rest.split_once('/').ok_or_else(|| bad("the path must name a keyspace"))?;
    let (user, hosts) = match authority.rsplit_once('@') {
        Some((creds, hosts)) => {
            let (u, p) = creds.split_once(':').unwrap_or((creds, ""));
            (Some((percent_decode(u)?, percent_decode(p)?)), hosts)
        }
        None => (None, authority),
    };
    let hosts: Vec<String> = hosts
        .split(',')
        .filter(|h| !h.is_empty())
        .map(|h| {
            if h.rsplit_once(':').is_some_and(|(_, p)| p.parse::<u16>().is_ok()) {
                h.to_owned()
            } else {
                format!("{h}:9042")
            }
        })
        .collect();
    if hosts.is_empty() {
        return Err(bad("no hosts"));
    }
    let keyspace = keyspace.trim_end_matches('/').to_owned();
    let valid =
        !keyspace.is_empty() && keyspace.len() <= 48 && keyspace.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    if !valid {
        return Err(bad("the keyspace must be letters, digits and underscores"));
    }
    let mut tls = false;
    let mut replication_factor = 1;
    for pair in query.split('&').filter(|p| !p.is_empty()) {
        match pair.split_once('=').unwrap_or((pair, "")) {
            ("tls" | "ssl", v) => tls = matches!(v, "true" | "1" | "yes"),
            ("replication_factor", v) => {
                replication_factor = v.parse().map_err(|_| bad("replication_factor must be a number"))?;
            }
            (k, _) => return Err(bad(&format!("unknown option {k:?}"))),
        }
    }
    Ok(Target { hosts, user, keyspace, tls, replication_factor })
}

fn check_schema(schema: &Schema) -> Result<()> {
    for m in &schema.models {
        if m.keys.len() > 1 {
            return Err(DbError::schema(format!(
                "{}: Scylla only enforces uniqueness on the primary key; make the unique fields the primary key or drop the constraint",
                m.name
            )));
        }
        if let Some(a) = m.auto_field() {
            return Err(DbError::schema(format!(
                "{}.{}: Scylla cannot generate sequential ids; use a UUID or a snowflake as the key",
                m.name, m.fields[a].name
            )));
        }
        if let Some(i) = m.indexes.iter().find(|i| i.len() > 1) {
            return Err(DbError::schema(format!(
                "{}: Scylla indexes cover one column, not ({})",
                m.name,
                m.names(i).join(", ")
            )));
        }
    }
    Ok(())
}

fn to_cql(value: &Value) -> Option<CqlValue> {
    Some(match value {
        Value::Null => return None,
        Value::Int(i) => CqlValue::BigInt(*i),
        Value::Float(f) => CqlValue::Double(*f),
        Value::Bool(b) => CqlValue::Boolean(*b),
        Value::Text(s) => CqlValue::Text(s.clone()),
        Value::Bytes(b) => CqlValue::Blob(b.clone()),
        Value::Json(j) => CqlValue::Text(j.to_string()),
        Value::Timestamp(t) => CqlValue::Timestamp(CqlTimestamp(t.timestamp_millis())),
        Value::Uuid(u) => CqlValue::Uuid(*u),
    })
}

/// CQL timestamps hold milliseconds. Every timestamp is cut to that on the way in, in records,
/// updates and filters alike, so a record written with microseconds is found again by the
/// same value and `create` returns what a later read returns.
fn to_millis(value: &Value) -> Value {
    match value {
        Value::Timestamp(t) => {
            chrono::DateTime::from_timestamp_millis(t.timestamp_millis()).map_or(Value::Null, Value::Timestamp)
        }
        other => other.clone(),
    }
}

fn has_timestamps(model: &Model) -> bool {
    model.fields.iter().any(|f| f.kind == Kind::Timestamp)
}

fn row_millis(row: &Row) -> Row {
    row.iter().map(to_millis).collect()
}

fn changes_millis(changes: &[Change]) -> Vec<Change> {
    changes
        .iter()
        .map(|c| match c {
            Change::Set(f, v) => Change::Set(*f, to_millis(v)),
            Change::Arith(..) => c.clone(),
        })
        .collect()
}

fn filter_millis(filter: &Filter) -> Filter {
    match filter {
        Filter::And(parts) => Filter::And(parts.iter().map(filter_millis).collect()),
        Filter::Or(parts) => Filter::Or(parts.iter().map(filter_millis).collect()),
        Filter::Not(inner) => Filter::Not(Box::new(filter_millis(inner))),
        Filter::Compare { field, op, value } => Filter::Compare { field: *field, op: *op, value: to_millis(value) },
        Filter::In { field, values, negated } => {
            Filter::In { field: *field, values: values.iter().map(to_millis).collect(), negated: *negated }
        }
        Filter::All | Filter::Null { .. } | Filter::Text { .. } => filter.clone(),
    }
}

/// Whether a record that reads `value` may hold nothing in the column: required fields added by
/// `push()` are null on older rows, and `from_cql` reads those as the default.
fn may_be_unset(model: &Model, field: usize, value: &Value) -> bool {
    !model.fields[field].nullable && model.defaults[field].as_ref() == Some(value)
}

fn from_cql(model: &Model, field: usize, cell: Option<CqlValue>) -> Result<Value> {
    let f = &model.fields[field];
    let corrupt = || DbError::Backend(format!("{}.{} holds a value that does not match the model", model.name, f.name));
    let Some(cell) = cell else {
        // Columns added by push() are null on older rows; those read as the field's default.
        return match (&model.defaults[field], f.nullable) {
            (_, true) => Ok(Value::Null),
            (Some(d), false) => Ok(d.clone()),
            (None, false) => Err(DbError::Backend(format!(
                "{}.{} is null in the database but required by the model",
                model.name, f.name
            ))),
        };
    };
    Ok(match (f.kind, cell) {
        (Kind::Int, CqlValue::BigInt(i)) => Value::Int(i),
        (Kind::Int, CqlValue::Int(i)) => Value::Int(i.into()),
        (Kind::Int, CqlValue::SmallInt(i)) => Value::Int(i.into()),
        (Kind::Int, CqlValue::TinyInt(i)) => Value::Int(i.into()),
        (Kind::Float, CqlValue::Double(x)) => Value::Float(x),
        (Kind::Float, CqlValue::Float(x)) => Value::Float(x.into()),
        (Kind::Bool, CqlValue::Boolean(b)) => Value::Bool(b),
        (Kind::Text, CqlValue::Text(s) | CqlValue::Ascii(s)) => Value::Text(s),
        (Kind::Bytes, CqlValue::Blob(b)) => Value::Bytes(b),
        (Kind::Json, CqlValue::Text(s)) => Value::Json(serde_json::from_str(&s).map_err(|_| corrupt())?),
        (Kind::Timestamp, CqlValue::Timestamp(CqlTimestamp(ms))) => {
            Value::Timestamp(chrono::DateTime::from_timestamp_millis(ms).ok_or_else(corrupt)?)
        }
        (Kind::Uuid, CqlValue::Uuid(u)) => Value::Uuid(u),
        (Kind::Uuid, CqlValue::Timeuuid(u)) => Value::Uuid(*u.as_ref()),
        _ => return Err(corrupt()),
    })
}

fn cql_type(kind: Kind) -> &'static str {
    match kind {
        Kind::Int => "bigint",
        Kind::Float => "double",
        Kind::Bool => "boolean",
        Kind::Text | Kind::Json => "text",
        Kind::Bytes => "blob",
        Kind::Timestamp => "timestamp",
        Kind::Uuid => "uuid",
    }
}

/// The part of a filter CQL can evaluate.
#[derive(Debug, Default)]
struct Plan {
    clause: String,
    values: Vec<Option<CqlValue>>,
    /// Every partition key column is fixed to one value, so rows arrive in primary key order.
    single_partition: bool,
    /// The clause is the whole filter, so the server can count on its own.
    exact: bool,
}

fn conjuncts(filter: &Filter) -> Vec<&Filter> {
    match filter {
        Filter::All => Vec::new(),
        Filter::And(parts) => parts.iter().collect(),
        other => vec![other],
    }
}

fn plan(model: &Model, filter: &Filter) -> Plan {
    let parts = conjuncts(filter);
    let eq = |field: usize| {
        parts.iter().position(|p| matches!(p, Filter::Compare { field: f, op: CmpOp::Eq, .. } if *f == field))
    };
    let mut used = Vec::new();
    let mut single = true;
    for &col in &model.partition {
        if let Some(i) = eq(col) {
            used.push(i);
        } else if let Some(i) = parts.iter().position(
            |p| matches!(p, Filter::In { field, negated: false, values } if *field == col && !values.is_empty()),
        ) {
            used.push(i);
            single = false;
        } else {
            used.clear();
            break;
        }
    }
    if used.is_empty() {
        // No partition restriction: fall back to one equality on a secondary index. Not for a
        // field's default, though: rows written before push() added the column hold null there,
        // read as the default, and are missing from the index.
        let unset_default = |i: usize| match parts[i] {
            Filter::Compare { field, value, .. } => may_be_unset(model, *field, value),
            _ => false,
        };
        if let Some(i) = model.indexes.iter().find_map(|idx| eq(idx[0]).filter(|&i| !unset_default(i))) {
            used.push(i);
        }
        single = false;
    } else {
        for &col in &model.primary_key()[model.partition.len()..] {
            match eq(col) {
                Some(i) => used.push(i),
                None => break,
            }
        }
    }
    let mut out =
        Plan { single_partition: single && !used.is_empty(), exact: used.len() == parts.len(), ..Plan::default() };
    for (n, &i) in used.iter().enumerate() {
        out.clause.push_str(if n == 0 { " WHERE " } else { " AND " });
        match parts[i] {
            Filter::Compare { field, value, .. } => {
                let _ = write!(out.clause, "{} = ?", quote(&model.fields[*field].column));
                out.values.push(to_cql(value));
            }
            Filter::In { field, values, .. } => {
                let marks = vec!["?"; values.len()].join(", ");
                let _ = write!(out.clause, "{} IN ({marks})", quote(&model.fields[*field].column));
                out.values.extend(values.iter().map(to_cql));
            }
            _ => unreachable!("only equalities and IN are planned"),
        }
    }
    out
}

/// Scylla's default `max_partition_key_restrictions_per_query`: a query naming more partitions
/// than this is refused.
const MAX_PARTITION_KEYS: usize = 100;

fn distinct(values: &[Value]) -> Vec<Value> {
    let mut out: Vec<Value> = Vec::with_capacity(values.len());
    for v in values {
        if !out.contains(v) {
            out.push(v.clone());
        }
    }
    out
}

/// Splits the largest top-level `IN` on a partition key column, when the plan would send more
/// than [`MAX_PARTITION_KEYS`] partitions, into filters that each stay under the limit.
/// The chunks hold distinct values, so the row sets are disjoint.
fn split_partition_in(model: &Model, filter: &Filter) -> Option<Vec<Filter>> {
    let parts = conjuncts(filter);
    let mut widths = Vec::with_capacity(model.partition.len());
    for &col in &model.partition {
        let width = parts.iter().enumerate().find_map(|(i, p)| match p {
            Filter::Compare { field, op: CmpOp::Eq, .. } if *field == col => Some((i, 1)),
            Filter::In { field, values, negated: false } if *field == col && !values.is_empty() => {
                Some((i, values.len()))
            }
            _ => None,
        });
        // Without a restriction on every partition column, the plan does not use them.
        widths.push(width?);
    }
    let product = widths.iter().fold(1_usize, |acc, (_, n)| acc.saturating_mul(*n));
    if product <= MAX_PARTITION_KEYS {
        return None;
    }
    let &(at, width) = widths.iter().max_by_key(|(_, n)| *n)?;
    let Filter::In { field, values, .. } = parts[at] else { return None };
    let chunk = (MAX_PARTITION_KEYS / (product / width).max(1)).max(1);
    Some(
        distinct(values)
            .chunks(chunk)
            .map(|c| {
                let mut each: Vec<Filter> = parts.iter().map(|p| (*p).clone()).collect();
                each[at] = Filter::In { field: *field, values: c.to_vec(), negated: false };
                Filter::and(each)
            })
            .collect(),
    )
}

/// Rewrites a top-level `field IN (a, b)` on an indexed field into one filter per value.
fn split_indexed_in(model: &Model, filter: &Filter) -> Option<Vec<Filter>> {
    let parts = conjuncts(filter);
    let (at, field, values) = parts.iter().enumerate().find_map(|(i, p)| match p {
        Filter::In { field, values, negated: false } if model.indexes.iter().any(|idx| idx[0] == *field) => {
            Some((i, *field, values))
        }
        _ => None,
    })?;
    Some(
        distinct(values)
            .into_iter()
            .map(|v| {
                let mut each: Vec<Filter> = parts.iter().map(|p| (*p).clone()).collect();
                each[at] = Filter::Compare { field, op: CmpOp::Eq, value: v };
                Filter::and(each)
            })
            .collect(),
    )
}

impl ScyllaStore {
    pub async fn connect(url: &str, schema: &Schema) -> Result<Self> {
        check_schema(schema)?;
        let target = parse_url(url)?;
        let mut builder = SessionBuilder::new().known_nodes(&target.hosts);
        if let Some((user, password)) = &target.user {
            builder = builder.user(user, password);
        }
        if target.tls {
            let roots = rustls::RootCertStore { roots: webpki_roots::TLS_SERVER_ROOTS.to_vec() };
            let config =
                rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
                    .with_safe_default_protocol_versions()
                    .map_err(|e| DbError::Connect(e.to_string()))?
                    .with_root_certificates(roots)
                    .with_no_client_auth();
            builder = builder.tls_context(Some(Arc::new(config)));
        }
        let session = builder.build().await.map_err(|e| DbError::Connect(e.to_string()))?;
        Ok(Self {
            session: CachingSession::from(session, 512),
            keyspace: target.keyspace,
            replication_factor: target.replication_factor,
        })
    }

    fn filter<'f>(model: &Model, filter: &'f Filter) -> Cow<'f, Filter> {
        if has_timestamps(model) { Cow::Owned(filter_millis(filter)) } else { Cow::Borrowed(filter) }
    }

    fn changes<'c>(model: &Model, changes: &'c [Change]) -> Cow<'c, [Change]> {
        if has_timestamps(model) { Cow::Owned(changes_millis(changes)) } else { Cow::Borrowed(changes) }
    }

    fn table(&self, model: &Model) -> String {
        format!("{}.{}", quote(&self.keyspace), quote(&model.table))
    }

    fn columns(model: &Model) -> String {
        model.fields.iter().map(|f| quote(&f.column)).collect::<Vec<_>>().join(", ")
    }

    fn decode(model: &Model, row: CqlRow) -> Result<Row> {
        row.columns.into_iter().enumerate().map(|(i, c)| from_cql(model, i, c)).collect()
    }

    /// Streams the rows the plan selects and keeps those the whole filter matches. Stops early
    /// once `limit` rows matched, which callers only pass when the order needs no sorting.
    async fn scan(&self, model: &Model, filter: &Filter, limit: Option<usize>) -> Result<Vec<Row>> {
        if let Some(split) = split_partition_in(model, filter) {
            let mut out = Vec::new();
            for f in split {
                out.extend(Box::pin(self.scan(model, &f, None)).await?);
            }
            return Ok(out);
        }
        let plan = plan(model, filter);
        if plan.clause.is_empty()
            && let Some(split) = split_indexed_in(model, filter)
        {
            // CQL cannot send IN on a secondary index, but one indexed lookup per value can.
            // The values are distinct, so the row sets are disjoint.
            let mut out = Vec::new();
            for f in split {
                out.extend(Box::pin(self.scan(model, &f, None)).await?);
            }
            return Ok(out);
        }
        let cql = format!("SELECT {} FROM {}{}", Self::columns(model), self.table(model), plan.clause);
        let mut rows = self
            .session
            .execute_iter(cql, plan.values)
            .await
            .map_err(backend)?
            .rows_stream::<CqlRow>()
            .map_err(backend)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await {
            let row = Self::decode(model, row.map_err(backend)?)?;
            if eval::matches(filter, &row) {
                out.push(row);
                if limit.is_some_and(|l| out.len() >= l) {
                    break;
                }
            }
        }
        Ok(out)
    }

    async fn get(&self, model: &Model, row: &Row) -> Result<Option<Row>> {
        Ok(self.scan(model, &Filter::key(model.primary_key(), row), Some(1)).await?.pop())
    }

    /// Runs a conditional statement and reports whether it was applied.
    async fn lwt(&self, cql: String, values: Vec<Option<CqlValue>>) -> Result<bool> {
        let result = self.session.execute_unpaged(cql, values).await.map_err(backend)?;
        let rows = result.into_rows_result().map_err(backend)?;
        let first = rows.maybe_first_row::<CqlRow>().map_err(backend)?;
        Ok(matches!(first.and_then(|r| r.columns.into_iter().next().flatten()), Some(CqlValue::Boolean(true))))
    }

    fn key_clause(model: &Model, row: &Row, values: &mut Vec<Option<CqlValue>>) -> String {
        let parts: Vec<String> = model
            .primary_key()
            .iter()
            .map(|&f| {
                values.push(to_cql(&row[f]));
                format!("{} = ?", quote(&model.fields[f].column))
            })
            .collect();
        parts.join(" AND ")
    }

    /// Nulls are left out rather than written, so an insert creates no tombstones.
    async fn insert_if_absent(&self, model: &Model, row: &Row) -> Result<bool> {
        let present: Vec<usize> = (0..model.fields.len()).filter(|&f| !row[f].is_null()).collect();
        let cols: Vec<String> = present.iter().map(|&f| quote(&model.fields[f].column)).collect();
        let cql = format!(
            "INSERT INTO {} ({}) VALUES ({}) IF NOT EXISTS",
            self.table(model),
            cols.join(", "),
            vec!["?"; present.len()].join(", ")
        );
        self.lwt(cql, present.iter().map(|&f| to_cql(&row[f])).collect()).await
    }

    /// Writes `changes` over `current` if the record still holds the values arithmetic was
    /// computed from. Returns the new row, or `None` if the record changed or disappeared.
    async fn write_changes(&self, model: &Model, current: &Row, changes: &[Change]) -> Result<Option<Row>> {
        let new = eval::apply(model, current, changes)?;
        let mut values = Vec::new();
        let sets: Vec<String> = changes
            .iter()
            .map(|c| {
                values.push(to_cql(&new[c.field()]));
                format!("{} = ?", quote(&model.fields[c.field()].column))
            })
            .collect();
        let key = Self::key_clause(model, current, &mut values);
        let mut conditions = Vec::new();
        for c in changes.iter().filter(|c| c.is_arith()) {
            let f = c.field();
            let col = quote(&model.fields[f].column);
            if !conditions.iter().any(|existing: &String| existing.starts_with(&col)) {
                values.push(to_cql(&current[f]));
                // A default read from an unset column is stored as null, which `= ?` never matches.
                conditions.push(if may_be_unset(model, f, &current[f]) {
                    format!("{col} IN (?, null)")
                } else {
                    format!("{col} = ?")
                });
            }
        }
        let condition = if conditions.is_empty() { "EXISTS".to_owned() } else { conditions.join(" AND ") };
        let cql = format!("UPDATE {} SET {} WHERE {key} IF {condition}", self.table(model), sets.join(", "));
        Ok(self.lwt(cql, values).await?.then_some(new))
    }

    async fn update_one(&self, model: &Model, mut current: Row, changes: &[Change]) -> Result<Option<Row>> {
        for _ in 0..CAS_ATTEMPTS {
            if let Some(new) = self.write_changes(model, &current, changes).await? {
                return Ok(Some(new));
            }
            match self.get(model, &current).await? {
                Some(fresh) => current = fresh,
                None => return Ok(None),
            }
        }
        Err(DbError::Conflict(format!("{}: the record kept changing during the update", model.name)))
    }

    async fn keyspace_exists(&self) -> Result<bool> {
        let cql = "SELECT keyspace_name FROM system_schema.keyspaces WHERE keyspace_name = ?";
        let result = self.session.execute_unpaged(cql, (self.keyspace.as_str(),)).await.map_err(backend)?;
        Ok(result.into_rows_result().map_err(backend)?.rows_num() > 0)
    }

    async fn names(&self, cql: &'static str, table: &str) -> Result<Vec<String>> {
        let result = self.session.execute_unpaged(cql, (self.keyspace.as_str(), table)).await.map_err(backend)?;
        let rows = result.into_rows_result().map_err(backend)?;
        rows.rows::<(String,)>().map_err(backend)?.map(|r| r.map(|(n,)| n).map_err(backend)).collect()
    }

    async fn ddl(&self, cql: String) -> Result<()> {
        self.session.get_session().query_unpaged(cql, ()).await.map_err(backend)?;
        Ok(())
    }
}

#[async_trait]
impl Executor for ScyllaStore {
    async fn find(&self, model: &Model, find: &Find) -> Result<Vec<Row>> {
        let find = &Find { filter: Self::filter(model, &find.filter).into_owned(), ..find.clone() };
        let in_order = find.order.is_empty() && plan(model, &find.filter).single_partition;
        let limit = find.take.filter(|_| in_order).and_then(|t| usize::try_from(t.saturating_add(find.skip)).ok());
        let rows = self.scan(model, &find.filter, limit).await?;
        Ok(eval::page(model, find, rows))
    }

    async fn count(&self, model: &Model, filter: &Filter) -> Result<u64> {
        let filter = &*Self::filter(model, filter);
        let p = plan(model, filter);
        if !p.exact || split_partition_in(model, filter).is_some() {
            return Ok(self.scan(model, filter, None).await?.len() as u64);
        }
        let cql = format!("SELECT COUNT(*) FROM {}{}", self.table(model), p.clause);
        let result = self.session.execute_unpaged(cql, p.values).await.map_err(backend)?;
        let (n,) = result.into_rows_result().map_err(backend)?.single_row::<(i64,)>().map_err(backend)?;
        Ok(u64::try_from(n).unwrap_or(0))
    }

    /// Without `skip_duplicates`, keys are checked up front so a batch with a duplicate writes
    /// nothing; a key created concurrently after the check still fails that one row.
    async fn insert(&self, model: &Model, rows: Vec<Row>, skip_duplicates: bool) -> Result<Vec<Row>> {
        let rows: Vec<Row> = if has_timestamps(model) { rows.iter().map(row_millis).collect() } else { rows };
        let violation =
            || DbError::UniqueViolation { model: model.name.clone(), fields: model.names(model.primary_key()) };
        if !skip_duplicates && rows.len() > 1 {
            let mut seen = std::collections::HashSet::new();
            for row in &rows {
                let key = crate::value::KeyPart::key(row, model.primary_key());
                if !seen.insert(key) || self.get(model, row).await?.is_some() {
                    return Err(violation());
                }
            }
        }
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            if self.insert_if_absent(model, &row).await? {
                out.push(row);
            } else if !skip_duplicates {
                return Err(violation());
            }
        }
        Ok(out)
    }

    async fn update(&self, model: &Model, filter: &Filter, changes: &[Change], output: Output) -> Result<Affected> {
        let (filter, changes) = (&*Self::filter(model, filter), &*Self::changes(model, changes));
        let mut affected = Affected::default();
        for row in self.scan(model, filter, None).await? {
            if let Some(new) = self.update_one(model, row, changes).await? {
                affected.count += 1;
                if output == Output::Rows {
                    affected.rows.push(new);
                }
            }
        }
        Ok(affected)
    }

    async fn delete(&self, model: &Model, filter: &Filter, output: Output) -> Result<Affected> {
        let filter = &*Self::filter(model, filter);
        let mut affected = Affected::default();
        for row in self.scan(model, filter, None).await? {
            let mut values = Vec::new();
            let key = Self::key_clause(model, &row, &mut values);
            if self.lwt(format!("DELETE FROM {} WHERE {key} IF EXISTS", self.table(model)), values).await? {
                affected.count += 1;
                if output == Output::Rows {
                    affected.rows.push(row);
                }
            }
        }
        Ok(affected)
    }

    async fn upsert(&self, model: &Model, _key: usize, create: Row, changes: &[Change]) -> Result<Row> {
        let create = if has_timestamps(model) { row_millis(&create) } else { create };
        let changes = &*Self::changes(model, changes);
        for _ in 0..CAS_ATTEMPTS {
            match self.get(model, &create).await? {
                None => {
                    if self.insert_if_absent(model, &create).await? {
                        return Ok(create);
                    }
                }
                Some(current) if changes.is_empty() => return Ok(current),
                Some(current) => {
                    if let Some(new) = self.write_changes(model, &current, changes).await? {
                        return Ok(new);
                    }
                }
            }
        }
        Err(DbError::Conflict(format!("{}: the record kept changing during the upsert", model.name)))
    }
}

#[async_trait]
impl Store for ScyllaStore {
    fn backend(&self) -> &'static str {
        "scylla"
    }

    async fn push(&self, schema: &Schema) -> Result<Vec<String>> {
        check_schema(schema)?;
        let mut changes = Vec::new();
        if !self.keyspace_exists().await? {
            let create = format!(
                "CREATE KEYSPACE IF NOT EXISTS {} WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': {}}}",
                quote(&self.keyspace),
                self.replication_factor
            );
            // Scylla 6 puts new keyspaces on tablets, which refuse the lightweight transactions
            // every write here relies on. Cassandra and older Scylla do not know the option.
            if self.ddl(format!("{create} AND tablets = {{'enabled': false}}")).await.is_err() {
                self.ddl(create).await?;
            }
            changes.push(format!("created keyspace {}", self.keyspace));
        }
        for model in &schema.models {
            let existing = self
                .names(
                    "SELECT column_name FROM system_schema.columns WHERE keyspace_name = ? AND table_name = ?",
                    &model.table,
                )
                .await?;
            if existing.is_empty() {
                let cols: Vec<String> =
                    model.fields.iter().map(|f| format!("{} {}", quote(&f.column), cql_type(f.kind))).collect();
                let names =
                    |fields: &[usize]| fields.iter().map(|&f| quote(&model.fields[f].column)).collect::<Vec<_>>();
                let mut key = format!("({})", names(&model.partition).join(", "));
                for c in names(&model.primary_key()[model.partition.len()..]) {
                    key.push_str(", ");
                    key.push_str(&c);
                }
                self.ddl(format!(
                    "CREATE TABLE IF NOT EXISTS {} ({}, PRIMARY KEY ({key}))",
                    self.table(model),
                    cols.join(", ")
                ))
                .await?;
                changes.push(format!("created table {}", model.table));
            } else {
                for (i, f) in model.fields.iter().enumerate() {
                    if existing.contains(&f.column) {
                        continue;
                    }
                    if !f.nullable && model.defaults[i].is_none() {
                        return Err(DbError::schema(format!(
                            "{}.{} is new and required: give it a default or make it optional so existing rows can be read",
                            model.name, f.name
                        )));
                    }
                    self.ddl(format!(
                        "ALTER TABLE {} ADD {} {}",
                        self.table(model),
                        quote(&f.column),
                        cql_type(f.kind)
                    ))
                    .await?;
                    changes.push(format!("added column {}.{}", model.table, f.column));
                }
            }
            let indexes = self
                .names(
                    "SELECT index_name FROM system_schema.indexes WHERE keyspace_name = ? AND table_name = ?",
                    &model.table,
                )
                .await?;
            for index in &model.indexes {
                let name = model.index_name(index, "idx");
                if indexes.contains(&name) {
                    continue;
                }
                let col = quote(&model.fields[index[0]].column);
                self.ddl(format!("CREATE INDEX IF NOT EXISTS {} ON {} ({col})", quote(&name), self.table(model)))
                    .await?;
                changes.push(format!("created index {name}"));
            }
        }
        Ok(changes)
    }

    async fn begin(&self) -> Result<Box<dyn Transaction>> {
        Err(DbError::Unsupported("transactions on Scylla (it has no multi-statement transactions)".into()))
    }

    async fn close(&self) {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn schema() -> Schema {
        Schema::from_json(
            br#"{"models":[{"name":"Warn","table":"warns","primary_key":["guild_id","user_id","at"],"indexes":[["moderator"]],"fields":[
                {"name":"guild_id","column":"guild_id","kind":"int"},
                {"name":"user_id","column":"user_id","kind":"int"},
                {"name":"at","column":"at","kind":"timestamp"},
                {"name":"moderator","column":"moderator","kind":"int"},
                {"name":"reason","column":"reason","kind":"text"}]}]}"#,
        )
        .unwrap()
    }

    #[test]
    fn plans_partition_and_clustering_prefix() {
        let s = schema();
        let m = s.model("Warn").unwrap();
        let f = Filter::parse(m, Some(&json!({"guild_id": 1, "user_id": 2, "reason": {"contains": "x"}}))).unwrap();
        let p = plan(m, &f);
        assert_eq!(p.clause, r#" WHERE "guild_id" = ? AND "user_id" = ?"#);
        assert!(p.single_partition && !p.exact);
    }

    #[test]
    fn falls_back_to_an_index_then_a_scan() {
        let s = schema();
        let m = s.model("Warn").unwrap();
        let p = plan(m, &Filter::parse(m, Some(&json!({"moderator": 5}))).unwrap());
        assert_eq!(p.clause, r#" WHERE "moderator" = ?"#);
        assert!(!p.single_partition && p.exact);
        let p = plan(m, &Filter::parse(m, Some(&json!({"user_id": 2}))).unwrap());
        assert!(p.clause.is_empty() && !p.exact);
        let p = plan(m, &Filter::parse(m, Some(&json!({"guild_id": {"in": [1, 2]}}))).unwrap());
        assert_eq!(p.clause, r#" WHERE "guild_id" IN (?, ?)"#);
        assert!(!p.single_partition);
    }

    #[test]
    fn splits_partition_key_lists_over_the_server_limit() {
        let s = schema();
        let m = s.model("Warn").unwrap();
        let few = Filter::parse(m, Some(&json!({"guild_id": {"in": (0..100).collect::<Vec<_>>()}}))).unwrap();
        assert!(split_partition_in(m, &few).is_none());
        let ids: Vec<i64> = (0..250).chain(0..10).collect();
        let many = Filter::parse(m, Some(&json!({"guild_id": {"in": ids}, "reason": "x"}))).unwrap();
        let split = split_partition_in(m, &many).unwrap();
        let sizes: Vec<usize> = split
            .iter()
            .map(|f| match conjuncts(f)[0] {
                Filter::In { values, .. } => values.len(),
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(sizes, [100, 100, 50], "duplicates dropped, other conditions kept");
        assert!(split.iter().all(|f| conjuncts(f).len() == 2));
        let unplanned = Filter::parse(m, Some(&json!({"user_id": {"in": (0..500).collect::<Vec<_>>()}}))).unwrap();
        assert!(split_partition_in(m, &unplanned).is_none(), "only lists the plan would send");
    }

    #[test]
    fn a_default_is_not_looked_up_in_the_index() {
        let s = Schema::from_json(
            br#"{"models":[{"name":"P","table":"p","primary_key":["id"],"indexes":[["level"]],"fields":[
                {"name":"id","column":"id","kind":"int"},
                {"name":"level","column":"level","kind":"int","default":1}]}]}"#,
        )
        .unwrap();
        let m = s.model("P").unwrap();
        let p = plan(m, &Filter::parse(m, Some(&json!({"level": 5}))).unwrap());
        assert_eq!(p.clause, r#" WHERE "level" = ?"#);
        let p = plan(m, &Filter::parse(m, Some(&json!({"level": 1}))).unwrap());
        assert!(p.clause.is_empty() && !p.exact, "rows from before push() hold null, not 1");
    }

    #[test]
    fn timestamps_are_cut_to_milliseconds_in_filters_too() {
        let s = schema();
        let m = s.model("Warn").unwrap();
        let f = Filter::parse(m, Some(&json!({"at": {"in": ["2026-01-01T00:00:00.123456Z"]}}))).unwrap();
        let Filter::In { values, .. } = filter_millis(&f) else { panic!() };
        assert_eq!(values[0].to_json(), json!("2026-01-01T00:00:00.123000Z"));
    }

    #[test]
    fn parses_multi_host_urls() {
        let t = parse_url("scylla://bot:p%40ss@10.0.0.1,10.0.0.2:19042/luna?tls=true&replication_factor=3").unwrap();
        assert_eq!(t.hosts, vec!["10.0.0.1:9042", "10.0.0.2:19042"]);
        assert_eq!(t.user, Some(("bot".into(), "p@ss".into())));
        assert_eq!((t.keyspace.as_str(), t.tls, t.replication_factor), ("luna", true, 3));
        assert!(parse_url("scylla://host/bad-name").is_err());
        assert!(parse_url("scylla://host/ks?nope=1").is_err());
    }
}
