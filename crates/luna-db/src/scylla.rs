//! `scylla://` and `cassandra://`.
//!
//! CQL only filters by partition key, clustering prefix or a secondary index, so the server gets
//! those conditions and the full filter runs on the rows it sends back. Every write is a
//! lightweight transaction, so taken keys and concurrent arithmetic behave as on other backends.

mod cql;
mod plan;

use std::borrow::Cow;
use std::collections::HashSet;
use std::fmt::Display;
use std::sync::Arc;

use async_trait::async_trait;
use futures_util::StreamExt as _;
use scylla::client::caching_session::CachingSession;
use scylla::client::session_builder::SessionBuilder;
use scylla::value::{CqlValue, Row as CqlRow};

use crate::error::{DbError, Result};
use crate::eval;
use crate::query::{Change, Filter, Find};
use crate::schema::{Model, Schema};
use crate::store::{Affected, Executor, Output, Store, Transaction};
use crate::value::{KeyPart, Row};

use self::cql::{changes_millis, cql_type, filter_millis, from_cql, has_timestamps, may_be_unset, row_millis, to_cql};
use self::plan::{plan, split_indexed_in, split_partition_in};

/// Compare-and-set attempts before an update under contention gives up.
const CAS_ATTEMPTS: usize = 16;

fn backend(error: impl Display) -> DbError {
    DbError::Backend(error.to_string())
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

fn percent_decode(text: &str) -> Result<String> {
    let bytes = text.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut position = 0;

    while position < bytes.len() {
        if bytes[position] != b'%' {
            decoded.push(bytes[position]);
            position += 1;
            continue;
        }

        let byte = text.get(position + 1..position + 3).and_then(|hex| u8::from_str_radix(hex, 16).ok());
        decoded.push(byte.ok_or_else(|| DbError::Connect("bad percent-encoding in the URL".into()))?);
        position += 3;
    }

    String::from_utf8(decoded).map_err(|_| DbError::Connect("the URL credentials are not UTF-8".into()))
}

/// `scylla://user:password@host1:9042,host2/keyspace?tls=true&replication_factor=3`.
/// Several hosts are allowed, so this is parsed by hand rather than as a single-authority URL.
fn parse_url(url: &str) -> Result<Target> {
    let invalid = |reason: &str| DbError::Connect(format!("invalid Scylla URL: {reason}"));

    let (_, address) = url.split_once("://").ok_or_else(|| invalid("expected scylla://"))?;
    let (address, options) = address.split_once('?').unwrap_or((address, ""));
    let (authority, keyspace) = address.split_once('/').ok_or_else(|| invalid("the path must name a keyspace"))?;

    let (user, hosts) = match authority.rsplit_once('@') {
        Some((credentials, hosts)) => {
            let (name, password) = credentials.split_once(':').unwrap_or((credentials, ""));
            (Some((percent_decode(name)?, percent_decode(password)?)), hosts)
        }
        None => (None, authority),
    };

    let hosts: Vec<String> = hosts.split(',').filter(|host| !host.is_empty()).map(with_port).collect();
    if hosts.is_empty() {
        return Err(invalid("no hosts"));
    }

    let keyspace = keyspace.trim_end_matches('/').to_owned();
    let is_valid_keyspace = !keyspace.is_empty()
        && keyspace.len() <= 48
        && keyspace.chars().all(|character| character.is_ascii_alphanumeric() || character == '_');
    if !is_valid_keyspace {
        return Err(invalid("the keyspace must be letters, digits and underscores"));
    }

    let mut tls = false;
    let mut replication_factor = 1;
    for option in options.split('&').filter(|option| !option.is_empty()) {
        match option.split_once('=').unwrap_or((option, "")) {
            ("tls" | "ssl", setting) => tls = matches!(setting, "true" | "1" | "yes"),
            ("replication_factor", setting) => {
                replication_factor = setting.parse().map_err(|_| invalid("replication_factor must be a number"))?;
            }
            (name, _) => return Err(invalid(&format!("unknown option {name:?}"))),
        }
    }

    Ok(Target { hosts, user, keyspace, tls, replication_factor })
}

fn with_port(host: &str) -> String {
    let has_port = host.rsplit_once(':').is_some_and(|(_, port)| port.parse::<u16>().is_ok());
    if has_port { host.to_owned() } else { format!("{host}:9042") }
}

fn check_schema(schema: &Schema) -> Result<()> {
    for model in &schema.models {
        if model.keys.len() > 1 {
            return Err(DbError::schema(format!(
                "{}: Scylla only enforces uniqueness on the primary key; make the unique fields the primary key or drop the constraint",
                model.name
            )));
        }

        if let Some(auto_field) = model.auto_field() {
            return Err(DbError::schema(format!(
                "{}.{}: Scylla cannot generate sequential ids; use a UUID or a snowflake as the key",
                model.name, model.fields[auto_field].name
            )));
        }

        if let Some(index) = model.indexes.iter().find(|index| index.len() > 1) {
            return Err(DbError::schema(format!(
                "{}: Scylla indexes cover one column, not ({})",
                model.name,
                model.names(index).join(", ")
            )));
        }
    }

    Ok(())
}

#[expect(deprecated, reason = "aws-lc, the provider rustls recommends, needs a C toolchain")]
fn tls_config() -> Result<rustls::ClientConfig> {
    let roots = rustls::RootCertStore { roots: webpki_roots::TLS_SERVER_ROOTS.to_vec() };
    let config = rustls::ClientConfig::builder_with_provider(Arc::new(rustls::crypto::ring::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|error| DbError::Connect(error.to_string()))?
        .with_root_certificates(roots)
        .with_no_client_auth();

    Ok(config)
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
            builder = builder.tls_context(Some(Arc::new(tls_config()?)));
        }

        let session = builder.build().await.map_err(|error| DbError::Connect(error.to_string()))?;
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
        model.fields.iter().map(|field| quote(&field.column)).collect::<Vec<_>>().join(", ")
    }

    fn decode(model: &Model, row: CqlRow) -> Result<Row> {
        row.columns.into_iter().enumerate().map(|(field, cell)| from_cql(model, field, cell)).collect()
    }

    /// Streams the rows the plan selects and keeps those the whole filter matches. Stops early
    /// once `limit` rows matched, which callers only pass when the order needs no sorting.
    async fn scan(&self, model: &Model, filter: &Filter, limit: Option<usize>) -> Result<Vec<Row>> {
        if let Some(filters) = split_partition_in(model, filter) {
            return self.scan_each(model, &filters).await;
        }

        let plan = plan(model, filter);
        // CQL cannot send IN on a secondary index, but one indexed lookup per value can.
        if plan.clause.is_empty()
            && let Some(filters) = split_indexed_in(model, filter)
        {
            return self.scan_each(model, &filters).await;
        }

        let cql = format!("SELECT {} FROM {}{}", Self::columns(model), self.table(model), plan.clause);
        let mut stream = self
            .session
            .execute_iter(cql, plan.values)
            .await
            .map_err(backend)?
            .rows_stream::<CqlRow>()
            .map_err(backend)?;

        let mut matching = Vec::new();
        while let Some(row) = stream.next().await {
            let row = Self::decode(model, row.map_err(backend)?)?;
            if !eval::matches(filter, &row) {
                continue;
            }

            matching.push(row);
            if limit.is_some_and(|limit| matching.len() >= limit) {
                break;
            }
        }

        Ok(matching)
    }

    /// The filters must select disjoint rows. Boxed because `scan` calls this.
    async fn scan_each(&self, model: &Model, filters: &[Filter]) -> Result<Vec<Row>> {
        let mut rows = Vec::new();
        for filter in filters {
            rows.extend(Box::pin(self.scan(model, filter, None)).await?);
        }

        Ok(rows)
    }

    async fn get(&self, model: &Model, row: &Row) -> Result<Option<Row>> {
        Ok(self.scan(model, &Filter::key(model.primary_key(), row), Some(1)).await?.pop())
    }

    /// Runs a conditional statement and reports whether it was applied.
    async fn lwt(&self, cql: String, values: Vec<Option<CqlValue>>) -> Result<bool> {
        let result = self.session.execute_unpaged(cql, values).await.map_err(backend)?;
        let rows = result.into_rows_result().map_err(backend)?;
        let first_row = rows.maybe_first_row::<CqlRow>().map_err(backend)?;
        let applied = first_row.and_then(|row| row.columns.into_iter().next().flatten());

        Ok(matches!(applied, Some(CqlValue::Boolean(true))))
    }

    /// Appends the key to `values`, in the order of the returned clause's markers.
    fn key_clause(model: &Model, row: &Row, values: &mut Vec<Option<CqlValue>>) -> String {
        let conditions: Vec<String> = model
            .primary_key()
            .iter()
            .map(|&field| {
                values.push(to_cql(&row[field]));
                format!("{} = ?", quote(&model.fields[field].column))
            })
            .collect();

        conditions.join(" AND ")
    }

    /// Nulls are left out rather than written, so an insert creates no tombstones.
    async fn insert_if_absent(&self, model: &Model, row: &Row) -> Result<bool> {
        let present: Vec<usize> = (0..model.fields.len()).filter(|&field| !row[field].is_null()).collect();
        let columns: Vec<String> = present.iter().map(|&field| quote(&model.fields[field].column)).collect();
        let cql = format!(
            "INSERT INTO {} ({}) VALUES ({}) IF NOT EXISTS",
            self.table(model),
            columns.join(", "),
            vec!["?"; present.len()].join(", ")
        );

        self.lwt(cql, present.iter().map(|&field| to_cql(&row[field])).collect()).await
    }

    /// Writes `changes` over `current` if the record still holds the values arithmetic was
    /// computed from. Returns the new row, or `None` if the record changed or disappeared.
    async fn write_changes(&self, model: &Model, current: &Row, changes: &[Change]) -> Result<Option<Row>> {
        let updated = eval::apply(model, current, changes)?;

        // Values are pushed in the order of the statement's markers: SET, WHERE, then IF.
        let mut values = Vec::new();
        let assignments: Vec<String> = changes
            .iter()
            .map(|change| {
                values.push(to_cql(&updated[change.field()]));
                format!("{} = ?", quote(&model.fields[change.field()].column))
            })
            .collect();
        let key = Self::key_clause(model, current, &mut values);

        let mut conditions: Vec<String> = Vec::new();
        for change in changes.iter().filter(|change| change.is_arith()) {
            let field = change.field();
            let column = quote(&model.fields[field].column);
            if conditions.iter().any(|condition| condition.starts_with(&column)) {
                continue;
            }

            values.push(to_cql(&current[field]));
            // A default read from an unset column is stored as null, which `= ?` never matches.
            conditions.push(if may_be_unset(model, field, &current[field]) {
                format!("{column} IN (?, null)")
            } else {
                format!("{column} = ?")
            });
        }
        let condition = if conditions.is_empty() { "EXISTS".to_owned() } else { conditions.join(" AND ") };

        let cql = format!("UPDATE {} SET {} WHERE {key} IF {condition}", self.table(model), assignments.join(", "));
        Ok(self.lwt(cql, values).await?.then_some(updated))
    }

    async fn update_one(&self, model: &Model, mut current: Row, changes: &[Change]) -> Result<Option<Row>> {
        for _ in 0..CAS_ATTEMPTS {
            if let Some(updated) = self.write_changes(model, &current, changes).await? {
                return Ok(Some(updated));
            }

            let Some(fresh) = self.get(model, &current).await? else { return Ok(None) };
            current = fresh;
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
        rows.rows::<(String,)>().map_err(backend)?.map(|row| row.map(|(name,)| name).map_err(backend)).collect()
    }

    async fn ddl(&self, cql: String) -> Result<()> {
        self.session.get_session().query_unpaged(cql, ()).await.map_err(backend)?;
        Ok(())
    }

    async fn create_keyspace(&self) -> Result<()> {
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

        Ok(())
    }

    async fn create_table(&self, model: &Model) -> Result<()> {
        let definitions: Vec<String> =
            model.fields.iter().map(|field| format!("{} {}", quote(&field.column), cql_type(field.kind))).collect();

        let quoted = |fields: &[usize]| -> Vec<String> {
            fields.iter().map(|&field| quote(&model.fields[field].column)).collect()
        };
        let mut primary_key = format!("({})", quoted(&model.partition).join(", "));
        for column in quoted(&model.primary_key()[model.partition.len()..]) {
            primary_key.push_str(", ");
            primary_key.push_str(&column);
        }

        self.ddl(format!(
            "CREATE TABLE IF NOT EXISTS {} ({}, PRIMARY KEY ({primary_key}))",
            self.table(model),
            definitions.join(", ")
        ))
        .await
    }

    async fn add_missing_columns(&self, model: &Model, existing: &[String], changes: &mut Vec<String>) -> Result<()> {
        for (field, default) in model.fields.iter().zip(&model.defaults) {
            if existing.contains(&field.column) {
                continue;
            }

            if !field.nullable && default.is_none() {
                return Err(DbError::schema(format!(
                    "{}.{} is new and required: give it a default or make it optional so existing rows can be read",
                    model.name, field.name
                )));
            }

            self.ddl(format!(
                "ALTER TABLE {} ADD {} {}",
                self.table(model),
                quote(&field.column),
                cql_type(field.kind)
            ))
            .await?;
            changes.push(format!("added column {}.{}", model.table, field.column));
        }

        Ok(())
    }

    async fn add_missing_indexes(&self, model: &Model, changes: &mut Vec<String>) -> Result<()> {
        let existing = self
            .names(
                "SELECT index_name FROM system_schema.indexes WHERE keyspace_name = ? AND table_name = ?",
                &model.table,
            )
            .await?;

        for index in &model.indexes {
            let name = model.index_name(index, "idx");
            if existing.contains(&name) {
                continue;
            }

            let column = quote(&model.fields[index[0]].column);
            self.ddl(format!("CREATE INDEX IF NOT EXISTS {} ON {} ({column})", quote(&name), self.table(model)))
                .await?;
            changes.push(format!("created index {name}"));
        }

        Ok(())
    }
}

#[async_trait]
impl Executor for ScyllaStore {
    async fn find(&self, model: &Model, find: &Find) -> Result<Vec<Row>> {
        let find = &Find { filter: Self::filter(model, &find.filter).into_owned(), ..find.clone() };
        let in_order = find.order.is_empty() && plan(model, &find.filter).single_partition;
        let limit =
            find.take.filter(|_| in_order).and_then(|take| usize::try_from(take.saturating_add(find.skip)).ok());

        let rows = self.scan(model, &find.filter, limit).await?;
        Ok(eval::page(model, find, rows))
    }

    async fn count(&self, model: &Model, filter: &Filter) -> Result<u64> {
        let filter = &*Self::filter(model, filter);
        let plan = plan(model, filter);
        if !plan.exact || split_partition_in(model, filter).is_some() {
            return Ok(self.scan(model, filter, None).await?.len() as u64);
        }

        let cql = format!("SELECT COUNT(*) FROM {}{}", self.table(model), plan.clause);
        let result = self.session.execute_unpaged(cql, plan.values).await.map_err(backend)?;
        let (count,) = result.into_rows_result().map_err(backend)?.single_row::<(i64,)>().map_err(backend)?;

        Ok(u64::try_from(count).unwrap_or(0))
    }

    /// Without `skip_duplicates`, keys are checked up front so a batch with a duplicate writes
    /// nothing; a key created concurrently after the check still fails that one row.
    async fn insert(&self, model: &Model, rows: Vec<Row>, skip_duplicates: bool) -> Result<Vec<Row>> {
        let rows: Vec<Row> = if has_timestamps(model) { rows.iter().map(row_millis).collect() } else { rows };
        let violation =
            || DbError::UniqueViolation { model: model.name.clone(), fields: model.names(model.primary_key()) };

        if !skip_duplicates && rows.len() > 1 {
            let mut seen = HashSet::new();
            for row in &rows {
                let key = KeyPart::key(row, model.primary_key());
                if !seen.insert(key) || self.get(model, row).await?.is_some() {
                    return Err(violation());
                }
            }
        }

        let mut inserted = Vec::with_capacity(rows.len());
        for row in rows {
            if self.insert_if_absent(model, &row).await? {
                inserted.push(row);
            } else if !skip_duplicates {
                return Err(violation());
            }
        }

        Ok(inserted)
    }

    async fn update(&self, model: &Model, filter: &Filter, changes: &[Change], output: Output) -> Result<Affected> {
        let filter = &*Self::filter(model, filter);
        let changes = &*Self::changes(model, changes);

        let mut affected = Affected::default();
        for row in self.scan(model, filter, None).await? {
            let Some(updated) = self.update_one(model, row, changes).await? else { continue };

            affected.count += 1;
            if output == Output::Rows {
                affected.rows.push(updated);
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
            if !self.lwt(format!("DELETE FROM {} WHERE {key} IF EXISTS", self.table(model)), values).await? {
                continue;
            }

            affected.count += 1;
            if output == Output::Rows {
                affected.rows.push(row);
            }
        }

        Ok(affected)
    }

    async fn upsert(&self, model: &Model, _key: usize, create: Row, changes: &[Change]) -> Result<Row> {
        let create = if has_timestamps(model) { row_millis(&create) } else { create };
        let changes = &*Self::changes(model, changes);
        for _ in 0..CAS_ATTEMPTS {
            let Some(current) = self.get(model, &create).await? else {
                if self.insert_if_absent(model, &create).await? {
                    return Ok(create);
                }
                continue;
            };

            if changes.is_empty() {
                return Ok(current);
            }
            if let Some(updated) = self.write_changes(model, &current, changes).await? {
                return Ok(updated);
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
            self.create_keyspace().await?;
            changes.push(format!("created keyspace {}", self.keyspace));
        }

        for model in &schema.models {
            let existing_columns = self
                .names(
                    "SELECT column_name FROM system_schema.columns WHERE keyspace_name = ? AND table_name = ?",
                    &model.table,
                )
                .await?;
            if existing_columns.is_empty() {
                self.create_table(model).await?;
                changes.push(format!("created table {}", model.table));
            } else {
                self.add_missing_columns(model, &existing_columns, &mut changes).await?;
            }

            self.add_missing_indexes(model, &mut changes).await?;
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

    #[test]
    fn parses_multi_host_urls() {
        let target =
            parse_url("scylla://bot:p%40ss@10.0.0.1,10.0.0.2:19042/luna?tls=true&replication_factor=3").unwrap();
        assert_eq!(target.hosts, vec!["10.0.0.1:9042", "10.0.0.2:19042"]);
        assert_eq!(target.user, Some(("bot".into(), "p@ss".into())));
        assert_eq!((target.keyspace.as_str(), target.tls, target.replication_factor), ("luna", true, 3));

        assert!(parse_url("scylla://host/bad-name").is_err());
        assert!(parse_url("scylla://host/ks?nope=1").is_err());
    }
}
