//! `memory://` and `json://path`: every table lives in memory, and the JSON backend writes
//! the whole file after each committed change.
//!
//! Transactions work on copy-on-write snapshots of the tables they touch. Commit fails with
//! `DbError::Conflict` if another write changed one of those tables in the meantime.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use parking_lot::{Mutex, RwLock};
use serde_json::{Map, Value as Json};

use crate::client::encode;
use crate::error::{DbError, Result};
use crate::eval;
use crate::query::{Change, Filter, Find};
use crate::schema::{Model, Schema};
use crate::store::{Affected, Executor, Output, Store, Transaction};
use crate::value::{KeyPart, Row, Value};

type Key = Vec<KeyPart>;

const FORMAT: &str = "luna.database";
const FORMAT_VERSION: u64 = 1;

#[derive(Debug, Clone, Default)]
struct Table {
    rows: BTreeMap<Key, Row>,
    /// One map per unique constraint after the primary key, from its values to the row's key.
    unique: Vec<HashMap<Key, Key>>,
    next_id: i64,
    version: u64,
}

impl Table {
    fn new(model: &Model) -> Self {
        Self { unique: vec![HashMap::new(); model.keys.len() - 1], next_id: 1, ..Self::default() }
    }

    fn pk(model: &Model, row: &Row) -> Result<Key> {
        KeyPart::key(row, model.primary_key())
            .ok_or_else(|| DbError::query(format!("{}: the primary key cannot be None", model.name)))
    }

    fn violation(model: &Model, key: usize) -> DbError {
        DbError::UniqueViolation { model: model.name.clone(), fields: model.names(&model.keys[key]) }
    }

    /// Rows the filter can match, narrowed by a primary or unique key when it pins one down.
    fn candidates<'a>(&'a self, model: &Model, filter: &Filter) -> Vec<&'a Row> {
        let eq = filter.equalities();
        for (k, fields) in model.keys.iter().enumerate() {
            let values: Option<Key> =
                fields.iter().map(|f| eq.iter().find(|(e, _)| e == f).and_then(|(_, v)| KeyPart::of(v))).collect();
            if let Some(values) = values {
                let pk = if k == 0 { Some(&values) } else { self.unique[k - 1].get(&values) };
                return pk.and_then(|pk| self.rows.get(pk)).filter(|r| eval::matches(filter, r)).into_iter().collect();
            }
        }
        self.rows.values().filter(|r| eval::matches(filter, r)).collect()
    }

    fn matching_keys(&self, model: &Model, filter: &Filter) -> Result<Vec<Key>> {
        self.candidates(model, filter).into_iter().map(|r| Self::pk(model, r)).collect()
    }

    /// All-or-nothing unless `skip_duplicates`, in which case conflicting rows are left out.
    fn insert(&mut self, model: &Model, rows: Vec<Row>, skip_duplicates: bool) -> Result<Vec<Row>> {
        let auto = model.auto_field();
        let mut next_id = self.next_id;
        let mut seen: Vec<HashSet<Key>> = vec![HashSet::new(); model.keys.len()];
        let mut accepted = Vec::with_capacity(rows.len());
        'rows: for mut row in rows {
            if let Some(a) = auto {
                if row[a].is_null() {
                    row[a] = Value::Int(next_id);
                }
                if let Value::Int(id) = row[a] {
                    next_id = next_id.max(id.saturating_add(1));
                }
            }
            for (k, fields) in model.keys.iter().enumerate() {
                let Some(values) = KeyPart::key(&row, fields) else { continue };
                let taken =
                    if k == 0 { self.rows.contains_key(&values) } else { self.unique[k - 1].contains_key(&values) };
                if taken || !seen[k].insert(values) {
                    if skip_duplicates {
                        continue 'rows;
                    }
                    return Err(Self::violation(model, k));
                }
            }
            accepted.push(row);
        }
        self.next_id = next_id;
        for row in &accepted {
            let pk = Self::pk(model, row)?;
            for (k, fields) in model.keys.iter().enumerate().skip(1) {
                if let Some(values) = KeyPart::key(row, fields) {
                    self.unique[k - 1].insert(values, pk.clone());
                }
            }
            self.rows.insert(pk, row.clone());
        }
        Ok(accepted)
    }

    /// Replaces the rows at `keys` with `new`. Unique keys are checked before anything changes.
    fn replace(&mut self, model: &Model, keys: &[Key], new: &[Row]) -> Result<()> {
        let updating: HashSet<&Key> = keys.iter().collect();
        for (k, fields) in model.keys.iter().enumerate().skip(1) {
            let mut seen = HashSet::new();
            for row in new {
                let Some(values) = KeyPart::key(row, fields) else { continue };
                let held_elsewhere = self.unique[k - 1].get(&values).is_some_and(|owner| !updating.contains(owner));
                if held_elsewhere || !seen.insert(values) {
                    return Err(Self::violation(model, k));
                }
            }
        }
        for pk in keys {
            if let Some(old) = self.rows.get(pk) {
                for (k, fields) in model.keys.iter().enumerate().skip(1) {
                    if let Some(values) = KeyPart::key(old, fields) {
                        self.unique[k - 1].remove(&values);
                    }
                }
            }
        }
        for (pk, row) in keys.iter().zip(new) {
            for (k, fields) in model.keys.iter().enumerate().skip(1) {
                if let Some(values) = KeyPart::key(row, fields) {
                    self.unique[k - 1].insert(values, pk.clone());
                }
            }
            self.rows.insert(pk.clone(), row.clone());
        }
        Ok(())
    }

    fn update(&mut self, model: &Model, filter: &Filter, changes: &[Change], output: Output) -> Result<Affected> {
        let keys = self.matching_keys(model, filter)?;
        let new = keys.iter().map(|k| eval::apply(model, &self.rows[k], changes)).collect::<Result<Vec<_>>>()?;
        self.replace(model, &keys, &new)?;
        Ok(Affected { count: keys.len() as u64, rows: if output == Output::Rows { new } else { Vec::new() } })
    }

    fn delete(&mut self, model: &Model, filter: &Filter, output: Output) -> Result<Affected> {
        let keys = self.matching_keys(model, filter)?;
        let mut rows = Vec::new();
        for pk in &keys {
            if let Some(old) = self.rows.remove(pk) {
                for (k, fields) in model.keys.iter().enumerate().skip(1) {
                    if let Some(values) = KeyPart::key(&old, fields) {
                        self.unique[k - 1].remove(&values);
                    }
                }
                if output == Output::Rows {
                    rows.push(old);
                }
            }
        }
        Ok(Affected { count: keys.len() as u64, rows })
    }

    fn upsert(&mut self, model: &Model, key: usize, create: Row, changes: &[Change]) -> Result<Row> {
        let filter = Filter::key(&model.keys[key], &create);
        if let Some(pk) = self.matching_keys(model, &filter)?.pop() {
            let row = eval::apply(model, &self.rows[&pk], changes)?;
            self.replace(model, std::slice::from_ref(&pk), std::slice::from_ref(&row))?;
            return Ok(row);
        }
        self.insert(model, vec![create], false)?
            .pop()
            .ok_or_else(|| DbError::Backend("the insert returned no record".into()))
    }

    fn find(&self, model: &Model, find: &Find) -> Vec<Row> {
        eval::page(model, find, self.candidates(model, &find.filter).into_iter().cloned().collect())
    }
}

#[derive(Debug, Default)]
struct State {
    tables: HashMap<String, Arc<Table>>,
    /// Tables in the file that no registered model uses, written back untouched.
    foreign: Map<String, Json>,
    version: u64,
}

impl State {
    fn table(&self, model: &Model) -> Arc<Table> {
        self.tables.get(&model.name).cloned().unwrap_or_else(|| Arc::new(Table::new(model)))
    }
}

#[derive(Debug)]
struct JsonFile {
    path: PathBuf,
    /// Held while writing, with the state version that is on disk.
    written: tokio::sync::Mutex<u64>,
}

#[derive(Debug)]
struct Shared {
    state: RwLock<State>,
    schema: Arc<Schema>,
    file: Option<JsonFile>,
}

impl Shared {
    fn write<R>(&self, model: &Model, f: impl FnOnce(&mut Table) -> Result<R>) -> Result<R> {
        let mut state = self.state.write();
        // Taken out of the map so `make_mut` only copies when a transaction holds a snapshot.
        // Table methods validate before they mutate, so an error leaves the table as it was.
        let mut table = state.tables.remove(&model.name).unwrap_or_else(|| Arc::new(Table::new(model)));
        let t = Arc::make_mut(&mut table);
        let out = f(t);
        if out.is_ok() {
            t.version += 1;
            state.version += 1;
        }
        state.tables.insert(model.name.clone(), table);
        out
    }

    /// Writes the latest state if it is newer than the file. Concurrent callers coalesce: the
    /// one holding the lock writes everything the others committed.
    async fn flush(&self) -> Result<()> {
        let Some(file) = &self.file else { return Ok(()) };
        let mut written = file.written.lock().await;
        let (version, tables, foreign) = {
            let s = self.state.read();
            (s.version, s.tables.clone(), s.foreign.clone())
        };
        if version <= *written {
            return Ok(());
        }
        let schema = Arc::clone(&self.schema);
        let path = file.path.clone();
        tokio::task::spawn_blocking(move || write_file(&path, &schema, &tables, foreign))
            .await
            .map_err(|e| DbError::Backend(e.to_string()))??;
        *written = version;
        Ok(())
    }
}

#[derive(Debug)]
pub struct MemoryStore {
    shared: Arc<Shared>,
}

impl MemoryStore {
    pub fn new(schema: Arc<Schema>) -> Self {
        Self { shared: Arc::new(Shared { state: RwLock::new(State::default()), schema, file: None }) }
    }

    pub async fn open(path: PathBuf, schema: Arc<Schema>) -> Result<Self> {
        let load_path = path.clone();
        let load_schema = Arc::clone(&schema);
        let state = tokio::task::spawn_blocking(move || read_file(&load_path, &load_schema))
            .await
            .map_err(|e| DbError::Backend(e.to_string()))??;
        let file = JsonFile { path, written: tokio::sync::Mutex::new(0) };
        Ok(Self { shared: Arc::new(Shared { state: RwLock::new(state), schema, file: Some(file) }) })
    }

    async fn write<R>(&self, model: &Model, f: impl FnOnce(&mut Table) -> Result<R>) -> Result<R> {
        let out = self.shared.write(model, f)?;
        self.shared.flush().await?;
        Ok(out)
    }

    fn read<R>(&self, model: &Model, f: impl FnOnce(&Table) -> R) -> R {
        let table = self.shared.state.read().table(model);
        f(&table)
    }
}

#[async_trait]
impl Executor for MemoryStore {
    async fn find(&self, model: &Model, find: &Find) -> Result<Vec<Row>> {
        Ok(self.read(model, |t| t.find(model, find)))
    }

    async fn count(&self, model: &Model, filter: &Filter) -> Result<u64> {
        Ok(self.read(model, |t| t.candidates(model, filter).len() as u64))
    }

    async fn insert(&self, model: &Model, rows: Vec<Row>, skip_duplicates: bool) -> Result<Vec<Row>> {
        self.write(model, |t| t.insert(model, rows, skip_duplicates)).await
    }

    async fn update(&self, model: &Model, filter: &Filter, changes: &[Change], output: Output) -> Result<Affected> {
        self.write(model, |t| t.update(model, filter, changes, output)).await
    }

    async fn delete(&self, model: &Model, filter: &Filter, output: Output) -> Result<Affected> {
        self.write(model, |t| t.delete(model, filter, output)).await
    }

    async fn upsert(&self, model: &Model, key: usize, create: Row, changes: &[Change]) -> Result<Row> {
        self.write(model, |t| t.upsert(model, key, create, changes)).await
    }
}

#[async_trait]
impl Store for MemoryStore {
    fn backend(&self) -> &'static str {
        if self.shared.file.is_some() { "json" } else { "memory" }
    }

    async fn push(&self, _schema: &Schema) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    async fn begin(&self) -> Result<Box<dyn Transaction>> {
        Ok(Box::new(MemoryTransaction {
            shared: Arc::clone(&self.shared),
            state: Mutex::new(Some(TxState::default())),
        }))
    }

    async fn close(&self) {
        if let Err(e) = self.shared.flush().await {
            tracing::error!(error = %e, "could not write the JSON database on close");
        }
    }
}

#[derive(Debug, Default)]
struct TxState {
    /// Each table this transaction read or wrote, with the version it started from.
    tables: HashMap<String, (u64, Arc<Table>)>,
    written: HashSet<String>,
}

#[derive(Debug)]
struct MemoryTransaction {
    shared: Arc<Shared>,
    state: Mutex<Option<TxState>>,
}

impl MemoryTransaction {
    fn with<R>(&self, model: &Model, write: bool, f: impl FnOnce(&mut Table) -> Result<R>) -> Result<R> {
        let mut guard = self.state.lock();
        let tx = guard.as_mut().ok_or(DbError::TransactionClosed)?;
        let (_, table) = tx.tables.entry(model.name.clone()).or_insert_with(|| {
            let table = self.shared.state.read().table(model);
            (table.version, table)
        });
        if write {
            tx.written.insert(model.name.clone());
        }
        f(Arc::make_mut(table))
    }

    fn take(&self) -> Result<TxState> {
        self.state.lock().take().ok_or(DbError::TransactionClosed)
    }
}

#[async_trait]
impl Executor for MemoryTransaction {
    async fn find(&self, model: &Model, find: &Find) -> Result<Vec<Row>> {
        self.with(model, false, |t| Ok(t.find(model, find)))
    }

    async fn count(&self, model: &Model, filter: &Filter) -> Result<u64> {
        self.with(model, false, |t| Ok(t.candidates(model, filter).len() as u64))
    }

    async fn insert(&self, model: &Model, rows: Vec<Row>, skip_duplicates: bool) -> Result<Vec<Row>> {
        self.with(model, true, |t| t.insert(model, rows, skip_duplicates))
    }

    async fn update(&self, model: &Model, filter: &Filter, changes: &[Change], output: Output) -> Result<Affected> {
        self.with(model, true, |t| t.update(model, filter, changes, output))
    }

    async fn delete(&self, model: &Model, filter: &Filter, output: Output) -> Result<Affected> {
        self.with(model, true, |t| t.delete(model, filter, output))
    }

    async fn upsert(&self, model: &Model, key: usize, create: Row, changes: &[Change]) -> Result<Row> {
        self.with(model, true, |t| t.upsert(model, key, create, changes))
    }
}

#[async_trait]
impl Transaction for MemoryTransaction {
    async fn commit(&self) -> Result<()> {
        let tx = self.take()?;
        if tx.written.is_empty() {
            return Ok(());
        }
        {
            let mut state = self.shared.state.write();
            for (name, (base, _)) in &tx.tables {
                let current = state.tables.get(name).map_or(0, |t| t.version);
                if current != *base {
                    return Err(DbError::Conflict(format!(
                        "{name} was changed by another write during the transaction"
                    )));
                }
            }
            for (name, (base, mut table)) in tx.tables {
                if tx.written.contains(&name) {
                    Arc::make_mut(&mut table).version = base + 1;
                    state.tables.insert(name, table);
                }
            }
            state.version += 1;
        }
        self.shared.flush().await
    }

    async fn rollback(&self) -> Result<()> {
        self.take().map(drop)
    }
}

fn read_file(path: &Path, schema: &Schema) -> Result<State> {
    let mut state = State::default();
    let bytes = match std::fs::read(path) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(state),
        Err(e) => return Err(DbError::Connect(format!("could not read {}: {e}", path.display()))),
    };
    let bad = |msg: String| DbError::Connect(format!("{} is not a Luna JSON database: {msg}", path.display()));
    let mut doc: Map<String, Json> = serde_json::from_slice(&bytes).map_err(|e| bad(e.to_string()))?;
    if doc.get("format").and_then(Json::as_str) != Some(FORMAT) {
        return Err(bad("missing \"format\": \"luna.database\"".into()));
    }
    match doc.get("version").and_then(Json::as_u64) {
        Some(FORMAT_VERSION) => {}
        other => return Err(bad(format!("unsupported version {other:?}"))),
    }
    let Some(Json::Object(mut tables)) = doc.remove("tables") else {
        return Err(bad("missing \"tables\"".into()));
    };
    for model in &schema.models {
        let Some(stored) = tables.remove(&model.table) else { continue };
        let next_id = stored.get("next_id").and_then(Json::as_i64).unwrap_or(1);
        let Some(Json::Array(rows)) = stored.get("rows") else {
            return Err(bad(format!("table {} has no rows list", model.table)));
        };
        let rows = rows.iter().map(|r| load_row(model, r)).collect::<Result<Vec<_>>>()?;
        let mut table = Table::new(model);
        table.insert(model, rows, false).map_err(|e| match e {
            // A unique key added to the model after the rows were written; the SQL backends
            // refuse the same change in push().
            DbError::UniqueViolation { fields, .. } => DbError::schema(format!(
                "{}: existing rows already break the unique constraint on ({})",
                model.table,
                fields.join(", ")
            )),
            other => bad(format!("table {}: {other}", model.table)),
        })?;
        table.next_id = table.next_id.max(next_id);
        state.tables.insert(model.name.clone(), Arc::new(table));
    }
    state.foreign = tables;
    Ok(state)
}

/// Columns added to the model since the row was written take the field's default.
fn load_row(model: &Model, json: &Json) -> Result<Row> {
    let Json::Object(map) = json else {
        return Err(DbError::Connect(format!("table {}: a row is not an object", model.table)));
    };
    model
        .fields
        .iter()
        .enumerate()
        .map(|(i, f)| match map.get(&f.column) {
            Some(v) => Value::from_json(f, v),
            None if f.nullable => Ok(Value::Null),
            None => model.defaults[i].clone().ok_or_else(|| {
                DbError::Schema(format!("table {}: rows have no {} and the field has no default", model.table, f.name))
            }),
        })
        .collect()
}

fn write_file(
    path: &Path,
    schema: &Schema,
    tables: &HashMap<String, Arc<Table>>,
    mut out: Map<String, Json>,
) -> Result<()> {
    for model in &schema.models {
        let Some(table) = tables.get(&model.name) else { continue };
        let rows: Vec<Json> = table.rows.values().map(|r| encode(model, r)).collect();
        let mut stored = Map::new();
        if model.auto_field().is_some() {
            stored.insert("next_id".into(), Json::from(table.next_id));
        }
        stored.insert("rows".into(), Json::Array(rows));
        out.insert(model.table.clone(), Json::Object(stored));
    }
    let mut doc = Map::new();
    doc.insert("format".into(), Json::from(FORMAT));
    doc.insert("version".into(), Json::from(FORMAT_VERSION));
    doc.insert("tables".into(), Json::Object(out));
    let bytes = serde_json::to_vec_pretty(&Json::Object(doc)).map_err(|e| DbError::Backend(e.to_string()))?;
    let io = |e: std::io::Error| DbError::Backend(format!("could not write {}: {e}", path.display()));
    if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
        std::fs::create_dir_all(dir).map_err(io)?;
    }
    // Write beside the target and rename over it, so a crash never leaves half a file.
    let tmp = path.with_extension("json.tmp");
    {
        use std::io::Write as _;
        let mut f = std::fs::File::create(&tmp).map_err(io)?;
        f.write_all(&bytes).map_err(io)?;
        f.sync_all().map_err(io)?;
    }
    std::fs::rename(&tmp, path).map_err(io)
}
