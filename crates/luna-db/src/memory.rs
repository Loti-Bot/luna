//! `memory://` and `json://path`: every table lives in memory, and the JSON backend rewrites its
//! file after each committed change.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Write as _;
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
type UniqueIndex = HashMap<Key, Key>;

const FORMAT: &str = "luna.database";
const FORMAT_VERSION: u64 = 1;

#[derive(Debug, Clone, Default)]
struct Table {
    rows: BTreeMap<Key, Row>,
    /// One map per unique constraint after the primary key, from its values to the row's key.
    unique: Vec<UniqueIndex>,
    next_id: i64,
    version: u64,
}

impl Table {
    fn new(model: &Model) -> Self {
        Self { unique: vec![HashMap::new(); model.keys.len() - 1], next_id: 1, ..Self::default() }
    }

    fn primary_key(model: &Model, row: &Row) -> Result<Key> {
        KeyPart::key(row, model.primary_key())
            .ok_or_else(|| DbError::query(format!("{}: the primary key cannot be None", model.name)))
    }

    fn violation(model: &Model, key_index: usize) -> DbError {
        DbError::UniqueViolation { model: model.name.clone(), fields: model.names(&model.keys[key_index]) }
    }

    /// The rows the filter matches, looked up by key when it pins one down.
    fn matching_rows<'a>(&'a self, model: &Model, filter: &Filter) -> Vec<&'a Row> {
        let equalities = filter.equalities();
        let fixed_part = |field: &usize| {
            let (_, value) = equalities.iter().find(|(fixed, _)| fixed == field)?;
            KeyPart::of(value)
        };

        for (key_index, fields) in model.keys.iter().enumerate() {
            let Some(key) = fields.iter().map(fixed_part).collect::<Option<Key>>() else { continue };

            let primary_key = if key_index == 0 { Some(&key) } else { self.unique[key_index - 1].get(&key) };
            return primary_key
                .and_then(|primary_key| self.rows.get(primary_key))
                .filter(|row| eval::matches(filter, row))
                .into_iter()
                .collect();
        }

        self.rows.values().filter(|row| eval::matches(filter, row)).collect()
    }

    fn matching_keys(&self, model: &Model, filter: &Filter) -> Result<Vec<Key>> {
        self.matching_rows(model, filter).into_iter().map(|row| Self::primary_key(model, row)).collect()
    }

    /// All-or-nothing unless `skip_duplicates`, in which case conflicting rows are left out.
    fn insert(&mut self, model: &Model, rows: Vec<Row>, skip_duplicates: bool) -> Result<Vec<Row>> {
        let auto_field = model.auto_field();
        let mut next_id = self.next_id;
        let mut claimed: Vec<HashSet<Key>> = vec![HashSet::new(); model.keys.len()];
        let mut accepted = Vec::with_capacity(rows.len());

        for mut row in rows {
            if let Some(field) = auto_field {
                if row[field].is_null() {
                    row[field] = Value::Int(next_id);
                }
                if let Value::Int(id) = row[field] {
                    next_id = next_id.max(id.saturating_add(1));
                }
            }

            match self.claim_keys(model, &row, &mut claimed) {
                None => accepted.push(row),
                Some(_) if skip_duplicates => {}
                Some(taken_key) => return Err(Self::violation(model, taken_key)),
            }
        }

        self.next_id = next_id;
        for row in &accepted {
            let primary_key = Self::primary_key(model, row)?;
            add_to_unique(&mut self.unique, model, row, &primary_key);
            self.rows.insert(primary_key, row.clone());
        }

        Ok(accepted)
    }

    /// Reserves the row's keys in `claimed`, or returns the index of the first one that a stored
    /// row or an earlier row of the batch already holds.
    fn claim_keys(&self, model: &Model, row: &Row, claimed: &mut [HashSet<Key>]) -> Option<usize> {
        for (key_index, fields) in model.keys.iter().enumerate() {
            let Some(key) = KeyPart::key(row, fields) else { continue };

            let is_stored = if key_index == 0 {
                self.rows.contains_key(&key)
            } else {
                self.unique[key_index - 1].contains_key(&key)
            };
            if is_stored || !claimed[key_index].insert(key) {
                return Some(key_index);
            }
        }

        None
    }

    /// Unique keys are checked before anything changes.
    fn replace(&mut self, model: &Model, primary_keys: &[Key], new_rows: &[Row]) -> Result<()> {
        let updating: HashSet<&Key> = primary_keys.iter().collect();
        for (key_index, fields) in model.keys.iter().enumerate().skip(1) {
            let mut claimed = HashSet::new();
            for row in new_rows {
                let Some(key) = KeyPart::key(row, fields) else { continue };

                let is_held_elsewhere =
                    self.unique[key_index - 1].get(&key).is_some_and(|owner| !updating.contains(owner));
                if is_held_elsewhere || !claimed.insert(key) {
                    return Err(Self::violation(model, key_index));
                }
            }
        }

        // Every old key goes before any new one is added, since rows may trade keys.
        for old_row in primary_keys.iter().filter_map(|primary_key| self.rows.get(primary_key)) {
            remove_from_unique(&mut self.unique, model, old_row);
        }

        for (primary_key, row) in primary_keys.iter().zip(new_rows) {
            add_to_unique(&mut self.unique, model, row, primary_key);
            self.rows.insert(primary_key.clone(), row.clone());
        }

        Ok(())
    }

    fn update(&mut self, model: &Model, filter: &Filter, changes: &[Change], output: Output) -> Result<Affected> {
        let primary_keys = self.matching_keys(model, filter)?;
        let new_rows = primary_keys
            .iter()
            .map(|primary_key| eval::apply(model, &self.rows[primary_key], changes))
            .collect::<Result<Vec<_>>>()?;
        self.replace(model, &primary_keys, &new_rows)?;

        let rows = if output == Output::Rows { new_rows } else { Vec::new() };
        Ok(Affected { count: primary_keys.len() as u64, rows })
    }

    fn delete(&mut self, model: &Model, filter: &Filter, output: Output) -> Result<Affected> {
        let primary_keys = self.matching_keys(model, filter)?;
        let mut deleted = Vec::new();

        for primary_key in &primary_keys {
            let Some(row) = self.rows.remove(primary_key) else { continue };

            remove_from_unique(&mut self.unique, model, &row);
            if output == Output::Rows {
                deleted.push(row);
            }
        }

        Ok(Affected { count: primary_keys.len() as u64, rows: deleted })
    }

    fn upsert(&mut self, model: &Model, key_index: usize, create: Row, changes: &[Change]) -> Result<Row> {
        let filter = Filter::key(&model.keys[key_index], &create);
        if let Some(primary_key) = self.matching_keys(model, &filter)?.pop() {
            let row = eval::apply(model, &self.rows[&primary_key], changes)?;
            self.replace(model, std::slice::from_ref(&primary_key), std::slice::from_ref(&row))?;
            return Ok(row);
        }

        self.insert(model, vec![create], false)?
            .pop()
            .ok_or_else(|| DbError::Backend("the insert returned no record".into()))
    }

    fn find(&self, model: &Model, find: &Find) -> Vec<Row> {
        eval::page(model, find, self.matching_rows(model, &find.filter).into_iter().cloned().collect())
    }
}

fn add_to_unique(unique: &mut [UniqueIndex], model: &Model, row: &Row, primary_key: &Key) {
    for (fields, index) in model.keys[1..].iter().zip(unique) {
        if let Some(key) = KeyPart::key(row, fields) {
            index.insert(key, primary_key.clone());
        }
    }
}

fn remove_from_unique(unique: &mut [UniqueIndex], model: &Model, row: &Row) {
    for (fields, index) in model.keys[1..].iter().zip(unique) {
        if let Some(key) = KeyPart::key(row, fields) {
            index.remove(&key);
        }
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
    /// The state version on disk; locked for as long as a write takes.
    written_version: tokio::sync::Mutex<u64>,
}

#[derive(Debug)]
struct Shared {
    state: RwLock<State>,
    schema: Arc<Schema>,
    file: Option<JsonFile>,
}

impl Shared {
    fn write<R>(&self, model: &Model, operation: impl FnOnce(&mut Table) -> Result<R>) -> Result<R> {
        let mut state = self.state.write();

        // Taken out of the map so `make_mut` only copies when a transaction holds a snapshot.
        // Table methods validate before they mutate, so an error leaves the table as it was.
        let mut shared_table = state.tables.remove(&model.name).unwrap_or_else(|| Arc::new(Table::new(model)));
        let table = Arc::make_mut(&mut shared_table);
        let result = operation(table);

        if result.is_ok() {
            table.version += 1;
            state.version += 1;
        }
        state.tables.insert(model.name.clone(), shared_table);

        result
    }

    /// Puts a transaction's tables in place, unless another write changed one it used.
    fn publish(&self, transaction: TxState) -> Result<()> {
        let mut state = self.state.write();

        for (name, (base_version, _)) in &transaction.tables {
            let current_version = state.tables.get(name).map_or(0, |table| table.version);
            if current_version != *base_version {
                return Err(DbError::Conflict(format!("{name} was changed by another write during the transaction")));
            }
        }

        for (name, (base_version, mut table)) in transaction.tables {
            if transaction.written.contains(&name) {
                Arc::make_mut(&mut table).version = base_version + 1;
                state.tables.insert(name, table);
            }
        }
        state.version += 1;

        Ok(())
    }

    /// Writes the latest state if it is newer than the file. Concurrent callers coalesce: the
    /// one holding the lock writes everything the others committed.
    async fn flush(&self) -> Result<()> {
        let Some(file) = &self.file else { return Ok(()) };

        let mut written_version = file.written_version.lock().await;
        let (version, tables, foreign) = {
            let state = self.state.read();
            (state.version, state.tables.clone(), state.foreign.clone())
        };
        if version <= *written_version {
            return Ok(());
        }

        let schema = Arc::clone(&self.schema);
        let path = file.path.clone();
        tokio::task::spawn_blocking(move || write_file(&path, &schema, &tables, foreign))
            .await
            .map_err(|error| DbError::Backend(error.to_string()))??;
        *written_version = version;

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
            .map_err(|error| DbError::Backend(error.to_string()))??;

        let file = JsonFile { path, written_version: tokio::sync::Mutex::new(0) };
        Ok(Self { shared: Arc::new(Shared { state: RwLock::new(state), schema, file: Some(file) }) })
    }

    async fn write<R>(&self, model: &Model, operation: impl FnOnce(&mut Table) -> Result<R>) -> Result<R> {
        let output = self.shared.write(model, operation)?;
        self.shared.flush().await?;

        Ok(output)
    }

    fn read<R>(&self, model: &Model, operation: impl FnOnce(&Table) -> R) -> R {
        let table = self.shared.state.read().table(model);
        operation(&table)
    }
}

#[async_trait]
impl Executor for MemoryStore {
    async fn find(&self, model: &Model, find: &Find) -> Result<Vec<Row>> {
        Ok(self.read(model, |table| table.find(model, find)))
    }

    async fn count(&self, model: &Model, filter: &Filter) -> Result<u64> {
        Ok(self.read(model, |table| table.matching_rows(model, filter).len() as u64))
    }

    async fn insert(&self, model: &Model, rows: Vec<Row>, skip_duplicates: bool) -> Result<Vec<Row>> {
        self.write(model, |table| table.insert(model, rows, skip_duplicates)).await
    }

    async fn update(&self, model: &Model, filter: &Filter, changes: &[Change], output: Output) -> Result<Affected> {
        self.write(model, |table| table.update(model, filter, changes, output)).await
    }

    async fn delete(&self, model: &Model, filter: &Filter, output: Output) -> Result<Affected> {
        self.write(model, |table| table.delete(model, filter, output)).await
    }

    async fn upsert(&self, model: &Model, key: usize, create: Row, changes: &[Change]) -> Result<Row> {
        self.write(model, |table| table.upsert(model, key, create, changes)).await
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
        if let Err(error) = self.shared.flush().await {
            tracing::error!(error = %error, "could not write the JSON database on close");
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
    fn with<R>(&self, model: &Model, is_write: bool, operation: impl FnOnce(&mut Table) -> Result<R>) -> Result<R> {
        let mut guard = self.state.lock();
        let transaction = guard.as_mut().ok_or(DbError::TransactionClosed)?;
        let (_, table) = transaction.tables.entry(model.name.clone()).or_insert_with(|| {
            let table = self.shared.state.read().table(model);
            (table.version, table)
        });

        if is_write {
            transaction.written.insert(model.name.clone());
        }

        operation(Arc::make_mut(table))
    }

    fn take(&self) -> Result<TxState> {
        self.state.lock().take().ok_or(DbError::TransactionClosed)
    }
}

#[async_trait]
impl Executor for MemoryTransaction {
    async fn find(&self, model: &Model, find: &Find) -> Result<Vec<Row>> {
        self.with(model, false, |table| Ok(table.find(model, find)))
    }

    async fn count(&self, model: &Model, filter: &Filter) -> Result<u64> {
        self.with(model, false, |table| Ok(table.matching_rows(model, filter).len() as u64))
    }

    async fn insert(&self, model: &Model, rows: Vec<Row>, skip_duplicates: bool) -> Result<Vec<Row>> {
        self.with(model, true, |table| table.insert(model, rows, skip_duplicates))
    }

    async fn update(&self, model: &Model, filter: &Filter, changes: &[Change], output: Output) -> Result<Affected> {
        self.with(model, true, |table| table.update(model, filter, changes, output))
    }

    async fn delete(&self, model: &Model, filter: &Filter, output: Output) -> Result<Affected> {
        self.with(model, true, |table| table.delete(model, filter, output))
    }

    async fn upsert(&self, model: &Model, key: usize, create: Row, changes: &[Change]) -> Result<Row> {
        self.with(model, true, |table| table.upsert(model, key, create, changes))
    }
}

#[async_trait]
impl Transaction for MemoryTransaction {
    async fn commit(&self) -> Result<()> {
        let transaction = self.take()?;
        if transaction.written.is_empty() {
            return Ok(());
        }

        self.shared.publish(transaction)?;
        self.shared.flush().await
    }

    async fn rollback(&self) -> Result<()> {
        self.take().map(drop)
    }
}

fn read_file(path: &Path, schema: &Schema) -> Result<State> {
    let mut state = State::default();
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(state),
        Err(error) => return Err(DbError::Connect(format!("could not read {}: {error}", path.display()))),
    };

    let mut document: Map<String, Json> =
        serde_json::from_slice(&bytes).map_err(|error| invalid_file(path, &error.to_string()))?;
    if document.get("format").and_then(Json::as_str) != Some(FORMAT) {
        return Err(invalid_file(path, "missing \"format\": \"luna.database\""));
    }

    let version = document.get("version").and_then(Json::as_u64);
    if version != Some(FORMAT_VERSION) {
        return Err(invalid_file(path, &format!("unsupported version {version:?}")));
    }

    let Some(Json::Object(mut tables)) = document.remove("tables") else {
        return Err(invalid_file(path, "missing \"tables\""));
    };

    for model in &schema.models {
        let Some(stored) = tables.remove(&model.table) else { continue };
        state.tables.insert(model.name.clone(), Arc::new(load_table(path, model, &stored)?));
    }
    state.foreign = tables;

    Ok(state)
}

fn invalid_file(path: &Path, reason: &str) -> DbError {
    DbError::Connect(format!("{} is not a Luna JSON database: {reason}", path.display()))
}

fn load_table(path: &Path, model: &Model, stored: &Json) -> Result<Table> {
    let next_id = stored.get("next_id").and_then(Json::as_i64).unwrap_or(1);
    let Some(Json::Array(rows)) = stored.get("rows") else {
        return Err(invalid_file(path, &format!("table {} has no rows list", model.table)));
    };
    let rows = rows.iter().map(|row| load_row(model, row)).collect::<Result<Vec<_>>>()?;

    let mut table = Table::new(model);
    table.insert(model, rows, false).map_err(|error| match error {
        // A unique key added to the model after the rows were written; the SQL backends
        // refuse the same change in push().
        DbError::UniqueViolation { fields, .. } => DbError::schema(format!(
            "{}: existing rows already break the unique constraint on ({})",
            model.table,
            fields.join(", ")
        )),
        other => invalid_file(path, &format!("table {}: {other}", model.table)),
    })?;
    table.next_id = table.next_id.max(next_id);

    Ok(table)
}

/// Columns added to the model since the row was written take the field's default.
fn load_row(model: &Model, json: &Json) -> Result<Row> {
    let Json::Object(record) = json else {
        return Err(DbError::Connect(format!("table {}: a row is not an object", model.table)));
    };

    model
        .fields
        .iter()
        .zip(&model.defaults)
        .map(|(field, default)| match record.get(&field.column) {
            Some(json) => Value::from_json(field, json),
            None if field.nullable => Ok(Value::Null),
            None => default.clone().ok_or_else(|| {
                DbError::Schema(format!(
                    "table {}: rows have no {} and the field has no default",
                    model.table, field.name
                ))
            }),
        })
        .collect()
}

/// `stored_tables` starts as the tables no registered model uses.
fn write_file(
    path: &Path,
    schema: &Schema,
    tables: &HashMap<String, Arc<Table>>,
    mut stored_tables: Map<String, Json>,
) -> Result<()> {
    for model in &schema.models {
        let Some(table) = tables.get(&model.name) else { continue };

        let mut stored = Map::new();
        if model.auto_field().is_some() {
            stored.insert("next_id".into(), Json::from(table.next_id));
        }
        stored.insert("rows".into(), table.rows.values().map(|row| encode(model, row)).collect());
        stored_tables.insert(model.table.clone(), Json::Object(stored));
    }

    let mut document = Map::new();
    document.insert("format".into(), Json::from(FORMAT));
    document.insert("version".into(), Json::from(FORMAT_VERSION));
    document.insert("tables".into(), Json::Object(stored_tables));
    let bytes =
        serde_json::to_vec_pretty(&Json::Object(document)).map_err(|error| DbError::Backend(error.to_string()))?;

    write_atomically(path, &bytes)
        .map_err(|error| DbError::Backend(format!("could not write {}: {error}", path.display())))
}

/// Writes beside the target and renames over it, so a crash never leaves half a file.
fn write_atomically(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    if let Some(directory) = path.parent().filter(|directory| !directory.as_os_str().is_empty()) {
        std::fs::create_dir_all(directory)?;
    }

    let temporary_path = path.with_extension("json.tmp");
    let mut file = std::fs::File::create(&temporary_path)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);

    std::fs::rename(&temporary_path, path)
}
