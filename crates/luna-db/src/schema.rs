//! Model definitions, sent once by the Python layer when a database connects.

use std::collections::{HashMap, HashSet};

use serde::Deserialize;

use crate::error::{DbError, Result};
use crate::value::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Int,
    Float,
    Bool,
    Text,
    Bytes,
    Json,
    Timestamp,
    Uuid,
}

impl Kind {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Int => "int",
            Self::Float => "float",
            Self::Bool => "bool",
            Self::Text => "str",
            Self::Bytes => "bytes",
            Self::Json => "json",
            Self::Timestamp => "datetime",
            Self::Uuid => "UUID",
        }
    }

    pub(crate) fn is_numeric(self) -> bool {
        matches!(self, Self::Int | Self::Float)
    }

    pub(crate) fn is_ordered(self) -> bool {
        matches!(self, Self::Int | Self::Float | Self::Text | Self::Timestamp | Self::Uuid | Self::Bool)
    }

    fn can_be_key(self) -> bool {
        !matches!(self, Self::Float | Self::Json)
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct Field {
    /// The attribute name on the Python class, used in `where`, `data` and `order_by`.
    pub name: String,
    /// The stored column name, and the key in encoded records (msgspec's `encode_name`).
    pub column: String,
    pub kind: Kind,
    #[serde(default)]
    pub nullable: bool,
    /// Assigned by the database when a record is created with `0` or `None`.
    #[serde(default)]
    pub auto: bool,
    /// The Python default, used to fill the column on rows written before the field existed.
    #[serde(default)]
    pub default: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize)]
struct ModelSpec {
    name: String,
    table: String,
    fields: Vec<Field>,
    primary_key: Vec<String>,
    #[serde(default)]
    unique: Vec<Vec<String>>,
    #[serde(default)]
    indexes: Vec<Vec<String>>,
    #[serde(default)]
    partition_key: Vec<String>,
    #[serde(default)]
    relations: Vec<RelationSpec>,
}

#[derive(Debug, Deserialize)]
struct RelationSpec {
    name: String,
    column: String,
    target: String,
    local: Vec<String>,
    remote: Vec<String>,
    many: bool,
}

/// Records of `target` whose `remote` fields equal this record's `local` fields. `has_many`,
/// `has_one` and `belongs_to` all take this shape; only the side holding the foreign key differs.
#[derive(Debug)]
pub struct Relation {
    /// The Python attribute; relation fields are never stored.
    pub name: String,
    /// The key in encoded records.
    pub column: String,
    pub target: usize,
    pub local: Vec<usize>,
    pub remote: Vec<usize>,
    pub many: bool,
}

#[derive(Debug)]
pub struct Model {
    pub name: String,
    pub table: String,
    pub fields: Vec<Field>,
    /// Unique keys by field index. The primary key is always the first.
    pub keys: Vec<Vec<usize>>,
    pub indexes: Vec<Vec<usize>>,
    /// Scylla partition key; the rest of the primary key are clustering columns.
    pub partition: Vec<usize>,
    pub defaults: Vec<Option<Value>>,
    pub relations: Vec<Relation>,
    by_name: HashMap<String, usize>,
}

impl Model {
    pub fn primary_key(&self) -> &[usize] {
        &self.keys[0]
    }

    pub fn field(&self, name: &str) -> Result<usize> {
        self.by_name.get(name).copied().ok_or_else(|| {
            let known: Vec<&str> = self.fields.iter().map(|field| field.name.as_str()).collect();
            DbError::query(format!("{} has no field {name:?} (fields: {})", self.name, known.join(", ")))
        })
    }

    pub fn relation(&self, name: &str) -> Result<&Relation> {
        self.relations.iter().find(|relation| relation.name == name).ok_or_else(|| {
            let known: Vec<&str> = self.relations.iter().map(|relation| relation.name.as_str()).collect();
            DbError::query(format!("{} has no relation {name:?} (relations: {})", self.name, known.join(", ")))
        })
    }

    pub fn is_relation_column(&self, column: &str) -> bool {
        self.relations.iter().any(|relation| relation.column == column)
    }

    pub fn auto_field(&self) -> Option<usize> {
        self.fields.iter().position(|field| field.auto)
    }

    pub(crate) fn names(&self, fields: &[usize]) -> Vec<String> {
        fields.iter().map(|&field| self.fields[field].name.clone()).collect()
    }

    /// Postgres truncates identifiers at 63 bytes, so a longer name ends in an FNV-1a hash of the
    /// full name to stay distinct.
    pub fn index_name(&self, fields: &[usize], suffix: &str) -> String {
        let columns: Vec<&str> = fields.iter().map(|&field| self.fields[field].column.as_str()).collect();
        let name = format!("{}_{}_{suffix}", self.table, columns.join("_"));
        if name.len() <= 63 {
            return name;
        }

        let hash = name
            .bytes()
            .fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3));
        format!("{}_{hash:016x}", &name[..46])
    }

    fn resolve(&self, names: &[String], purpose: &str) -> Result<Vec<usize>> {
        if names.is_empty() {
            return Err(DbError::schema(format!("{}: an empty {purpose}", self.name)));
        }

        let mut fields = Vec::with_capacity(names.len());
        for name in names {
            let field = self
                .field(name)
                .map_err(|_| DbError::schema(format!("{}: {purpose} names unknown field {name:?}", self.name)))?;
            if fields.contains(&field) {
                return Err(DbError::schema(format!("{}: {purpose} lists {name:?} twice", self.name)));
            }
            fields.push(field);
        }

        Ok(fields)
    }

    /// Relations are returned unresolved, since they may point at models not built yet.
    fn build(spec: ModelSpec) -> Result<(Self, Vec<RelationSpec>)> {
        check_identifier(&spec.table, "table")?;
        let by_name = index_fields(&spec.name, &spec.fields)?;

        let mut model = Self {
            name: spec.name,
            table: spec.table,
            fields: spec.fields,
            keys: Vec::new(),
            indexes: Vec::new(),
            partition: Vec::new(),
            defaults: Vec::new(),
            relations: Vec::new(),
            by_name,
        };

        let primary_key = model.resolve_primary_key(&spec.primary_key)?;
        model.check_auto(&primary_key)?;
        model.keys.push(primary_key);

        for names in &spec.unique {
            let key = model.resolve_unique(names)?;
            if !model.keys.contains(&key) {
                model.keys.push(key);
            }
        }

        for names in &spec.indexes {
            let index = model.resolve(names, "index")?;
            if !model.indexes.contains(&index) {
                model.indexes.push(index);
            }
        }

        model.partition = model.resolve_partition(&spec.partition_key)?;
        model.defaults = model
            .fields
            .iter()
            .map(|field| field.default.as_ref().map(|json| Value::from_json(field, json)).transpose())
            .collect::<Result<_>>()
            .map_err(|error| DbError::schema(format!("{}: bad default: {error}", model.name)))?;

        Ok((model, spec.relations))
    }

    fn resolve_primary_key(&self, names: &[String]) -> Result<Vec<usize>> {
        if names.is_empty() {
            return Err(DbError::schema(format!("{} has no primary key; mark a field with Primary", self.name)));
        }

        let primary_key = self.resolve(names, "primary key")?;
        for &index in &primary_key {
            let field = &self.fields[index];
            if field.nullable {
                return Err(DbError::schema(format!(
                    "{}: primary key field {:?} cannot be optional",
                    self.name, field.name
                )));
            }
            if !field.kind.can_be_key() {
                return Err(DbError::schema(format!(
                    "{}: a {} field cannot be part of a key",
                    self.name,
                    field.kind.name()
                )));
            }
        }

        Ok(primary_key)
    }

    fn check_auto(&self, primary_key: &[usize]) -> Result<()> {
        let is_allowed =
            |index: usize, field: &Field| !field.auto || (primary_key == [index] && field.kind == Kind::Int);
        if self.fields.iter().enumerate().all(|(index, field)| is_allowed(index, field)) {
            return Ok(());
        }

        Err(DbError::schema(format!(
            "{}: Auto is only allowed on an int field that is the whole primary key",
            self.name
        )))
    }

    fn resolve_unique(&self, names: &[String]) -> Result<Vec<usize>> {
        let key = self.resolve(names, "unique constraint")?;
        if let Some(field) = key.iter().map(|&index| &self.fields[index]).find(|field| !field.kind.can_be_key()) {
            return Err(DbError::schema(format!("{}: a {} field cannot be unique", self.name, field.kind.name())));
        }

        Ok(key)
    }

    fn resolve_partition(&self, names: &[String]) -> Result<Vec<usize>> {
        let primary_key = self.primary_key();
        if names.is_empty() {
            return Ok(vec![primary_key[0]]);
        }

        let partition = self.resolve(names, "partition key")?;
        if !primary_key.starts_with(&partition) {
            return Err(DbError::schema(format!(
                "{}: the partition key must be a prefix of the primary key",
                self.name
            )));
        }

        Ok(partition)
    }
}

/// Column names must differ by more than case.
fn index_fields(model_name: &str, fields: &[Field]) -> Result<HashMap<String, usize>> {
    let mut by_name = HashMap::new();
    let mut columns = HashSet::new();

    for (index, field) in fields.iter().enumerate() {
        check_identifier(&field.column, "column")?;

        let is_new_name = by_name.insert(field.name.clone(), index).is_none();
        if !is_new_name || !columns.insert(field.column.to_ascii_lowercase()) {
            return Err(DbError::schema(format!("{model_name}: field {:?} is defined twice", field.name)));
        }
    }

    Ok(by_name)
}

#[derive(Debug)]
pub struct Schema {
    pub models: Vec<Model>,
    by_name: HashMap<String, usize>,
}

impl Schema {
    pub fn from_json(json: &[u8]) -> Result<Self> {
        #[derive(Deserialize)]
        struct Spec {
            models: Vec<ModelSpec>,
        }
        let spec: Spec = serde_json::from_slice(json).map_err(|error| DbError::schema(error.to_string()))?;

        let mut by_name = HashMap::new();
        let mut owner_by_table = HashMap::new();
        let mut models = Vec::with_capacity(spec.models.len());
        let mut relation_specs = Vec::with_capacity(spec.models.len());

        for (index, model_spec) in spec.models.into_iter().enumerate() {
            let (model, relations) = Model::build(model_spec)?;
            relation_specs.push(relations);

            if by_name.insert(model.name.clone(), index).is_some() {
                return Err(DbError::schema(format!("model {} is registered twice", model.name)));
            }
            if let Some(other) = owner_by_table.insert(model.table.to_ascii_lowercase(), model.name.clone()) {
                return Err(DbError::schema(format!("{} and {other} both use table {:?}", model.name, model.table)));
            }
            models.push(model);
        }

        for (owner, specs) in relation_specs.into_iter().enumerate() {
            for spec in specs {
                let relation = resolve_relation(&models, &by_name, owner, spec)?;
                models[owner].relations.push(relation);
            }
        }

        Ok(Self { models, by_name })
    }

    pub fn model(&self, name: &str) -> Result<&Model> {
        self.by_name
            .get(name)
            .map(|&index| &self.models[index])
            .ok_or_else(|| DbError::query(format!("model {name} is not registered with this database")))
    }
}

fn resolve_relation(
    models: &[Model],
    by_name: &HashMap<String, usize>,
    owner: usize,
    spec: RelationSpec,
) -> Result<Relation> {
    let model = &models[owner];
    let invalid = |reason: String| DbError::schema(format!("{}.{}: {reason}", model.name, spec.name));

    let &target = by_name
        .get(&spec.target)
        .ok_or_else(|| invalid(format!("{} is not registered with this database", spec.target)))?;
    if model.by_name.contains_key(&spec.name) || model.fields.iter().any(|field| field.column == spec.column) {
        return Err(invalid("the name is also a stored field".into()));
    }

    let local = model.resolve(&spec.local, "relation key").map_err(|error| invalid(error.to_string()))?;
    let remote = models[target].resolve(&spec.remote, "relation key").map_err(|error| invalid(error.to_string()))?;
    if local.len() != remote.len() {
        return Err(invalid(format!("{} key fields on this side, {} on {}", local.len(), remote.len(), spec.target)));
    }

    for (&local_index, &remote_index) in local.iter().zip(&remote) {
        let local_field = &model.fields[local_index];
        let remote_field = &models[target].fields[remote_index];
        if local_field.kind != remote_field.kind || !local_field.kind.can_be_key() {
            return Err(invalid(format!(
                "{} ({}) cannot be matched with {}.{} ({})",
                local_field.name,
                local_field.kind.name(),
                spec.target,
                remote_field.name,
                remote_field.kind.name()
            )));
        }
    }

    Ok(Relation { name: spec.name, column: spec.column, target, local, remote, many: spec.many })
}

/// Names are quoted when used, and also restricted to plain identifiers, so a model definition
/// can never smuggle SQL or CQL into a statement. 48 is Scylla's table name limit.
fn check_identifier(name: &str, purpose: &str) -> Result<()> {
    let mut characters = name.chars();
    let is_valid = name.len() <= 48
        && characters.next().is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
        && characters.all(|character| character.is_ascii_alphanumeric() || character == '_');
    if is_valid {
        return Ok(());
    }

    Err(DbError::schema(format!(
        "{purpose} name {name:?} must start with a letter or underscore, contain only letters, digits and underscores, and be at most 48 characters"
    )))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema(json: &str) -> Result<Schema> {
        Schema::from_json(json.as_bytes())
    }

    #[test]
    fn rejects_unsafe_identifiers() {
        let err = schema(
            r#"{"models":[{"name":"G","table":"g\"; drop table x","fields":[{"name":"id","column":"id","kind":"int"}],"primary_key":["id"]}]}"#,
        );
        assert!(matches!(err, Err(DbError::Schema(_))));
    }

    #[test]
    fn auto_must_be_the_whole_primary_key() {
        let err = schema(
            r#"{"models":[{"name":"G","table":"g","fields":[{"name":"id","column":"id","kind":"int","auto":true},{"name":"x","column":"x","kind":"int"}],"primary_key":["id","x"]}]}"#,
        );
        assert!(matches!(err, Err(DbError::Schema(_))));
    }

    #[test]
    fn primary_key_comes_first_among_keys() {
        let schema = schema(r#"{"models":[{"name":"G","table":"g","fields":[{"name":"id","column":"id","kind":"int"},{"name":"slug","column":"slug","kind":"text"}],"primary_key":["id"],"unique":[["slug"],["id"]]}]}"#).unwrap();
        let model = schema.model("G").unwrap();
        assert_eq!(model.keys, vec![vec![0], vec![1]]);
        assert_eq!(model.partition, vec![0]);
    }
}
