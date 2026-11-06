//! Model definitions, sent once by the Python layer when a database connects.

use std::collections::HashMap;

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

/// A link to another model: records of `target` whose `remote` fields equal this record's
/// `local` fields. `has_many` and `has_one` point at the other model's foreign key,
/// `belongs_to` holds the foreign key itself; all three are this one shape.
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
            let known: Vec<&str> = self.fields.iter().map(|f| f.name.as_str()).collect();
            DbError::query(format!("{} has no field {name:?} (fields: {})", self.name, known.join(", ")))
        })
    }

    pub fn relation(&self, name: &str) -> Result<&Relation> {
        self.relations.iter().find(|r| r.name == name).ok_or_else(|| {
            let known: Vec<&str> = self.relations.iter().map(|r| r.name.as_str()).collect();
            DbError::query(format!("{} has no relation {name:?} (relations: {})", self.name, known.join(", ")))
        })
    }

    pub fn is_relation_column(&self, column: &str) -> bool {
        self.relations.iter().any(|r| r.column == column)
    }

    pub fn auto_field(&self) -> Option<usize> {
        self.fields.iter().position(|f| f.auto)
    }

    pub(crate) fn names(&self, fields: &[usize]) -> Vec<String> {
        fields.iter().map(|&i| self.fields[i].name.clone()).collect()
    }

    /// A deterministic index name. Postgres truncates identifiers at 63 bytes, so long names
    /// keep a hash of the full name to stay distinct.
    pub fn index_name(&self, fields: &[usize], suffix: &str) -> String {
        let cols: Vec<&str> = fields.iter().map(|&f| self.fields[f].column.as_str()).collect();
        let name = format!("{}_{}_{suffix}", self.table, cols.join("_"));
        if name.len() <= 63 {
            return name;
        }
        let hash =
            name.bytes().fold(0xcbf2_9ce4_8422_2325_u64, |h, b| (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3));
        format!("{}_{hash:016x}", &name[..46])
    }

    fn resolve(&self, names: &[String], what: &str) -> Result<Vec<usize>> {
        if names.is_empty() {
            return Err(DbError::schema(format!("{}: an empty {what}", self.name)));
        }
        let mut out = Vec::with_capacity(names.len());
        for n in names {
            let i = self
                .field(n)
                .map_err(|_| DbError::schema(format!("{}: {what} names unknown field {n:?}", self.name)))?;
            if out.contains(&i) {
                return Err(DbError::schema(format!("{}: {what} lists {n:?} twice", self.name)));
            }
            out.push(i);
        }
        Ok(out)
    }

    fn build(mut spec: ModelSpec) -> Result<(Self, Vec<RelationSpec>)> {
        let relations = std::mem::take(&mut spec.relations);
        check_identifier(&spec.table, "table")?;
        let mut by_name = HashMap::new();
        let mut columns = HashMap::new();
        for (i, f) in spec.fields.iter().enumerate() {
            check_identifier(&f.column, "column")?;
            if by_name.insert(f.name.clone(), i).is_some() || columns.insert(f.column.to_ascii_lowercase(), i).is_some()
            {
                return Err(DbError::schema(format!("{}: field {:?} is defined twice", spec.name, f.name)));
            }
        }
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
        if spec.primary_key.is_empty() {
            return Err(DbError::schema(format!("{} has no primary key; mark a field with Primary", model.name)));
        }
        let pk = model.resolve(&spec.primary_key, "primary key")?;
        for &i in &pk {
            let f = &model.fields[i];
            if f.nullable {
                return Err(DbError::schema(format!(
                    "{}: primary key field {:?} cannot be optional",
                    model.name, f.name
                )));
            }
            if matches!(f.kind, Kind::Float | Kind::Json) {
                return Err(DbError::schema(format!(
                    "{}: a {} field cannot be part of a key",
                    model.name,
                    f.kind.name()
                )));
            }
        }
        let autos: Vec<usize> = (0..model.fields.len()).filter(|&i| model.fields[i].auto).collect();
        match autos.as_slice() {
            [] => {}
            [i] if pk == [*i] && model.fields[*i].kind == Kind::Int => {}
            _ => {
                return Err(DbError::schema(format!(
                    "{}: Auto is only allowed on an int field that is the whole primary key",
                    model.name
                )));
            }
        }
        model.keys.push(pk.clone());
        for names in &spec.unique {
            let key = model.resolve(names, "unique constraint")?;
            if let Some(f) = key.iter().map(|&i| &model.fields[i]).find(|f| matches!(f.kind, Kind::Float | Kind::Json))
            {
                return Err(DbError::schema(format!("{}: a {} field cannot be unique", model.name, f.kind.name())));
            }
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
        model.partition = if spec.partition_key.is_empty() {
            vec![pk[0]]
        } else {
            let partition = model.resolve(&spec.partition_key, "partition key")?;
            if !pk.starts_with(&partition) {
                return Err(DbError::schema(format!(
                    "{}: the partition key must be a prefix of the primary key",
                    model.name
                )));
            }
            partition
        };
        model.defaults = model
            .fields
            .iter()
            .map(|f| match &f.default {
                Some(json) => Value::from_json(f, json).map(Some),
                None => Ok(None),
            })
            .collect::<Result<_>>()
            .map_err(|e| DbError::schema(format!("{}: bad default: {e}", model.name)))?;
        Ok((model, relations))
    }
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
        let spec: Spec = serde_json::from_slice(json).map_err(|e| DbError::schema(e.to_string()))?;
        let mut by_name = HashMap::new();
        let mut tables = HashMap::new();
        let mut models = Vec::with_capacity(spec.models.len());
        let mut pending = Vec::with_capacity(spec.models.len());
        for (i, m) in spec.models.into_iter().enumerate() {
            let (model, relations) = Model::build(m)?;
            pending.push(relations);
            if by_name.insert(model.name.clone(), i).is_some() {
                return Err(DbError::schema(format!("model {} is registered twice", model.name)));
            }
            if let Some(other) = tables.insert(model.table.to_ascii_lowercase(), model.name.clone()) {
                return Err(DbError::schema(format!("{} and {other} both use table {:?}", model.name, model.table)));
            }
            models.push(model);
        }
        for (i, specs) in pending.into_iter().enumerate() {
            for spec in specs {
                let relation = resolve_relation(&models, &by_name, i, spec)?;
                models[i].relations.push(relation);
            }
        }
        Ok(Self { models, by_name })
    }

    pub fn model(&self, name: &str) -> Result<&Model> {
        self.by_name
            .get(name)
            .map(|&i| &self.models[i])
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
    let err = |msg: String| DbError::schema(format!("{}.{}: {msg}", model.name, spec.name));
    let &target = by_name
        .get(&spec.target)
        .ok_or_else(|| err(format!("{} is not registered with this database", spec.target)))?;
    if model.by_name.contains_key(&spec.name) || model.fields.iter().any(|f| f.column == spec.column) {
        return Err(err("the name is also a stored field".into()));
    }
    let local = model.resolve(&spec.local, "relation key").map_err(|e| err(e.to_string()))?;
    let remote = models[target].resolve(&spec.remote, "relation key").map_err(|e| err(e.to_string()))?;
    if local.len() != remote.len() {
        return Err(err(format!("{} key fields on this side, {} on {}", local.len(), remote.len(), spec.target)));
    }
    for (&l, &r) in local.iter().zip(&remote) {
        let (lf, rf) = (&model.fields[l], &models[target].fields[r]);
        if lf.kind != rf.kind || matches!(lf.kind, Kind::Float | Kind::Json) {
            return Err(err(format!(
                "{} ({}) cannot be matched with {}.{} ({})",
                lf.name,
                lf.kind.name(),
                spec.target,
                rf.name,
                rf.kind.name()
            )));
        }
    }
    Ok(Relation { name: spec.name, column: spec.column, target, local, remote, many: spec.many })
}

/// Table and column names are quoted when used, and also restricted to plain identifiers, so a
/// model definition can never smuggle SQL or CQL into a statement. 48 is Scylla's table name limit.
fn check_identifier(name: &str, what: &str) -> Result<()> {
    let mut chars = name.chars();
    let valid = name.len() <= 48
        && chars.next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_');
    if valid {
        Ok(())
    } else {
        Err(DbError::schema(format!(
            "{what} name {name:?} must start with a letter or underscore, contain only letters, digits and underscores, and be at most 48 characters"
        )))
    }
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
        let s = schema(r#"{"models":[{"name":"G","table":"g","fields":[{"name":"id","column":"id","kind":"int"},{"name":"slug","column":"slug","kind":"text"}],"primary_key":["id"],"unique":[["slug"],["id"]]}]}"#).unwrap();
        let m = s.model("G").unwrap();
        assert_eq!(m.keys, vec![vec![0], vec![1]]);
        assert_eq!(m.partition, vec![0]);
    }
}
