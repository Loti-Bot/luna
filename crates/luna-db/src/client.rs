//! Prisma's operations on top of an [`Executor`]. Requests and results are JSON, so the Python
//! layer encodes and decodes them with msgspec in one call each.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;

use serde::Deserialize;
use serde_json::{Map, Value as Json};

use crate::error::{DbError, Result};
use crate::eval;
use crate::query::{Change, CmpOp, Direction, Filter, Find};
use crate::schema::{Model, Relation, Schema};
use crate::store::{Executor, Output};
use crate::value::{KeyPart, Row, Value};

#[derive(Debug, Deserialize)]
struct Request {
    model: String,
    #[serde(flatten)]
    op: Op,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum Op {
    FindUnique {
        #[serde(rename = "where")]
        filter: Json,
        #[serde(default)]
        include: Option<Json>,
    },
    FindFirst {
        #[serde(rename = "where", default)]
        filter: Option<Json>,
        #[serde(default)]
        order_by: Option<Json>,
        #[serde(default)]
        skip: u64,
        #[serde(default)]
        include: Option<Json>,
    },
    FindMany {
        #[serde(rename = "where", default)]
        filter: Option<Json>,
        #[serde(default)]
        order_by: Option<Json>,
        #[serde(default)]
        skip: u64,
        #[serde(default)]
        take: Option<u64>,
        #[serde(default)]
        include: Option<Json>,
    },
    Count {
        #[serde(rename = "where", default)]
        filter: Option<Json>,
    },
    Create {
        data: Json,
    },
    CreateMany {
        data: Vec<Json>,
        #[serde(default)]
        skip_duplicates: bool,
    },
    Update {
        #[serde(rename = "where")]
        filter: Json,
        data: Json,
    },
    UpdateMany {
        #[serde(rename = "where", default)]
        filter: Option<Json>,
        data: Json,
    },
    Upsert {
        #[serde(rename = "where")]
        filter: Json,
        create: Json,
        update: Json,
    },
    Delete {
        #[serde(rename = "where")]
        filter: Json,
    },
    DeleteMany {
        #[serde(rename = "where", default)]
        filter: Option<Json>,
    },
}

/// Runs one JSON request and returns the JSON result: a record or `null`, a list of records,
/// or a count.
pub async fn run(exec: &dyn Executor, schema: &Schema, request: &[u8]) -> Result<Vec<u8>> {
    let request: Request = serde_json::from_slice(request).map_err(|e| DbError::query(e.to_string()))?;
    let model = schema.model(&request.model)?;
    let result = match request.op {
        Op::FindUnique { filter, include } => {
            let (filter, _) = unique(model, &filter)?;
            let includes = Include::parse_all(schema, model, include.as_ref())?;
            let find = Find { filter, take: Some(1), ..Find::default() };
            let rows = exec.find(model, &find).await?;
            first(attach(exec, model, &rows, &includes).await?)
        }
        Op::FindFirst { filter, order_by, skip, include } => {
            let includes = Include::parse_all(schema, model, include.as_ref())?;
            let find = Find {
                filter: Filter::parse(model, filter.as_ref())?,
                order: Find::parse_order(model, order_by.as_ref())?,
                skip,
                take: Some(1),
            };
            let rows = exec.find(model, &find).await?;
            first(attach(exec, model, &rows, &includes).await?)
        }
        Op::FindMany { filter, order_by, skip, take, include } => {
            let includes = Include::parse_all(schema, model, include.as_ref())?;
            let find = Find {
                filter: Filter::parse(model, filter.as_ref())?,
                order: Find::parse_order(model, order_by.as_ref())?,
                skip,
                take,
            };
            let rows = exec.find(model, &find).await?;
            Json::Array(attach(exec, model, &rows, &includes).await?)
        }
        Op::Count { filter } => Json::from(exec.count(model, &Filter::parse(model, filter.as_ref())?).await?),
        Op::Create { data } => {
            let row = decode(model, &data)?;
            let mut rows = exec.insert(model, vec![row], false).await?;
            encode(model, &rows.pop().ok_or_else(|| DbError::Backend("the insert returned no record".into()))?)
        }
        Op::CreateMany { data, skip_duplicates } => {
            if data.is_empty() {
                Json::from(0)
            } else {
                let rows = data.iter().map(|d| decode(model, d)).collect::<Result<Vec<_>>>()?;
                Json::from(exec.insert(model, rows, skip_duplicates).await?.len())
            }
        }
        Op::Update { filter, data } => {
            let (filter, _) = unique(model, &filter)?;
            let changes = Change::parse(model, &data)?;
            let row = if changes.is_empty() {
                exec.find(model, &Find { filter, take: Some(1), ..Find::default() }).await?.pop()
            } else {
                exec.update(model, &filter, &changes, Output::Rows).await?.rows.pop()
            };
            encode(model, &row.ok_or_else(|| not_found(model))?)
        }
        Op::UpdateMany { filter, data } => {
            let filter = Filter::parse(model, filter.as_ref())?;
            let changes = Change::parse(model, &data)?;
            let count = if changes.is_empty() {
                exec.count(model, &filter).await?
            } else {
                exec.update(model, &filter, &changes, Output::Count).await?.count
            };
            Json::from(count)
        }
        Op::Upsert { filter, create, update } => {
            let (filter, key) = unique(model, &filter)?;
            if conjuncts(&filter) != model.keys[key].len() {
                return Err(DbError::query("upsert's where may only name the fields of one unique key"));
            }
            let mut row = decode(model, &create)?;
            for (field, value) in filter.equalities() {
                if row[field].is_null() && model.fields[field].auto {
                    row[field] = value.clone();
                } else if row[field] != *value {
                    return Err(DbError::query(format!(
                        "upsert: create has {} = {}, but where selects {}",
                        model.fields[field].name,
                        row[field].to_json(),
                        value.to_json()
                    )));
                }
            }
            let changes = Change::parse(model, &update)?;
            encode(model, &exec.upsert(model, key, row, &changes).await?)
        }
        Op::Delete { filter } => {
            let (filter, _) = unique(model, &filter)?;
            let row = exec.delete(model, &filter, Output::Rows).await?.rows.pop();
            encode(model, &row.ok_or_else(|| not_found(model))?)
        }
        Op::DeleteMany { filter } => {
            let filter = Filter::parse(model, filter.as_ref())?;
            Json::from(exec.delete(model, &filter, Output::Count).await?.count)
        }
    };
    serde_json::to_vec(&result).map_err(|e| DbError::Backend(e.to_string()))
}

fn not_found(model: &Model) -> DbError {
    DbError::NotFound { model: model.name.clone() }
}

fn conjuncts(filter: &Filter) -> usize {
    match filter {
        Filter::All => 0,
        Filter::And(parts) => parts.len(),
        _ => 1,
    }
}

/// Parses a `where` that must pin down at most one record: equality on every field of the
/// primary key or of a unique constraint. Other conditions may be added alongside.
fn unique(model: &Model, json: &Json) -> Result<(Filter, usize)> {
    let filter = Filter::parse(model, Some(json))?;
    let eq = filter.equalities();
    for (i, key) in model.keys.iter().enumerate() {
        if key.iter().all(|f| eq.iter().any(|(e, _)| e == f)) {
            return Ok((filter, i));
        }
    }
    let keys: Vec<String> = model.keys.iter().map(|k| format!("({})", model.names(k).join(", "))).collect();
    Err(DbError::query(format!(
        "where must select one {} by equality on a unique key: {}",
        model.name,
        keys.join(" or ")
    )))
}

fn decode(model: &Model, json: &Json) -> Result<Row> {
    let Json::Object(map) = json else {
        return Err(DbError::query(format!("{} data must be a record, got {json}", model.name)));
    };
    // Relation fields come along when a loaded record is written back; they are not stored.
    let unknown = map.keys().find(|k| !model.fields.iter().any(|f| &f.column == *k) && !model.is_relation_column(k));
    if let Some(unknown) = unknown {
        return Err(DbError::query(format!("{} has no column {unknown:?}", model.name)));
    }
    let mut row = Vec::with_capacity(model.fields.len());
    for (i, f) in model.fields.iter().enumerate() {
        let value = match map.get(&f.column) {
            Some(v) => Value::from_json(f, v)?,
            None if f.auto || f.nullable => Value::Null,
            None => model.defaults[i]
                .clone()
                .ok_or_else(|| DbError::query(format!("{} is missing field {}", model.name, f.name)))?,
        };
        row.push(if f.auto && value == Value::Int(0) { Value::Null } else { value });
    }
    Ok(row)
}

pub(crate) fn encode(model: &Model, row: &Row) -> Json {
    let mut map = Map::with_capacity(row.len());
    for (f, v) in model.fields.iter().zip(row) {
        map.insert(f.column.clone(), v.to_json());
    }
    Json::Object(map)
}

fn first(records: Vec<Json>) -> Json {
    records.into_iter().next().unwrap_or(Json::Null)
}

/// Keys per `IN` query when loading a relation, to stay inside every backend's parameter limit.
const INCLUDE_BATCH: usize = 500;

/// One relation to load: which records, in what order, how many per parent, and what to load
/// on them in turn.
struct Include<'s> {
    relation: &'s Relation,
    target: &'s Model,
    filter: Filter,
    order: Vec<(usize, Direction)>,
    skip: usize,
    take: Option<usize>,
    children: Vec<Include<'s>>,
}

impl<'s> Include<'s> {
    fn parse_all(schema: &'s Schema, model: &'s Model, json: Option<&Json>) -> Result<Vec<Self>> {
        match json {
            None | Some(Json::Null) => Ok(Vec::new()),
            Some(Json::Array(items)) => items.iter().map(|i| Self::parse(schema, model, i)).collect(),
            Some(other) => Err(DbError::query(format!("include must be a list, got {other}"))),
        }
    }

    fn parse(schema: &'s Schema, model: &'s Model, json: &Json) -> Result<Self> {
        let (name, options) = match json {
            Json::String(name) => (name.as_str(), None),
            Json::Object(map) => match map.get("relation") {
                Some(Json::String(name)) => (name.as_str(), Some(map)),
                _ => return Err(DbError::query("an include needs a \"relation\" name")),
            },
            other => return Err(DbError::query(format!("an include is a relation name or a mapping, got {other}"))),
        };
        let relation = model.relation(name)?;
        let target = &schema.models[relation.target];
        let get = |key: &str| options.and_then(|o| o.get(key));
        let count = |key: &str| -> Result<Option<usize>> {
            get(key)
                .filter(|v| !v.is_null())
                .map(|v| {
                    v.as_u64()
                        .and_then(|n| usize::try_from(n).ok())
                        .ok_or_else(|| DbError::query(format!("{key} must be a count")))
                })
                .transpose()
        };
        Ok(Self {
            relation,
            target,
            filter: Filter::parse(target, get("where"))?,
            order: Find::parse_order(target, get("order_by"))?,
            skip: count("skip")?.unwrap_or(0),
            take: if relation.many { count("take")? } else { Some(1) },
            children: Self::parse_all(schema, target, get("include"))?,
        })
    }

    /// Records of the target whose remote key is one of `keys`, and that pass the include's filter.
    fn by_keys(&self, keys: &[Vec<Value>]) -> Find {
        let by_key = match self.relation.remote.as_slice() {
            [field] => {
                Filter::In { field: *field, values: keys.iter().map(|k| k[0].clone()).collect(), negated: false }
            }
            fields => Filter::Or(
                keys.iter()
                    .map(|k| {
                        let parts = fields.iter().zip(k);
                        Filter::and(
                            parts
                                .map(|(&f, v)| Filter::Compare { field: f, op: CmpOp::Eq, value: v.clone() })
                                .collect(),
                        )
                    })
                    .collect(),
            ),
        };
        Find { filter: Filter::and(vec![by_key, self.filter.clone()]), order: self.order.clone(), ..Find::default() }
    }
}

type Loading<'a> = Pin<Box<dyn Future<Output = Result<Vec<Json>>> + Send + 'a>>;

/// Encodes `rows`, then loads each include with one query per batch of distinct keys and hands
/// every record its related records. Boxed because includes nest.
fn attach<'a>(exec: &'a dyn Executor, model: &'a Model, rows: &'a [Row], includes: &'a [Include<'a>]) -> Loading<'a> {
    Box::pin(async move {
        let mut out: Vec<Json> = rows.iter().map(|r| encode(model, r)).collect();
        for inc in includes {
            let rel = inc.relation;
            let mut seen = HashSet::new();
            let keys: Vec<Vec<Value>> = rows
                .iter()
                .filter(|r| KeyPart::key(r, &rel.local).is_some_and(|k| seen.insert(k)))
                .map(|r| rel.local.iter().map(|&f| r[f].clone()).collect())
                .collect();
            let mut related = Vec::new();
            for batch in keys.chunks(INCLUDE_BATCH) {
                related.extend(exec.find(inc.target, &inc.by_keys(batch)).await?);
            }
            if keys.len() > INCLUDE_BATCH {
                let order = Find { order: inc.order.clone(), ..Find::default() }.full_order(inc.target);
                related.sort_by(|a, b| eval::compare_rows(&order, a, b));
            }
            let encoded = attach(exec, inc.target, &related, &inc.children).await?;
            let mut groups: HashMap<Vec<KeyPart>, Vec<usize>> = HashMap::new();
            for (i, r) in related.iter().enumerate() {
                if let Some(k) = KeyPart::key(r, &rel.remote) {
                    groups.entry(k).or_default().push(i);
                }
            }
            for (row, record) in rows.iter().zip(out.iter_mut()) {
                let mut items: Vec<Json> = KeyPart::key(row, &rel.local)
                    .and_then(|k| groups.get(&k))
                    .map(|idx| {
                        idx.iter()
                            .skip(inc.skip)
                            .take(inc.take.unwrap_or(usize::MAX))
                            .map(|&i| encoded[i].clone())
                            .collect()
                    })
                    .unwrap_or_default();
                let value = if rel.many { Json::Array(items) } else { items.pop().unwrap_or(Json::Null) };
                if let Json::Object(map) = record {
                    map.insert(rel.column.clone(), value);
                }
            }
        }
        Ok(out)
    })
}
