//! Prisma's operations on top of an [`Executor`], with JSON requests and results.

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

/// The JSON result is a record or `null`, a list of records, or a count.
pub async fn run(executor: &dyn Executor, schema: &Schema, request: &[u8]) -> Result<Vec<u8>> {
    let request: Request = serde_json::from_slice(request).map_err(|error| DbError::query(error.to_string()))?;
    let model = schema.model(&request.model)?;

    let result = match request.op {
        Op::FindUnique { filter, include } => {
            let (filter, _) = parse_unique(model, &filter)?;
            let includes = Include::parse_all(schema, model, include.as_ref())?;
            let find = Find { filter, take: Some(1), ..Find::default() };

            let rows = executor.find(model, &find).await?;
            first(attach(executor, model, &rows, &includes).await?)
        }
        Op::FindFirst { filter, order_by, skip, include } => {
            let includes = Include::parse_all(schema, model, include.as_ref())?;
            let find = Find {
                filter: Filter::parse(model, filter.as_ref())?,
                order: Find::parse_order(model, order_by.as_ref())?,
                skip,
                take: Some(1),
            };

            let rows = executor.find(model, &find).await?;
            first(attach(executor, model, &rows, &includes).await?)
        }
        Op::FindMany { filter, order_by, skip, take, include } => {
            let includes = Include::parse_all(schema, model, include.as_ref())?;
            let find = Find {
                filter: Filter::parse(model, filter.as_ref())?,
                order: Find::parse_order(model, order_by.as_ref())?,
                skip,
                take,
            };

            let rows = executor.find(model, &find).await?;
            Json::Array(attach(executor, model, &rows, &includes).await?)
        }
        Op::Count { filter } => {
            let filter = Filter::parse(model, filter.as_ref())?;
            Json::from(executor.count(model, &filter).await?)
        }
        Op::Create { data } => create(executor, model, &data).await?,
        Op::CreateMany { data, skip_duplicates } => {
            Json::from(create_many(executor, model, &data, skip_duplicates).await?)
        }
        Op::Update { filter, data } => update(executor, model, &filter, &data).await?,
        Op::UpdateMany { filter, data } => Json::from(update_many(executor, model, filter.as_ref(), &data).await?),
        Op::Upsert { filter, create, update } => upsert(executor, model, &filter, &create, &update).await?,
        Op::Delete { filter } => {
            let (filter, _) = parse_unique(model, &filter)?;
            let deleted = executor.delete(model, &filter, Output::Rows).await?.rows.pop();
            encode(model, &deleted.ok_or_else(|| not_found(model))?)
        }
        Op::DeleteMany { filter } => {
            let filter = Filter::parse(model, filter.as_ref())?;
            Json::from(executor.delete(model, &filter, Output::Count).await?.count)
        }
    };

    serde_json::to_vec(&result).map_err(|error| DbError::Backend(error.to_string()))
}

async fn create(executor: &dyn Executor, model: &Model, data: &Json) -> Result<Json> {
    let row = decode(model, data)?;
    let created = executor.insert(model, vec![row], false).await?.pop();

    Ok(encode(model, &created.ok_or_else(|| DbError::Backend("the insert returned no record".into()))?))
}

async fn create_many(executor: &dyn Executor, model: &Model, records: &[Json], skip_duplicates: bool) -> Result<usize> {
    if records.is_empty() {
        return Ok(0);
    }

    let rows = records.iter().map(|record| decode(model, record)).collect::<Result<Vec<_>>>()?;
    Ok(executor.insert(model, rows, skip_duplicates).await?.len())
}

async fn update(executor: &dyn Executor, model: &Model, filter: &Json, data: &Json) -> Result<Json> {
    let (filter, _) = parse_unique(model, filter)?;
    let changes = Change::parse(model, data)?;

    let updated = if changes.is_empty() {
        executor.find(model, &Find { filter, take: Some(1), ..Find::default() }).await?.pop()
    } else {
        executor.update(model, &filter, &changes, Output::Rows).await?.rows.pop()
    };

    Ok(encode(model, &updated.ok_or_else(|| not_found(model))?))
}

async fn update_many(executor: &dyn Executor, model: &Model, filter: Option<&Json>, data: &Json) -> Result<u64> {
    let filter = Filter::parse(model, filter)?;
    let changes = Change::parse(model, data)?;

    if changes.is_empty() {
        return executor.count(model, &filter).await;
    }

    Ok(executor.update(model, &filter, &changes, Output::Count).await?.count)
}

async fn upsert(executor: &dyn Executor, model: &Model, filter: &Json, create: &Json, update: &Json) -> Result<Json> {
    let (filter, key_index) = parse_unique(model, filter)?;
    if conjunct_count(&filter) != model.keys[key_index].len() {
        return Err(DbError::query("upsert's where may only name the fields of one unique key"));
    }

    let mut row = decode(model, create)?;
    for (field, value) in filter.equalities() {
        if row[field].is_null() && model.fields[field].auto {
            row[field] = value.clone();
            continue;
        }

        if row[field] != *value {
            return Err(DbError::query(format!(
                "upsert: create has {} = {}, but where selects {}",
                model.fields[field].name,
                row[field].to_json(),
                value.to_json()
            )));
        }
    }

    let changes = Change::parse(model, update)?;
    Ok(encode(model, &executor.upsert(model, key_index, row, &changes).await?))
}

fn not_found(model: &Model) -> DbError {
    DbError::NotFound { model: model.name.clone() }
}

fn conjunct_count(filter: &Filter) -> usize {
    match filter {
        Filter::All => 0,
        Filter::And(parts) => parts.len(),
        _ => 1,
    }
}

/// Parses a `where` that must pin down at most one record, and returns the index in `model.keys`
/// of the key it fixes. Conditions on other fields may be added alongside.
fn parse_unique(model: &Model, json: &Json) -> Result<(Filter, usize)> {
    let filter = Filter::parse(model, Some(json))?;

    let equalities = filter.equalities();
    let is_fixed = |field: &usize| equalities.iter().any(|(fixed, _)| fixed == field);
    if let Some(key_index) = model.keys.iter().position(|key| key.iter().all(is_fixed)) {
        return Ok((filter, key_index));
    }

    let keys: Vec<String> = model.keys.iter().map(|key| format!("({})", model.names(key).join(", "))).collect();
    Err(DbError::query(format!(
        "where must select one {} by equality on a unique key: {}",
        model.name,
        keys.join(" or ")
    )))
}

fn decode(model: &Model, json: &Json) -> Result<Row> {
    let Json::Object(record) = json else {
        return Err(DbError::query(format!("{} data must be a record, got {json}", model.name)));
    };

    // Relation fields come along when a loaded record is written back; they are not stored.
    let unknown = record
        .keys()
        .find(|column| !model.fields.iter().any(|field| field.column == **column) && !model.is_relation_column(column));
    if let Some(unknown) = unknown {
        return Err(DbError::query(format!("{} has no column {unknown:?}", model.name)));
    }

    let mut row = Vec::with_capacity(model.fields.len());
    for (field, default) in model.fields.iter().zip(&model.defaults) {
        let value = match record.get(&field.column) {
            Some(json) => Value::from_json(field, json)?,
            None if field.auto || field.nullable => Value::Null,
            None => default
                .clone()
                .ok_or_else(|| DbError::query(format!("{} is missing field {}", model.name, field.name)))?,
        };
        row.push(if field.auto && value == Value::Int(0) { Value::Null } else { value });
    }

    Ok(row)
}

pub(crate) fn encode(model: &Model, row: &Row) -> Json {
    let mut record = Map::with_capacity(row.len());
    for (field, value) in model.fields.iter().zip(row) {
        record.insert(field.column.clone(), value.to_json());
    }

    Json::Object(record)
}

fn first(records: Vec<Json>) -> Json {
    records.into_iter().next().unwrap_or(Json::Null)
}

/// Keys per `IN` query when loading a relation, to stay inside every backend's parameter limit.
const INCLUDE_BATCH: usize = 500;

/// `skip` and `take` count per parent record.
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
            Some(Json::Array(includes)) => includes.iter().map(|include| Self::parse(schema, model, include)).collect(),
            Some(other) => Err(DbError::query(format!("include must be a list, got {other}"))),
        }
    }

    fn parse(schema: &'s Schema, model: &'s Model, json: &Json) -> Result<Self> {
        let (name, options) = match json {
            Json::String(name) => (name.as_str(), None),
            Json::Object(options) => match options.get("relation") {
                Some(Json::String(name)) => (name.as_str(), Some(options)),
                _ => return Err(DbError::query("an include needs a \"relation\" name")),
            },
            other => return Err(DbError::query(format!("an include is a relation name or a mapping, got {other}"))),
        };

        let relation = model.relation(name)?;
        let target = &schema.models[relation.target];

        let option = |key: &str| options.and_then(|options| options.get(key));
        let count_option = |key: &str| -> Result<Option<usize>> {
            let Some(json) = option(key).filter(|json| !json.is_null()) else { return Ok(None) };

            json.as_u64()
                .and_then(|count| usize::try_from(count).ok())
                .map(Some)
                .ok_or_else(|| DbError::query(format!("{key} must be a count")))
        };

        Ok(Self {
            relation,
            target,
            filter: Filter::parse(target, option("where"))?,
            order: Find::parse_order(target, option("order_by"))?,
            skip: count_option("skip")?.unwrap_or(0),
            take: if relation.many { count_option("take")? } else { Some(1) },
            children: Self::parse_all(schema, target, option("include"))?,
        })
    }

    /// Selects target records whose remote key is one of `keys` and that pass the include's filter.
    fn find_by_keys(&self, keys: &[Vec<Value>]) -> Find {
        let by_key = match self.relation.remote.as_slice() {
            [field] => {
                Filter::In { field: *field, values: keys.iter().map(|key| key[0].clone()).collect(), negated: false }
            }
            fields => Filter::Or(keys.iter().map(|key| key_filter(fields, key)).collect()),
        };

        Find { filter: Filter::and(vec![by_key, self.filter.clone()]), order: self.order.clone(), ..Find::default() }
    }

    /// The target records related to any of `rows`, in the include's order.
    async fn load(&self, executor: &dyn Executor, rows: &[Row]) -> Result<Vec<Row>> {
        let local = &self.relation.local;
        let mut seen = HashSet::new();
        let keys: Vec<Vec<Value>> = rows
            .iter()
            .filter(|row| KeyPart::key(row, local).is_some_and(|key| seen.insert(key)))
            .map(|row| local.iter().map(|&field| row[field].clone()).collect())
            .collect();

        let mut related = Vec::new();
        for batch in keys.chunks(INCLUDE_BATCH) {
            related.extend(executor.find(self.target, &self.find_by_keys(batch)).await?);
        }

        // Each batch is ordered on its own.
        if keys.len() > INCLUDE_BATCH {
            let order = Find { order: self.order.clone(), ..Find::default() }.full_order(self.target);
            related.sort_by(|left, right| eval::compare_rows(&order, left, right));
        }

        Ok(related)
    }
}

fn key_filter(fields: &[usize], key: &[Value]) -> Filter {
    let conditions = fields.iter().zip(key);

    Filter::and(
        conditions.map(|(&field, value)| Filter::Compare { field, op: CmpOp::Eq, value: value.clone() }).collect(),
    )
}

type Loading<'a> = Pin<Box<dyn Future<Output = Result<Vec<Json>>> + Send + 'a>>;

/// Encodes `rows` and hands every record its related records. Boxed because includes nest.
fn attach<'a>(
    executor: &'a dyn Executor,
    model: &'a Model,
    rows: &'a [Row],
    includes: &'a [Include<'a>],
) -> Loading<'a> {
    Box::pin(async move {
        let mut records: Vec<Json> = rows.iter().map(|row| encode(model, row)).collect();

        for include in includes {
            let relation = include.relation;
            let related = include.load(executor, rows).await?;
            let encoded = attach(executor, include.target, &related, &include.children).await?;

            let mut positions_by_key: HashMap<Vec<KeyPart>, Vec<usize>> = HashMap::new();
            for (position, related_row) in related.iter().enumerate() {
                if let Some(key) = KeyPart::key(related_row, &relation.remote) {
                    positions_by_key.entry(key).or_default().push(position);
                }
            }

            for (row, record) in rows.iter().zip(&mut records) {
                let positions = KeyPart::key(row, &relation.local).and_then(|key| positions_by_key.get(&key));
                let mut children: Vec<Json> = positions
                    .into_iter()
                    .flatten()
                    .skip(include.skip)
                    .take(include.take.unwrap_or(usize::MAX))
                    .map(|&position| encoded[position].clone())
                    .collect();

                let attached = if relation.many { Json::Array(children) } else { children.pop().unwrap_or(Json::Null) };
                if let Json::Object(fields) = record {
                    fields.insert(relation.column.clone(), attached);
                }
            }
        }

        Ok(records)
    })
}
