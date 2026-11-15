//! Converting values to and from CQL, and cutting timestamps to the milliseconds CQL stores.

use scylla::value::{CqlTimestamp, CqlValue};

use crate::error::{DbError, Result};
use crate::query::{Change, Filter};
use crate::schema::{Kind, Model};
use crate::value::{Row, Value};

pub(super) fn to_cql(value: &Value) -> Option<CqlValue> {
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

pub(super) fn has_timestamps(model: &Model) -> bool {
    model.fields.iter().any(|f| f.kind == Kind::Timestamp)
}

pub(super) fn row_millis(row: &Row) -> Row {
    row.iter().map(to_millis).collect()
}

pub(super) fn changes_millis(changes: &[Change]) -> Vec<Change> {
    changes
        .iter()
        .map(|c| match c {
            Change::Set(f, v) => Change::Set(*f, to_millis(v)),
            Change::Arith(..) => c.clone(),
        })
        .collect()
}

pub(super) fn filter_millis(filter: &Filter) -> Filter {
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
pub(super) fn may_be_unset(model: &Model, field: usize, value: &Value) -> bool {
    !model.fields[field].nullable && model.defaults[field].as_ref() == Some(value)
}

pub(super) fn from_cql(model: &Model, field: usize, cell: Option<CqlValue>) -> Result<Value> {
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

pub(super) fn cql_type(kind: Kind) -> &'static str {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::Schema;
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
    fn timestamps_are_cut_to_milliseconds_in_filters_too() {
        let s = schema();
        let m = s.model("Warn").unwrap();
        let f = Filter::parse(m, Some(&json!({"at": {"in": ["2026-01-01T00:00:00.123456Z"]}}))).unwrap();
        let Filter::In { values, .. } = filter_millis(&f) else { panic!() };
        assert_eq!(values[0].to_json(), json!("2026-01-01T00:00:00.123000Z"));
    }
}
