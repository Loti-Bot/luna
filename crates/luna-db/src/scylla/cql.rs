//! Values to and from CQL, whose timestamps hold milliseconds.

use chrono::DateTime;
use scylla::value::{CqlTimestamp, CqlValue};

use crate::error::{DbError, Result};
use crate::query::{Change, Filter};
use crate::schema::{Kind, Model};
use crate::value::{Row, Value};

pub(super) fn to_cql(value: &Value) -> Option<CqlValue> {
    Some(match value {
        Value::Null => return None,
        Value::Int(number) => CqlValue::BigInt(*number),
        Value::Float(number) => CqlValue::Double(*number),
        Value::Bool(flag) => CqlValue::Boolean(*flag),
        Value::Text(text) => CqlValue::Text(text.clone()),
        Value::Bytes(bytes) => CqlValue::Blob(bytes.clone()),
        Value::Json(document) => CqlValue::Text(document.to_string()),
        Value::Timestamp(timestamp) => CqlValue::Timestamp(CqlTimestamp(timestamp.timestamp_millis())),
        Value::Uuid(uuid) => CqlValue::Uuid(*uuid),
    })
}

/// Applied to records, updates and filters alike, so a record written with microseconds is found
/// again by the same value and `create` returns what a later read returns.
fn to_millis(value: &Value) -> Value {
    match value {
        Value::Timestamp(timestamp) => {
            DateTime::from_timestamp_millis(timestamp.timestamp_millis()).map_or(Value::Null, Value::Timestamp)
        }
        other => other.clone(),
    }
}

pub(super) fn has_timestamps(model: &Model) -> bool {
    model.fields.iter().any(|field| field.kind == Kind::Timestamp)
}

pub(super) fn row_millis(row: &Row) -> Row {
    row.iter().map(to_millis).collect()
}

pub(super) fn changes_millis(changes: &[Change]) -> Vec<Change> {
    changes
        .iter()
        .map(|change| match change {
            Change::Set(field, value) => Change::Set(*field, to_millis(value)),
            Change::Arith(..) => change.clone(),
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

/// Whether a record that reads `value` may hold null in the column: `push()` leaves null in
/// older rows when it adds a required field, and `from_cql` reads that as the default.
pub(super) fn may_be_unset(model: &Model, field: usize, value: &Value) -> bool {
    !model.fields[field].nullable && model.defaults[field].as_ref() == Some(value)
}

pub(super) fn from_cql(model: &Model, field_index: usize, cell: Option<CqlValue>) -> Result<Value> {
    let field = &model.fields[field_index];
    let Some(cell) = cell else {
        if field.nullable {
            return Ok(Value::Null);
        }
        return model.defaults[field_index].clone().ok_or_else(|| {
            DbError::Backend(format!("{}.{} is null in the database but required by the model", model.name, field.name))
        });
    };

    let corrupt =
        || DbError::Backend(format!("{}.{} holds a value that does not match the model", model.name, field.name));
    Ok(match (field.kind, cell) {
        (Kind::Int, CqlValue::BigInt(number)) => Value::Int(number),
        (Kind::Int, CqlValue::Int(number)) => Value::Int(number.into()),
        (Kind::Int, CqlValue::SmallInt(number)) => Value::Int(number.into()),
        (Kind::Int, CqlValue::TinyInt(number)) => Value::Int(number.into()),
        (Kind::Float, CqlValue::Double(number)) => Value::Float(number),
        (Kind::Float, CqlValue::Float(number)) => Value::Float(number.into()),
        (Kind::Bool, CqlValue::Boolean(flag)) => Value::Bool(flag),
        (Kind::Text, CqlValue::Text(text) | CqlValue::Ascii(text)) => Value::Text(text),
        (Kind::Bytes, CqlValue::Blob(bytes)) => Value::Bytes(bytes),
        (Kind::Json, CqlValue::Text(text)) => Value::Json(serde_json::from_str(&text).map_err(|_| corrupt())?),
        (Kind::Timestamp, CqlValue::Timestamp(CqlTimestamp(millis))) => {
            Value::Timestamp(DateTime::from_timestamp_millis(millis).ok_or_else(corrupt)?)
        }
        (Kind::Uuid, CqlValue::Uuid(uuid)) => Value::Uuid(uuid),
        (Kind::Uuid, CqlValue::Timeuuid(uuid)) => Value::Uuid(*uuid.as_ref()),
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
        let schema = schema();
        let model = schema.model("Warn").unwrap();
        let filter = Filter::parse(model, Some(&json!({"at": {"in": ["2026-01-01T00:00:00.123456Z"]}}))).unwrap();

        let Filter::In { values, .. } = filter_millis(&filter) else { panic!() };
        assert_eq!(values[0].to_json(), json!("2026-01-01T00:00:00.123000Z"));
    }
}
