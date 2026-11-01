use std::cmp::Ordering;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use chrono::{DateTime, NaiveDateTime, SecondsFormat, Utc};
use uuid::Uuid;

use crate::error::{DbError, Result};
use crate::schema::{Field, Kind};

/// One column of one record. Rows are `Vec<Value>` in the model's field order.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Int(i64),
    Float(f64),
    Bool(bool),
    Text(String),
    Bytes(Vec<u8>),
    Json(serde_json::Value),
    Timestamp(DateTime<Utc>),
    Uuid(Uuid),
}

pub type Row = Vec<Value>;

impl Value {
    /// Decodes a value the way msgspec encodes it: bytes as base64, datetimes as RFC 3339.
    pub fn from_json(field: &Field, json: &serde_json::Value) -> Result<Self> {
        use serde_json::Value as J;
        if json.is_null() {
            return if field.nullable || field.auto {
                Ok(Self::Null)
            } else {
                Err(DbError::query(format!("{} cannot be None", field.name)))
            };
        }
        let bad = || DbError::query(format!("{} expects {}, got {json}", field.name, field.kind.name()));
        Ok(match (field.kind, json) {
            (Kind::Int, J::Number(n)) => Self::Int(n.as_i64().ok_or_else(|| {
                DbError::query(format!("{} must be a whole number between -2**63 and 2**63-1, got {n}", field.name))
            })?),
            (Kind::Float, J::Number(n)) => Self::Float(n.as_f64().ok_or_else(bad)?),
            (Kind::Bool, J::Bool(b)) => Self::Bool(*b),
            (Kind::Text, J::String(s)) => Self::Text(s.clone()),
            (Kind::Bytes, J::String(s)) => Self::Bytes(STANDARD.decode(s).map_err(|_| bad())?),
            (Kind::Json, other) => Self::Json(other.clone()),
            (Kind::Timestamp, J::String(s)) => Self::Timestamp(parse_timestamp(s).ok_or_else(bad)?),
            (Kind::Uuid, J::String(s)) => Self::Uuid(Uuid::parse_str(s).map_err(|_| bad())?),
            _ => return Err(bad()),
        })
    }

    pub fn to_json(&self) -> serde_json::Value {
        use serde_json::Value as J;
        match self {
            Self::Null => J::Null,
            Self::Int(i) => J::from(*i),
            Self::Float(f) => serde_json::Number::from_f64(*f).map_or(J::Null, J::Number),
            Self::Bool(b) => J::Bool(*b),
            Self::Text(s) => J::String(s.clone()),
            Self::Bytes(b) => J::String(STANDARD.encode(b)),
            Self::Json(j) => j.clone(),
            Self::Timestamp(t) => J::String(format_timestamp(t)),
            Self::Uuid(u) => J::String(u.to_string()),
        }
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    /// Ordering between two non-null values of the same kind. Text compares by code point.
    #[expect(clippy::cast_precision_loss, reason = "SQL compares mixed int and float operands as floats too")]
    pub fn compare(&self, other: &Self) -> Option<Ordering> {
        match (self, other) {
            (Self::Int(a), Self::Int(b)) => Some(a.cmp(b)),
            (Self::Float(a), Self::Float(b)) => a.partial_cmp(b),
            (Self::Int(a), Self::Float(b)) => (*a as f64).partial_cmp(b),
            (Self::Float(a), Self::Int(b)) => a.partial_cmp(&(*b as f64)),
            (Self::Bool(a), Self::Bool(b)) => Some(a.cmp(b)),
            (Self::Text(a), Self::Text(b)) => Some(a.cmp(b)),
            (Self::Bytes(a), Self::Bytes(b)) => Some(a.cmp(b)),
            (Self::Timestamp(a), Self::Timestamp(b)) => Some(a.cmp(b)),
            (Self::Uuid(a), Self::Uuid(b)) => Some(a.cmp(b)),
            (Self::Json(a), Self::Json(b)) => (a == b).then_some(Ordering::Equal),
            _ => None,
        }
    }

    /// Total order used for sorting: nulls sort after every value, as Postgres does.
    pub fn sort_cmp(&self, other: &Self) -> Ordering {
        match (self.is_null(), other.is_null()) {
            (true, true) => Ordering::Equal,
            (true, false) => Ordering::Greater,
            (false, true) => Ordering::Less,
            (false, false) => self.compare(other).unwrap_or(Ordering::Equal),
        }
    }
}

/// A fixed-width UTC format, so SQLite and Scylla text comparisons order the same way time does.
pub(crate) fn format_timestamp(t: &DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Micros, true)
}

/// Naive datetimes are read as UTC, as Luna's task schedules are.
pub(crate) fn parse_timestamp(s: &str) -> Option<DateTime<Utc>> {
    if let Ok(t) = DateTime::parse_from_rfc3339(s) {
        return Some(t.with_timezone(&Utc));
    }
    NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S%.f").ok().map(|n| n.and_utc())
}

/// A primary or unique key, usable as a map key. Key fields are never floats or JSON.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum KeyPart {
    Int(i64),
    Bool(bool),
    Text(String),
    Bytes(Vec<u8>),
    Timestamp(DateTime<Utc>),
    Uuid(Uuid),
}

impl KeyPart {
    /// `None` for nulls: like SQL, a unique constraint ignores rows with a null key column.
    pub fn of(value: &Value) -> Option<Self> {
        Some(match value {
            Value::Int(i) => Self::Int(*i),
            Value::Bool(b) => Self::Bool(*b),
            Value::Text(s) => Self::Text(s.clone()),
            Value::Bytes(b) => Self::Bytes(b.clone()),
            Value::Timestamp(t) => Self::Timestamp(*t),
            Value::Uuid(u) => Self::Uuid(*u),
            Value::Null | Value::Float(_) | Value::Json(_) => return None,
        })
    }

    pub fn key(row: &Row, fields: &[usize]) -> Option<Vec<Self>> {
        fields.iter().map(|&i| Self::of(&row[i])).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn field(kind: Kind, nullable: bool) -> Field {
        Field { name: "f".into(), column: "f".into(), kind, nullable, auto: false, default: None }
    }

    #[test]
    fn round_trips_msgspec_encodings() {
        let ts = field(Kind::Timestamp, false);
        let v = Value::from_json(&ts, &serde_json::json!("2026-01-02T03:04:05.5+02:00")).unwrap();
        assert_eq!(v.to_json(), serde_json::json!("2026-01-02T01:04:05.500000Z"));
        let naive = Value::from_json(&ts, &serde_json::json!("2026-01-02T03:04:05")).unwrap();
        assert_eq!(naive.to_json(), serde_json::json!("2026-01-02T03:04:05.000000Z"));
        let b = Value::from_json(&field(Kind::Bytes, false), &serde_json::json!("aGk=")).unwrap();
        assert_eq!(b, Value::Bytes(b"hi".to_vec()));
    }

    #[test]
    fn rejects_out_of_range_and_null() {
        let int = field(Kind::Int, false);
        assert!(Value::from_json(&int, &serde_json::json!(u64::MAX)).is_err());
        assert!(Value::from_json(&int, &serde_json::Value::Null).is_err());
        assert!(Value::from_json(&int, &serde_json::json!(1.5)).is_err());
        assert_eq!(Value::from_json(&field(Kind::Int, true), &serde_json::Value::Null).unwrap(), Value::Null);
    }
}
