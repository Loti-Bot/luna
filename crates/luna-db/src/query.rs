//! The Prisma-style arguments: `where` filters, `data` updates and `order_by`.

use serde_json::{Map, Value as Json};

use crate::error::{DbError, Result};
use crate::schema::{Kind, Model};
use crate::value::{Row, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CmpOp {
    Eq,
    Ne,
    Lt,
    Lte,
    Gt,
    Gte,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TextOp {
    Equals,
    Contains,
    StartsWith,
    EndsWith,
}

/// Filters follow SQL's three-valued logic on every backend: a comparison against a null
/// column is unknown, and `NOT unknown` is still unknown, so the row does not match.
#[derive(Debug, Clone, PartialEq, Default)]
pub enum Filter {
    #[default]
    All,
    And(Vec<Filter>),
    Or(Vec<Filter>),
    Not(Box<Filter>),
    Compare {
        field: usize,
        op: CmpOp,
        value: Value,
    },
    In {
        field: usize,
        values: Vec<Value>,
        negated: bool,
    },
    Null {
        field: usize,
        negated: bool,
    },
    /// Case-insensitive text matching; case-sensitive equality is a plain `Compare`.
    Text {
        field: usize,
        op: TextOp,
        value: String,
        insensitive: bool,
    },
}

impl Filter {
    pub fn parse(model: &Model, json: Option<&Json>) -> Result<Self> {
        match json {
            None | Some(Json::Null) => Ok(Self::All),
            Some(Json::Object(map)) => parse_object(model, map),
            Some(other) => Err(DbError::query(format!("where must be a mapping, got {other}"))),
        }
    }

    pub fn and(filters: Vec<Self>) -> Self {
        let mut flat: Vec<Self> = Vec::with_capacity(filters.len());
        for f in filters {
            match f {
                Self::All => {}
                Self::And(inner) => flat.extend(inner),
                other => flat.push(other),
            }
        }
        match flat.len() {
            0 => Self::All,
            1 => flat.pop().unwrap_or(Self::All),
            _ => Self::And(flat),
        }
    }

    /// The top-level `field = value` conjuncts, used to recognise unique keys and partitions.
    pub fn equalities(&self) -> Vec<(usize, &Value)> {
        match self {
            Self::Compare { field, op: CmpOp::Eq, value } => vec![(*field, value)],
            Self::And(parts) => parts.iter().flat_map(Self::equalities).collect(),
            _ => Vec::new(),
        }
    }

    /// Equality on every field of `key`, as a filter on exactly those fields.
    pub fn key(fields: &[usize], row: &Row) -> Self {
        Self::and(fields.iter().map(|&f| Self::Compare { field: f, op: CmpOp::Eq, value: row[f].clone() }).collect())
    }
}

const OPERATORS: &str = "equals, not, in, not_in, lt, lte, gt, gte, contains, starts_with, ends_with, mode";

fn parse_object(model: &Model, map: &Map<String, Json>) -> Result<Filter> {
    let mut parts = Vec::with_capacity(map.len());
    for (key, value) in map {
        let part = match key.as_str() {
            "AND" => Filter::and(each(model, value, "AND")?),
            "OR" => {
                let Json::Array(_) = value else {
                    return Err(DbError::query("OR takes a list of filters"));
                };
                Filter::Or(each(model, value, "OR")?)
            }
            "NOT" => Filter::Not(Box::new(Filter::and(each(model, value, "NOT")?))),
            name => parse_field(model, model.field(name)?, value)?,
        };
        parts.push(part);
    }
    Ok(Filter::and(parts))
}

fn each(model: &Model, value: &Json, op: &str) -> Result<Vec<Filter>> {
    match value {
        Json::Object(m) => Ok(vec![parse_object(model, m)?]),
        Json::Array(items) => items
            .iter()
            .map(|item| match item {
                Json::Object(m) => parse_object(model, m),
                other => Err(DbError::query(format!("{op} entries must be mappings, got {other}"))),
            })
            .collect(),
        other => Err(DbError::query(format!("{op} takes a filter or a list of filters, got {other}"))),
    }
}

fn parse_field(model: &Model, field: usize, value: &Json) -> Result<Filter> {
    match value {
        Json::Object(ops) => parse_operators(model, field, ops),
        _ => equals(model, field, value, false),
    }
}

fn equals(model: &Model, field: usize, value: &Json, insensitive: bool) -> Result<Filter> {
    let f = &model.fields[field];
    if value.is_null() {
        return Ok(Filter::Null { field, negated: false });
    }
    if f.kind == Kind::Json {
        return Err(DbError::query(format!("{} is stored as JSON and can only be compared with None", f.name)));
    }
    let value = operand(model, field, value)?;
    Ok(match (insensitive, value) {
        (true, Value::Text(s)) => Filter::Text { field, op: TextOp::Equals, value: s, insensitive: true },
        (_, value) => Filter::Compare { field, op: CmpOp::Eq, value },
    })
}

fn operand(model: &Model, field: usize, value: &Json) -> Result<Value> {
    let f = &model.fields[field];
    if value.is_null() {
        return Err(DbError::query(format!("{}: only equals and not accept None", f.name)));
    }
    Value::from_json(f, value)
}

fn parse_operators(model: &Model, field: usize, ops: &Map<String, Json>) -> Result<Filter> {
    let f = &model.fields[field];
    let insensitive = match ops.get("mode") {
        None => false,
        Some(Json::String(m)) if m == "default" => false,
        Some(Json::String(m)) if m == "insensitive" => true,
        Some(other) => return Err(DbError::query(format!("mode must be \"default\" or \"insensitive\", got {other}"))),
    };
    if insensitive && f.kind != Kind::Text {
        return Err(DbError::query(format!("{}: mode=\"insensitive\" only applies to str fields", f.name)));
    }
    let mut parts = Vec::with_capacity(ops.len());
    for (op, value) in ops {
        let part = match op.as_str() {
            "mode" => continue,
            "equals" => equals(model, field, value, insensitive)?,
            "not" => match value {
                Json::Null => Filter::Null { field, negated: true },
                Json::Object(inner) => Filter::Not(Box::new(parse_operators(model, field, inner)?)),
                v => Filter::Not(Box::new(equals(model, field, v, insensitive)?)),
            },
            "in" | "not_in" => {
                let Json::Array(items) = value else {
                    return Err(DbError::query(format!("{}: {op} takes a list", f.name)));
                };
                if f.kind == Kind::Json {
                    return Err(DbError::query(format!("{}: JSON fields cannot be used with {op}", f.name)));
                }
                let values = items.iter().map(|v| operand(model, field, v)).collect::<Result<_>>()?;
                Filter::In { field, values, negated: op == "not_in" }
            }
            "lt" | "lte" | "gt" | "gte" => {
                if !f.kind.is_ordered() {
                    return Err(DbError::query(format!(
                        "{}: {} fields cannot be compared with {op}",
                        f.name,
                        f.kind.name()
                    )));
                }
                let op = match op.as_str() {
                    "lt" => CmpOp::Lt,
                    "lte" => CmpOp::Lte,
                    "gt" => CmpOp::Gt,
                    _ => CmpOp::Gte,
                };
                Filter::Compare { field, op, value: operand(model, field, value)? }
            }
            "contains" | "starts_with" | "ends_with" => {
                if f.kind != Kind::Text {
                    return Err(DbError::query(format!("{}: {op} only applies to str fields", f.name)));
                }
                let Json::String(s) = value else {
                    return Err(DbError::query(format!("{}: {op} takes a string", f.name)));
                };
                let op = match op.as_str() {
                    "contains" => TextOp::Contains,
                    "starts_with" => TextOp::StartsWith,
                    _ => TextOp::EndsWith,
                };
                Filter::Text { field, op, value: crate::value::check_text(f, s)?.to_owned(), insensitive }
            }
            other => {
                return Err(DbError::query(format!("{}: unknown operator {other:?} (operators: {OPERATORS})", f.name)));
            }
        };
        parts.push(part);
    }
    Ok(Filter::and(parts))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Arith {
    Increment,
    Decrement,
    Multiply,
    Divide,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Change {
    Set(usize, Value),
    Arith(usize, Arith, Value),
}

impl Change {
    pub fn field(&self) -> usize {
        match self {
            Self::Set(f, _) | Self::Arith(f, _, _) => *f,
        }
    }

    pub fn is_arith(&self) -> bool {
        matches!(self, Self::Arith(..))
    }

    pub fn parse(model: &Model, json: &Json) -> Result<Vec<Self>> {
        let Json::Object(map) = json else {
            return Err(DbError::query(format!("update data must be a mapping, got {json}")));
        };
        let mut changes = Vec::with_capacity(map.len());
        for (name, value) in map {
            let field = model.field(name)?;
            let f = &model.fields[field];
            if model.primary_key().contains(&field) {
                return Err(DbError::query(format!(
                    "{name} is part of the primary key and cannot be updated; delete the record and create a new one"
                )));
            }
            let change = match value {
                Json::Object(op) if f.kind != Kind::Json => {
                    let [(op, operand)] = op.iter().collect::<Vec<_>>()[..] else {
                        return Err(DbError::query(format!(
                            "{name}: give exactly one of set, increment, decrement, multiply, divide"
                        )));
                    };
                    let arith = match op.as_str() {
                        "set" => {
                            changes.push(Self::Set(field, Value::from_json(f, operand)?));
                            continue;
                        }
                        "increment" => Arith::Increment,
                        "decrement" => Arith::Decrement,
                        "multiply" => Arith::Multiply,
                        "divide" => Arith::Divide,
                        other => return Err(DbError::query(format!("{name}: unknown update operator {other:?}"))),
                    };
                    if !f.kind.is_numeric() {
                        return Err(DbError::query(format!("{name}: {op} only applies to int and float fields")));
                    }
                    let operand = operand_for(model, field, operand)?;
                    if arith == Arith::Divide && matches!(operand, Value::Int(0) | Value::Float(0.0)) {
                        return Err(DbError::query(format!("{name}: division by zero")));
                    }
                    Self::Arith(field, arith, operand)
                }
                _ => Self::Set(field, Value::from_json(f, value)?),
            };
            changes.push(change);
        }
        Ok(changes)
    }
}

fn operand_for(model: &Model, field: usize, json: &Json) -> Result<Value> {
    let f = &model.fields[field];
    if json.is_null() {
        return Err(DbError::query(format!("{}: arithmetic needs a number", f.name)));
    }
    Value::from_json(f, json)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    Asc,
    Desc,
}

#[derive(Debug, Clone, Default)]
pub struct Find {
    pub filter: Filter,
    pub order: Vec<(usize, Direction)>,
    pub skip: u64,
    pub take: Option<u64>,
}

impl Find {
    pub fn parse_order(model: &Model, json: Option<&Json>) -> Result<Vec<(usize, Direction)>> {
        let mut order = Vec::new();
        let mut push = |map: &Map<String, Json>| -> Result<()> {
            for (name, dir) in map {
                let field = model.field(name)?;
                let f = &model.fields[field];
                if !f.kind.is_ordered() && f.kind != Kind::Bytes {
                    return Err(DbError::query(format!("{name}: {} fields cannot be sorted", f.kind.name())));
                }
                let dir = match dir.as_str() {
                    Some("asc") => Direction::Asc,
                    Some("desc") => Direction::Desc,
                    _ => {
                        return Err(DbError::query(format!(
                            "{name}: sort order must be \"asc\" or \"desc\", got {dir}"
                        )));
                    }
                };
                if !order.iter().any(|(f, _)| *f == field) {
                    order.push((field, dir));
                }
            }
            Ok(())
        };
        match json {
            None | Some(Json::Null) => {}
            Some(Json::Object(map)) => push(map)?,
            Some(Json::Array(items)) => {
                for item in items {
                    let Json::Object(map) = item else {
                        return Err(DbError::query("order_by entries must be mappings"));
                    };
                    push(map)?;
                }
            }
            Some(other) => {
                return Err(DbError::query(format!("order_by must be a mapping or a list of mappings, got {other}")));
            }
        }
        Ok(order)
    }

    /// The requested order, then the primary key, so `skip`/`take` pages are stable.
    pub fn full_order(&self, model: &Model) -> Vec<(usize, Direction)> {
        let mut order = self.order.clone();
        for &f in model.primary_key() {
            if !order.iter().any(|(o, _)| *o == f) {
                order.push((f, Direction::Asc));
            }
        }
        order
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::Schema;
    use serde_json::json;

    fn model() -> Schema {
        Schema::from_json(
            br#"{"models":[{"name":"M","table":"m","primary_key":["id"],"fields":[
                {"name":"id","column":"id","kind":"int"},
                {"name":"name","column":"name","kind":"text","nullable":true},
                {"name":"tags","column":"tags","kind":"json"}]}]}"#,
        )
        .unwrap()
    }

    #[test]
    fn parses_prisma_filters() {
        let s = model();
        let m = s.model("M").unwrap();
        let f = Filter::parse(m, Some(&json!({"id": {"gte": 3, "not": 9}, "name": null}))).unwrap();
        assert_eq!(
            f,
            Filter::And(vec![
                Filter::Compare { field: 0, op: CmpOp::Gte, value: Value::Int(3) },
                Filter::Not(Box::new(Filter::Compare { field: 0, op: CmpOp::Eq, value: Value::Int(9) })),
                Filter::Null { field: 1, negated: false },
            ])
        );
        let f = Filter::parse(m, Some(&json!({"OR": [{"name": {"contains": "a", "mode": "insensitive"}}, {"id": 1}]})))
            .unwrap();
        assert!(matches!(f, Filter::Or(ref v) if v.len() == 2));
    }

    #[test]
    fn rejects_bad_filters() {
        let s = model();
        let m = s.model("M").unwrap();
        for bad in [
            json!({"nope": 1}),
            json!({"id": {"like": 1}}),
            json!({"id": {"contains": "1"}}),
            json!({"tags": ["a"]}),
            json!({"id": {"lt": null}}),
        ] {
            assert!(Filter::parse(m, Some(&bad)).is_err(), "{bad}");
        }
    }

    #[test]
    fn parses_updates() {
        let s = model();
        let m = s.model("M").unwrap();
        assert!(Change::parse(m, &json!({"id": 2})).is_err());
        assert!(Change::parse(m, &json!({"name": {"increment": 1}})).is_err());
        let c = Change::parse(m, &json!({"tags": {"increment": 1}})).unwrap();
        assert_eq!(c, vec![Change::Set(2, Value::Json(json!({"increment": 1})))]);
    }
}
