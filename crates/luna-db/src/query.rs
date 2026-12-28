//! The Prisma-style arguments: `where` filters, `data` updates and `order_by`.

use serde_json::{Map, Value as Json};

use crate::error::{DbError, Result};
use crate::schema::{Field, Kind, Model};
use crate::value::{Row, Value, check_text};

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
    /// Case-sensitive equality is a plain `Compare` instead.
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
        let mut parts: Vec<Self> = Vec::with_capacity(filters.len());
        for filter in filters {
            match filter {
                Self::All => {}
                Self::And(inner) => parts.extend(inner),
                other => parts.push(other),
            }
        }

        match parts.len() {
            0 => Self::All,
            1 => parts.pop().unwrap_or(Self::All),
            _ => Self::And(parts),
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

    pub fn key(fields: &[usize], row: &Row) -> Self {
        Self::and(
            fields.iter().map(|&field| Self::Compare { field, op: CmpOp::Eq, value: row[field].clone() }).collect(),
        )
    }
}

fn parse_object(model: &Model, filters: &Map<String, Json>) -> Result<Filter> {
    let mut parts = Vec::with_capacity(filters.len());
    for (key, json) in filters {
        let part = match key.as_str() {
            "AND" => Filter::and(parse_list(model, json, "AND")?),
            "OR" if !json.is_array() => return Err(DbError::query("OR takes a list of filters")),
            "OR" => Filter::Or(parse_list(model, json, "OR")?),
            "NOT" => Filter::Not(Box::new(Filter::and(parse_list(model, json, "NOT")?))),
            name => parse_field(model, model.field(name)?, json)?,
        };
        parts.push(part);
    }

    Ok(Filter::and(parts))
}

fn parse_list(model: &Model, json: &Json, combinator: &str) -> Result<Vec<Filter>> {
    match json {
        Json::Object(filters) => Ok(vec![parse_object(model, filters)?]),
        Json::Array(entries) => entries
            .iter()
            .map(|entry| match entry {
                Json::Object(filters) => parse_object(model, filters),
                other => Err(DbError::query(format!("{combinator} entries must be mappings, got {other}"))),
            })
            .collect(),
        other => Err(DbError::query(format!("{combinator} takes a filter or a list of filters, got {other}"))),
    }
}

fn parse_field(model: &Model, field: usize, json: &Json) -> Result<Filter> {
    match json {
        Json::Object(operators) => parse_operators(model, field, operators),
        _ => parse_equals(model, field, json, false),
    }
}

fn parse_equals(model: &Model, field: usize, json: &Json, insensitive: bool) -> Result<Filter> {
    if json.is_null() {
        return Ok(Filter::Null { field, negated: false });
    }

    let definition = &model.fields[field];
    if definition.kind == Kind::Json {
        return Err(DbError::query(format!(
            "{} is stored as JSON and can only be compared with None",
            definition.name
        )));
    }

    Ok(match parse_operand(definition, json)? {
        Value::Text(value) if insensitive => Filter::Text { field, op: TextOp::Equals, value, insensitive },
        value => Filter::Compare { field, op: CmpOp::Eq, value },
    })
}

fn parse_operand(definition: &Field, json: &Json) -> Result<Value> {
    if json.is_null() {
        return Err(DbError::query(format!("{}: only equals and not accept None", definition.name)));
    }

    Value::from_json(definition, json)
}

fn parse_operators(model: &Model, field: usize, operators: &Map<String, Json>) -> Result<Filter> {
    let insensitive = match operators.get("mode") {
        None => false,
        Some(Json::String(mode)) if mode == "default" => false,
        Some(Json::String(mode)) if mode == "insensitive" => true,
        Some(other) => return Err(DbError::query(format!("mode must be \"default\" or \"insensitive\", got {other}"))),
    };

    let definition = &model.fields[field];
    if insensitive && definition.kind != Kind::Text {
        return Err(DbError::query(format!("{}: mode=\"insensitive\" only applies to str fields", definition.name)));
    }

    let mut parts = Vec::with_capacity(operators.len());
    for (operator, json) in operators {
        let part = match operator.as_str() {
            "mode" => continue,
            "equals" => parse_equals(model, field, json, insensitive)?,
            "not" => match json {
                Json::Null => Filter::Null { field, negated: true },
                Json::Object(inner) => Filter::Not(Box::new(parse_operators(model, field, inner)?)),
                other => Filter::Not(Box::new(parse_equals(model, field, other, insensitive)?)),
            },
            "in" | "not_in" => parse_membership(model, field, operator, json)?,
            "lt" | "lte" | "gt" | "gte" => parse_comparison(model, field, operator, json)?,
            "contains" | "starts_with" | "ends_with" => {
                let (op, value) = parse_text_match(definition, operator, json)?;
                Filter::Text { field, op, value, insensitive }
            }
            other => {
                return Err(DbError::query(format!(
                    "{}: unknown operator {other:?} (operators: equals, not, in, not_in, lt, lte, gt, gte, contains, starts_with, ends_with, mode)",
                    definition.name
                )));
            }
        };
        parts.push(part);
    }

    Ok(Filter::and(parts))
}

fn parse_membership(model: &Model, field: usize, operator: &str, json: &Json) -> Result<Filter> {
    let definition = &model.fields[field];
    let Json::Array(operands) = json else {
        return Err(DbError::query(format!("{}: {operator} takes a list", definition.name)));
    };
    if definition.kind == Kind::Json {
        return Err(DbError::query(format!("{}: JSON fields cannot be used with {operator}", definition.name)));
    }

    let values = operands.iter().map(|operand| parse_operand(definition, operand)).collect::<Result<_>>()?;
    Ok(Filter::In { field, values, negated: operator == "not_in" })
}

fn parse_comparison(model: &Model, field: usize, operator: &str, json: &Json) -> Result<Filter> {
    let definition = &model.fields[field];
    if !definition.kind.is_ordered() {
        return Err(DbError::query(format!(
            "{}: {} fields cannot be compared with {operator}",
            definition.name,
            definition.kind.name()
        )));
    }

    let op = match operator {
        "lt" => CmpOp::Lt,
        "lte" => CmpOp::Lte,
        "gt" => CmpOp::Gt,
        _ => CmpOp::Gte,
    };
    Ok(Filter::Compare { field, op, value: parse_operand(definition, json)? })
}

fn parse_text_match(definition: &Field, operator: &str, json: &Json) -> Result<(TextOp, String)> {
    if definition.kind != Kind::Text {
        return Err(DbError::query(format!("{}: {operator} only applies to str fields", definition.name)));
    }
    let Json::String(pattern) = json else {
        return Err(DbError::query(format!("{}: {operator} takes a string", definition.name)));
    };

    let op = match operator {
        "contains" => TextOp::Contains,
        "starts_with" => TextOp::StartsWith,
        _ => TextOp::EndsWith,
    };
    Ok((op, check_text(definition, pattern)?.to_owned()))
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
            Self::Set(field, _) | Self::Arith(field, _, _) => *field,
        }
    }

    pub fn is_arith(&self) -> bool {
        matches!(self, Self::Arith(..))
    }

    pub fn parse(model: &Model, json: &Json) -> Result<Vec<Self>> {
        let Json::Object(updates) = json else {
            return Err(DbError::query(format!("update data must be a mapping, got {json}")));
        };

        let mut changes = Vec::with_capacity(updates.len());
        for (name, update) in updates {
            let field = model.field(name)?;
            if model.primary_key().contains(&field) {
                return Err(DbError::query(format!(
                    "{name} is part of the primary key and cannot be updated; delete the record and create a new one"
                )));
            }

            let definition = &model.fields[field];
            changes.push(match update {
                Json::Object(operators) if definition.kind != Kind::Json => {
                    Self::parse_operator(definition, field, operators)?
                }
                _ => Self::Set(field, Value::from_json(definition, update)?),
            });
        }

        Ok(changes)
    }

    fn parse_operator(definition: &Field, field: usize, operators: &Map<String, Json>) -> Result<Self> {
        let name = &definition.name;
        let [(operator, operand)] = operators.iter().collect::<Vec<_>>()[..] else {
            return Err(DbError::query(format!(
                "{name}: give exactly one of set, increment, decrement, multiply, divide"
            )));
        };

        let arith = match operator.as_str() {
            "set" => return Ok(Self::Set(field, Value::from_json(definition, operand)?)),
            "increment" => Arith::Increment,
            "decrement" => Arith::Decrement,
            "multiply" => Arith::Multiply,
            "divide" => Arith::Divide,
            other => return Err(DbError::query(format!("{name}: unknown update operator {other:?}"))),
        };
        if !definition.kind.is_numeric() {
            return Err(DbError::query(format!("{name}: {operator} only applies to int and float fields")));
        }
        if operand.is_null() {
            return Err(DbError::query(format!("{name}: arithmetic needs a number")));
        }

        let operand = Value::from_json(definition, operand)?;
        if arith == Arith::Divide && matches!(operand, Value::Int(0) | Value::Float(0.0)) {
            return Err(DbError::query(format!("{name}: division by zero")));
        }

        Ok(Self::Arith(field, arith, operand))
    }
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
        match json {
            None | Some(Json::Null) => {}
            Some(Json::Object(directions)) => push_order(model, directions, &mut order)?,
            Some(Json::Array(entries)) => {
                for entry in entries {
                    let Json::Object(directions) = entry else {
                        return Err(DbError::query("order_by entries must be mappings"));
                    };
                    push_order(model, directions, &mut order)?;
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
        for &field in model.primary_key() {
            if !order.iter().any(|(ordered, _)| *ordered == field) {
                order.push((field, Direction::Asc));
            }
        }

        order
    }
}

/// The first mention of a field wins.
fn push_order(model: &Model, directions: &Map<String, Json>, order: &mut Vec<(usize, Direction)>) -> Result<()> {
    for (name, json) in directions {
        let field = model.field(name)?;
        let kind = model.fields[field].kind;
        if !kind.is_ordered() && kind != Kind::Bytes {
            return Err(DbError::query(format!("{name}: {} fields cannot be sorted", kind.name())));
        }

        let direction = match json.as_str() {
            Some("asc") => Direction::Asc,
            Some("desc") => Direction::Desc,
            _ => {
                return Err(DbError::query(format!("{name}: sort order must be \"asc\" or \"desc\", got {json}")));
            }
        };
        if !order.iter().any(|(ordered, _)| *ordered == field) {
            order.push((field, direction));
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::Schema;
    use serde_json::json;

    fn schema() -> Schema {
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
        let schema = schema();
        let model = schema.model("M").unwrap();

        let filter = Filter::parse(model, Some(&json!({"id": {"gte": 3, "not": 9}, "name": null}))).unwrap();
        assert_eq!(
            filter,
            Filter::And(vec![
                Filter::Compare { field: 0, op: CmpOp::Gte, value: Value::Int(3) },
                Filter::Not(Box::new(Filter::Compare { field: 0, op: CmpOp::Eq, value: Value::Int(9) })),
                Filter::Null { field: 1, negated: false },
            ])
        );

        let either = json!({"OR": [{"name": {"contains": "a", "mode": "insensitive"}}, {"id": 1}]});
        let filter = Filter::parse(model, Some(&either)).unwrap();
        assert!(matches!(filter, Filter::Or(ref parts) if parts.len() == 2));
    }

    #[test]
    fn rejects_bad_filters() {
        let schema = schema();
        let model = schema.model("M").unwrap();
        for bad in [
            json!({"nope": 1}),
            json!({"id": {"like": 1}}),
            json!({"id": {"contains": "1"}}),
            json!({"tags": ["a"]}),
            json!({"id": {"lt": null}}),
        ] {
            assert!(Filter::parse(model, Some(&bad)).is_err(), "{bad}");
        }
    }

    #[test]
    fn parses_updates() {
        let schema = schema();
        let model = schema.model("M").unwrap();
        assert!(Change::parse(model, &json!({"id": 2})).is_err());
        assert!(Change::parse(model, &json!({"name": {"increment": 1}})).is_err());

        let changes = Change::parse(model, &json!({"tags": {"increment": 1}})).unwrap();
        assert_eq!(changes, vec![Change::Set(2, Value::Json(json!({"increment": 1})))]);
    }
}
