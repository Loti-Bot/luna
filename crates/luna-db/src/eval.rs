//! Filters, sorting and updates evaluated in Rust: the whole engine for the JSON and memory
//! backends, and the part of a Scylla query that CQL cannot express.

use std::cmp::Ordering;

use crate::casefold;
use crate::error::{DbError, Result};
use crate::query::{Arith, Change, CmpOp, Direction, Filter, Find, TextOp};
use crate::schema::Model;
use crate::value::{Row, Value};

/// SQL's three-valued result: `None` is unknown and does not match.
pub fn eval(filter: &Filter, row: &Row) -> Option<bool> {
    match filter {
        Filter::All => Some(true),
        Filter::And(parts) => {
            let mut unknown = false;
            for p in parts {
                match eval(p, row) {
                    Some(false) => return Some(false),
                    None => unknown = true,
                    Some(true) => {}
                }
            }
            if unknown { None } else { Some(true) }
        }
        Filter::Or(parts) => {
            let mut unknown = false;
            for p in parts {
                match eval(p, row) {
                    Some(true) => return Some(true),
                    None => unknown = true,
                    Some(false) => {}
                }
            }
            if unknown { None } else { Some(false) }
        }
        Filter::Not(inner) => eval(inner, row).map(|b| !b),
        Filter::Null { field, negated } => Some(row[*field].is_null() != *negated),
        Filter::Compare { field, op, value } => {
            let ord = row[*field].compare(value)?;
            Some(match op {
                CmpOp::Eq => ord == Ordering::Equal,
                CmpOp::Ne => ord != Ordering::Equal,
                CmpOp::Lt => ord == Ordering::Less,
                CmpOp::Lte => ord != Ordering::Greater,
                CmpOp::Gt => ord == Ordering::Greater,
                CmpOp::Gte => ord != Ordering::Less,
            })
        }
        Filter::In { field, values, negated } => {
            let cell = &row[*field];
            if cell.is_null() {
                return None;
            }
            let found = values.iter().any(|v| cell.compare(v) == Some(Ordering::Equal));
            Some(found != *negated)
        }
        Filter::Text { field, op, value, insensitive } => {
            let Value::Text(cell) = &row[*field] else { return None };
            let (cell, value) = if *insensitive {
                (casefold::fold_str(cell), casefold::fold_str(value))
            } else {
                (cell.clone(), value.clone())
            };
            Some(match op {
                TextOp::Equals => cell == value,
                TextOp::Contains => cell.contains(&value),
                TextOp::StartsWith => cell.starts_with(&value),
                TextOp::EndsWith => cell.ends_with(&value),
            })
        }
    }
}

pub fn matches(filter: &Filter, row: &Row) -> bool {
    eval(filter, row) == Some(true)
}

pub fn compare_rows(order: &[(usize, Direction)], a: &Row, b: &Row) -> Ordering {
    for &(field, dir) in order {
        let ord = a[field].sort_cmp(&b[field]);
        let ord = if dir == Direction::Desc { ord.reverse() } else { ord };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

/// Sorts the matching rows and applies `skip`/`take`.
pub fn page(model: &Model, find: &Find, mut rows: Vec<Row>) -> Vec<Row> {
    let order = find.full_order(model);
    rows.sort_by(|a, b| compare_rows(&order, a, b));
    let skip = usize::try_from(find.skip).unwrap_or(usize::MAX);
    let take = find.take.map_or(usize::MAX, |t| usize::try_from(t).unwrap_or(usize::MAX));
    rows.into_iter().skip(skip).take(take).collect()
}

/// Applies `changes` to a copy of `row`. Arithmetic on a null column leaves it null, as SQL does.
pub fn apply(model: &Model, row: &Row, changes: &[Change]) -> Result<Row> {
    let mut out = row.clone();
    for change in changes {
        match change {
            Change::Set(f, v) => out[*f] = v.clone(),
            Change::Arith(f, op, operand) => out[*f] = arith(&model.fields[*f].name, &row[*f], *op, operand)?,
        }
    }
    Ok(out)
}

fn arith(name: &str, current: &Value, op: Arith, operand: &Value) -> Result<Value> {
    let overflow = || DbError::query(format!("{name}: the result does not fit in a 64-bit integer"));
    Ok(match (current, operand) {
        (Value::Null, _) => Value::Null,
        (Value::Int(a), Value::Int(b)) => Value::Int(
            match op {
                Arith::Increment => a.checked_add(*b),
                Arith::Decrement => a.checked_sub(*b),
                Arith::Multiply => a.checked_mul(*b),
                Arith::Divide => a.checked_div(*b),
            }
            .ok_or_else(overflow)?,
        ),
        (Value::Float(a), b) => {
            let b = match b {
                Value::Float(b) => *b,
                #[expect(clippy::cast_precision_loss)]
                Value::Int(b) => *b as f64,
                _ => return Err(DbError::query(format!("{name}: arithmetic needs a number"))),
            };
            let result = match op {
                Arith::Increment => a + b,
                Arith::Decrement => a - b,
                Arith::Multiply => a * b,
                Arith::Divide => a / b,
            };
            // Postgres refuses an infinite float, and JSON cannot carry one back.
            if !result.is_finite() {
                return Err(DbError::query(format!("{name}: the result does not fit in a 64-bit float")));
            }
            // No negative zero, as in `Value::from_json`.
            Value::Float(result + 0.0)
        }
        _ => return Err(DbError::query(format!("{name}: arithmetic needs a number"))),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn follows_three_valued_logic() {
        let row = vec![Value::Null, Value::Int(5)];
        let null_eq = Filter::Compare { field: 0, op: CmpOp::Eq, value: Value::Int(1) };
        assert_eq!(eval(&null_eq, &row), None);
        assert_eq!(eval(&Filter::Not(Box::new(null_eq.clone())), &row), None);
        let five = Filter::Compare { field: 1, op: CmpOp::Eq, value: Value::Int(5) };
        assert_eq!(eval(&Filter::Or(vec![null_eq.clone(), five.clone()]), &row), Some(true));
        assert_eq!(eval(&Filter::And(vec![null_eq, five]), &row), None);
    }

    #[test]
    fn sorts_nulls_last_ascending() {
        let order = [(0, Direction::Asc)];
        let mut rows = vec![vec![Value::Null], vec![Value::Int(2)], vec![Value::Int(1)]];
        rows.sort_by(|a, b| compare_rows(&order, a, b));
        assert_eq!(rows, vec![vec![Value::Int(1)], vec![Value::Int(2)], vec![Value::Null]]);
    }
}
