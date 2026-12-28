//! Filters, sorting and updates evaluated in Rust, for backends that cannot run them themselves.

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
        Filter::And(parts) => eval_parts(parts, row, false),
        Filter::Or(parts) => eval_parts(parts, row, true),
        Filter::Not(inner) => eval(inner, row).map(|matched| !matched),
        Filter::Null { field, negated } => Some(row[*field].is_null() != *negated),
        Filter::Compare { field, op, value } => {
            let ordering = row[*field].compare(value)?;
            Some(match op {
                CmpOp::Eq => ordering.is_eq(),
                CmpOp::Ne => ordering.is_ne(),
                CmpOp::Lt => ordering.is_lt(),
                CmpOp::Lte => ordering.is_le(),
                CmpOp::Gt => ordering.is_gt(),
                CmpOp::Gte => ordering.is_ge(),
            })
        }
        Filter::In { field, values, negated } => {
            let cell = &row[*field];
            if cell.is_null() {
                return None;
            }

            let is_listed = values.iter().any(|value| cell.compare(value) == Some(Ordering::Equal));
            Some(is_listed != *negated)
        }
        Filter::Text { field, op, value, insensitive } => {
            let Value::Text(cell) = &row[*field] else { return None };
            if *insensitive {
                return Some(matches_text(*op, &casefold::fold_str(cell), &casefold::fold_str(value)));
            }

            Some(matches_text(*op, cell, value))
        }
    }
}

/// `decisive` settles the group on its own: `false` for AND, `true` for OR.
fn eval_parts(parts: &[Filter], row: &Row, decisive: bool) -> Option<bool> {
    let mut has_unknown = false;
    for part in parts {
        match eval(part, row) {
            Some(matched) if matched == decisive => return Some(decisive),
            Some(_) => {}
            None => has_unknown = true,
        }
    }

    (!has_unknown).then_some(!decisive)
}

fn matches_text(op: TextOp, cell: &str, pattern: &str) -> bool {
    match op {
        TextOp::Equals => cell == pattern,
        TextOp::Contains => cell.contains(pattern),
        TextOp::StartsWith => cell.starts_with(pattern),
        TextOp::EndsWith => cell.ends_with(pattern),
    }
}

pub fn matches(filter: &Filter, row: &Row) -> bool {
    eval(filter, row) == Some(true)
}

pub fn compare_rows(order: &[(usize, Direction)], left: &Row, right: &Row) -> Ordering {
    for &(field, direction) in order {
        let ascending = left[field].sort_cmp(&right[field]);
        let ordering = if direction == Direction::Desc { ascending.reverse() } else { ascending };
        if ordering.is_ne() {
            return ordering;
        }
    }

    Ordering::Equal
}

/// Sorts the matching rows and applies `skip`/`take`.
pub fn page(model: &Model, find: &Find, mut rows: Vec<Row>) -> Vec<Row> {
    let order = find.full_order(model);
    rows.sort_by(|left, right| compare_rows(&order, left, right));

    let skip = usize::try_from(find.skip).unwrap_or(usize::MAX);
    let take = find.take.map_or(usize::MAX, |take| usize::try_from(take).unwrap_or(usize::MAX));
    rows.into_iter().skip(skip).take(take).collect()
}

/// Arithmetic reads the old `row`, and leaves a null column null, as SQL does.
pub fn apply(model: &Model, row: &Row, changes: &[Change]) -> Result<Row> {
    let mut updated = row.clone();
    for change in changes {
        match change {
            Change::Set(field, value) => updated[*field] = value.clone(),
            Change::Arith(field, op, operand) => {
                updated[*field] = arith(&model.fields[*field].name, &row[*field], *op, operand)?;
            }
        }
    }

    Ok(updated)
}

fn arith(name: &str, current: &Value, op: Arith, operand: &Value) -> Result<Value> {
    match (current, operand) {
        (Value::Null, _) => Ok(Value::Null),
        (Value::Int(current), Value::Int(operand)) => match op {
            Arith::Increment => current.checked_add(*operand),
            Arith::Decrement => current.checked_sub(*operand),
            Arith::Multiply => current.checked_mul(*operand),
            Arith::Divide => current.checked_div(*operand),
        }
        .map(Value::Int)
        .ok_or_else(|| DbError::query(format!("{name}: the result does not fit in a 64-bit integer"))),
        (Value::Float(current), Value::Float(operand)) => float_arith(name, *current, op, *operand),
        #[expect(clippy::cast_precision_loss, reason = "SQL converts the integer operand to a float too")]
        (Value::Float(current), Value::Int(operand)) => float_arith(name, *current, op, *operand as f64),
        _ => Err(DbError::query(format!("{name}: arithmetic needs a number"))),
    }
}

fn float_arith(name: &str, current: f64, op: Arith, operand: f64) -> Result<Value> {
    let result = match op {
        Arith::Increment => current + operand,
        Arith::Decrement => current - operand,
        Arith::Multiply => current * operand,
        Arith::Divide => current / operand,
    };

    // Postgres refuses an infinite float, and JSON cannot carry one back.
    if !result.is_finite() {
        return Err(DbError::query(format!("{name}: the result does not fit in a 64-bit float")));
    }

    // No negative zero, as in `Value::from_json`.
    Ok(Value::Float(result + 0.0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn follows_three_valued_logic() {
        let row = vec![Value::Null, Value::Int(5)];
        let is_one = Filter::Compare { field: 0, op: CmpOp::Eq, value: Value::Int(1) };
        assert_eq!(eval(&is_one, &row), None);
        assert_eq!(eval(&Filter::Not(Box::new(is_one.clone())), &row), None);

        let is_five = Filter::Compare { field: 1, op: CmpOp::Eq, value: Value::Int(5) };
        assert_eq!(eval(&Filter::Or(vec![is_one.clone(), is_five.clone()]), &row), Some(true));
        assert_eq!(eval(&Filter::And(vec![is_one, is_five]), &row), None);
    }

    #[test]
    fn sorts_nulls_last_ascending() {
        let order = [(0, Direction::Asc)];
        let mut rows = vec![vec![Value::Null], vec![Value::Int(2)], vec![Value::Int(1)]];
        rows.sort_by(|left, right| compare_rows(&order, left, right));
        assert_eq!(rows, vec![vec![Value::Int(1)], vec![Value::Int(2)], vec![Value::Null]]);
    }
}
