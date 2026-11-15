//! Which part of a filter CQL can evaluate, and splitting `IN` lists the server would refuse.

use std::fmt::Write as _;

use scylla::value::CqlValue;

use super::cql::{may_be_unset, to_cql};
use super::quote;
use crate::query::{CmpOp, Filter};
use crate::schema::Model;
use crate::value::Value;

/// The part of a filter CQL can evaluate.
#[derive(Debug, Default)]
pub(super) struct Plan {
    pub(super) clause: String,
    pub(super) values: Vec<Option<CqlValue>>,
    /// Every partition key column is fixed to one value, so rows arrive in primary key order.
    pub(super) single_partition: bool,
    /// The clause is the whole filter, so the server can count on its own.
    pub(super) exact: bool,
}

fn conjuncts(filter: &Filter) -> Vec<&Filter> {
    match filter {
        Filter::All => Vec::new(),
        Filter::And(parts) => parts.iter().collect(),
        other => vec![other],
    }
}

pub(super) fn plan(model: &Model, filter: &Filter) -> Plan {
    let parts = conjuncts(filter);
    let eq = |field: usize| {
        parts.iter().position(|p| matches!(p, Filter::Compare { field: f, op: CmpOp::Eq, .. } if *f == field))
    };
    let mut used = Vec::new();
    let mut single = true;
    for &col in &model.partition {
        if let Some(i) = eq(col) {
            used.push(i);
        } else if let Some(i) = parts.iter().position(
            |p| matches!(p, Filter::In { field, negated: false, values } if *field == col && !values.is_empty()),
        ) {
            used.push(i);
            single = false;
        } else {
            used.clear();
            break;
        }
    }
    if used.is_empty() {
        // No partition restriction: fall back to one equality on a secondary index. Not for a
        // field's default, though: rows written before push() added the column hold null there,
        // read as the default, and are missing from the index.
        let unset_default = |i: usize| match parts[i] {
            Filter::Compare { field, value, .. } => may_be_unset(model, *field, value),
            _ => false,
        };
        if let Some(i) = model.indexes.iter().find_map(|idx| eq(idx[0]).filter(|&i| !unset_default(i))) {
            used.push(i);
        }
        single = false;
    } else {
        for &col in &model.primary_key()[model.partition.len()..] {
            match eq(col) {
                Some(i) => used.push(i),
                None => break,
            }
        }
    }
    let mut out =
        Plan { single_partition: single && !used.is_empty(), exact: used.len() == parts.len(), ..Plan::default() };
    for (n, &i) in used.iter().enumerate() {
        out.clause.push_str(if n == 0 { " WHERE " } else { " AND " });
        match parts[i] {
            Filter::Compare { field, value, .. } => {
                let _ = write!(out.clause, "{} = ?", quote(&model.fields[*field].column));
                out.values.push(to_cql(value));
            }
            Filter::In { field, values, .. } => {
                let marks = vec!["?"; values.len()].join(", ");
                let _ = write!(out.clause, "{} IN ({marks})", quote(&model.fields[*field].column));
                out.values.extend(values.iter().map(to_cql));
            }
            _ => unreachable!("only equalities and IN are planned"),
        }
    }
    out
}

/// Scylla's default `max_partition_key_restrictions_per_query`: a query naming more partitions
/// than this is refused.
const MAX_PARTITION_KEYS: usize = 100;

fn distinct(values: &[Value]) -> Vec<Value> {
    let mut out: Vec<Value> = Vec::with_capacity(values.len());
    for v in values {
        if !out.contains(v) {
            out.push(v.clone());
        }
    }
    out
}

/// Splits the largest top-level `IN` on a partition key column, when the plan would send more
/// than [`MAX_PARTITION_KEYS`] partitions, into filters that each stay under the limit.
/// The chunks hold distinct values, so the row sets are disjoint.
pub(super) fn split_partition_in(model: &Model, filter: &Filter) -> Option<Vec<Filter>> {
    let parts = conjuncts(filter);
    let mut widths = Vec::with_capacity(model.partition.len());
    for &col in &model.partition {
        let width = parts.iter().enumerate().find_map(|(i, p)| match p {
            Filter::Compare { field, op: CmpOp::Eq, .. } if *field == col => Some((i, 1)),
            Filter::In { field, values, negated: false } if *field == col && !values.is_empty() => {
                Some((i, values.len()))
            }
            _ => None,
        });
        // Without a restriction on every partition column, the plan does not use them.
        widths.push(width?);
    }
    let product = widths.iter().fold(1_usize, |acc, (_, n)| acc.saturating_mul(*n));
    if product <= MAX_PARTITION_KEYS {
        return None;
    }
    let &(at, width) = widths.iter().max_by_key(|(_, n)| *n)?;
    let Filter::In { field, values, .. } = parts[at] else { return None };
    let chunk = (MAX_PARTITION_KEYS / (product / width).max(1)).max(1);
    Some(
        distinct(values)
            .chunks(chunk)
            .map(|c| {
                let mut each: Vec<Filter> = parts.iter().map(|p| (*p).clone()).collect();
                each[at] = Filter::In { field: *field, values: c.to_vec(), negated: false };
                Filter::and(each)
            })
            .collect(),
    )
}

/// Rewrites a top-level `field IN (a, b)` on an indexed field into one filter per value.
pub(super) fn split_indexed_in(model: &Model, filter: &Filter) -> Option<Vec<Filter>> {
    let parts = conjuncts(filter);
    let (at, field, values) = parts.iter().enumerate().find_map(|(i, p)| match p {
        Filter::In { field, values, negated: false } if model.indexes.iter().any(|idx| idx[0] == *field) => {
            Some((i, *field, values))
        }
        _ => None,
    })?;
    Some(
        distinct(values)
            .into_iter()
            .map(|v| {
                let mut each: Vec<Filter> = parts.iter().map(|p| (*p).clone()).collect();
                each[at] = Filter::Compare { field, op: CmpOp::Eq, value: v };
                Filter::and(each)
            })
            .collect(),
    )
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
    fn plans_partition_and_clustering_prefix() {
        let s = schema();
        let m = s.model("Warn").unwrap();
        let f = Filter::parse(m, Some(&json!({"guild_id": 1, "user_id": 2, "reason": {"contains": "x"}}))).unwrap();
        let p = plan(m, &f);
        assert_eq!(p.clause, r#" WHERE "guild_id" = ? AND "user_id" = ?"#);
        assert!(p.single_partition && !p.exact);
    }

    #[test]
    fn falls_back_to_an_index_then_a_scan() {
        let s = schema();
        let m = s.model("Warn").unwrap();
        let p = plan(m, &Filter::parse(m, Some(&json!({"moderator": 5}))).unwrap());
        assert_eq!(p.clause, r#" WHERE "moderator" = ?"#);
        assert!(!p.single_partition && p.exact);
        let p = plan(m, &Filter::parse(m, Some(&json!({"user_id": 2}))).unwrap());
        assert!(p.clause.is_empty() && !p.exact);
        let p = plan(m, &Filter::parse(m, Some(&json!({"guild_id": {"in": [1, 2]}}))).unwrap());
        assert_eq!(p.clause, r#" WHERE "guild_id" IN (?, ?)"#);
        assert!(!p.single_partition);
    }

    #[test]
    fn splits_partition_key_lists_over_the_server_limit() {
        let s = schema();
        let m = s.model("Warn").unwrap();
        let few = Filter::parse(m, Some(&json!({"guild_id": {"in": (0..100).collect::<Vec<_>>()}}))).unwrap();
        assert!(split_partition_in(m, &few).is_none());
        let ids: Vec<i64> = (0..250).chain(0..10).collect();
        let many = Filter::parse(m, Some(&json!({"guild_id": {"in": ids}, "reason": "x"}))).unwrap();
        let split = split_partition_in(m, &many).unwrap();
        let sizes: Vec<usize> = split
            .iter()
            .map(|f| match conjuncts(f)[0] {
                Filter::In { values, .. } => values.len(),
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(sizes, [100, 100, 50], "duplicates dropped, other conditions kept");
        assert!(split.iter().all(|f| conjuncts(f).len() == 2));
        let unplanned = Filter::parse(m, Some(&json!({"user_id": {"in": (0..500).collect::<Vec<_>>()}}))).unwrap();
        assert!(split_partition_in(m, &unplanned).is_none(), "only lists the plan would send");
    }

    #[test]
    fn a_default_is_not_looked_up_in_the_index() {
        let s = Schema::from_json(
            br#"{"models":[{"name":"P","table":"p","primary_key":["id"],"indexes":[["level"]],"fields":[
                {"name":"id","column":"id","kind":"int"},
                {"name":"level","column":"level","kind":"int","default":1}]}]}"#,
        )
        .unwrap();
        let m = s.model("P").unwrap();
        let p = plan(m, &Filter::parse(m, Some(&json!({"level": 5}))).unwrap());
        assert_eq!(p.clause, r#" WHERE "level" = ?"#);
        let p = plan(m, &Filter::parse(m, Some(&json!({"level": 1}))).unwrap());
        assert!(p.clause.is_empty() && !p.exact, "rows from before push() hold null, not 1");
    }
}
