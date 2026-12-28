//! The part of a filter CQL can evaluate, and splitting `IN` lists the server would refuse.

use std::fmt::Write as _;

use scylla::value::CqlValue;

use super::cql::{may_be_unset, to_cql};
use super::quote;
use crate::query::{CmpOp, Filter};
use crate::schema::Model;
use crate::value::Value;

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

fn equality_position(parts: &[&Filter], column: usize) -> Option<usize> {
    parts.iter().position(|part| matches!(part, Filter::Compare { field, op: CmpOp::Eq, .. } if *field == column))
}

fn in_position(parts: &[&Filter], column: usize) -> Option<usize> {
    parts.iter().position(
        |part| matches!(part, Filter::In { field, negated: false, values } if *field == column && !values.is_empty()),
    )
}

/// Positions of the parts that restrict the partition key; `None` unless they cover all of it.
fn partition_positions(model: &Model, parts: &[&Filter]) -> Option<Vec<usize>> {
    model
        .partition
        .iter()
        .map(|&column| equality_position(parts, column).or_else(|| in_position(parts, column)))
        .collect()
}

/// Position of an equality on an indexed column. Not for a field's default: rows written before
/// `push()` added the column hold null there, read as the default, and are missing from the index.
fn indexed_position(model: &Model, parts: &[&Filter]) -> Option<usize> {
    let is_in_index = |position: &usize| match parts[*position] {
        Filter::Compare { field, value, .. } => !may_be_unset(model, *field, value),
        _ => true,
    };

    model.indexes.iter().find_map(|index| equality_position(parts, index[0]).filter(is_in_index))
}

pub(super) fn plan(model: &Model, filter: &Filter) -> Plan {
    let parts = conjuncts(filter);

    let mut single_partition = false;
    let positions: Vec<usize> = if let Some(mut positions) = partition_positions(model, &parts) {
        single_partition = positions.iter().all(|&position| matches!(parts[position], Filter::Compare { .. }));

        let clustering_columns = &model.primary_key()[model.partition.len()..];
        positions.extend(clustering_columns.iter().map_while(|&column| equality_position(&parts, column)));
        positions
    } else {
        indexed_position(model, &parts).into_iter().collect()
    };

    let mut plan = Plan { single_partition, exact: positions.len() == parts.len(), ..Plan::default() };
    for (index, &position) in positions.iter().enumerate() {
        plan.clause.push_str(if index == 0 { " WHERE " } else { " AND " });
        match parts[position] {
            Filter::Compare { field, value, .. } => {
                let _ = write!(plan.clause, "{} = ?", quote(&model.fields[*field].column));
                plan.values.push(to_cql(value));
            }
            Filter::In { field, values, .. } => {
                let markers = vec!["?"; values.len()].join(", ");
                let _ = write!(plan.clause, "{} IN ({markers})", quote(&model.fields[*field].column));
                plan.values.extend(values.iter().map(to_cql));
            }
            _ => unreachable!("only equalities and IN are planned"),
        }
    }

    plan
}

/// Scylla's default `max_partition_key_restrictions_per_query`: a query naming more partitions
/// than this is refused.
const MAX_PARTITION_KEYS: usize = 100;

fn distinct(values: &[Value]) -> Vec<Value> {
    let mut unique: Vec<Value> = Vec::with_capacity(values.len());
    for value in values {
        if !unique.contains(value) {
            unique.push(value.clone());
        }
    }

    unique
}

/// The conjunction of `parts` with the one at `position` swapped for `replacement`.
fn with_part(parts: &[&Filter], position: usize, replacement: Filter) -> Filter {
    let mut replaced: Vec<Filter> = parts.iter().copied().cloned().collect();
    replaced[position] = replacement;

    Filter::and(replaced)
}

/// Splits the largest top-level `IN` on a partition key column, when the plan would send more
/// than [`MAX_PARTITION_KEYS`] partitions, into filters that each stay under the limit.
/// The chunks hold distinct values, so the row sets are disjoint.
pub(super) fn split_partition_in(model: &Model, filter: &Filter) -> Option<Vec<Filter>> {
    let parts = conjuncts(filter);

    let mut widths = Vec::with_capacity(model.partition.len());
    for &column in &model.partition {
        let width = parts.iter().enumerate().find_map(|(position, part)| match part {
            Filter::Compare { field, op: CmpOp::Eq, .. } if *field == column => Some((position, 1)),
            Filter::In { field, values, negated: false } if *field == column && !values.is_empty() => {
                Some((position, values.len()))
            }
            _ => None,
        });
        // Without a restriction on every partition column, the plan does not use them.
        widths.push(width?);
    }

    let partition_count = widths.iter().fold(1_usize, |product, (_, width)| product.saturating_mul(*width));
    if partition_count <= MAX_PARTITION_KEYS {
        return None;
    }

    let &(position, width) = widths.iter().max_by_key(|(_, width)| *width)?;
    let Filter::In { field, values, .. } = parts[position] else { return None };
    let chunk_size = (MAX_PARTITION_KEYS / (partition_count / width).max(1)).max(1);

    Some(
        distinct(values)
            .chunks(chunk_size)
            .map(|chunk| {
                let chunk_filter = Filter::In { field: *field, values: chunk.to_vec(), negated: false };
                with_part(&parts, position, chunk_filter)
            })
            .collect(),
    )
}

/// Rewrites a top-level `field IN (a, b)` on an indexed field into one filter per distinct value.
pub(super) fn split_indexed_in(model: &Model, filter: &Filter) -> Option<Vec<Filter>> {
    let parts = conjuncts(filter);
    let is_indexed = |field: usize| model.indexes.iter().any(|index| index[0] == field);
    let (position, field, values) = parts.iter().enumerate().find_map(|(position, part)| match part {
        Filter::In { field, values, negated: false } if is_indexed(*field) => Some((position, *field, values)),
        _ => None,
    })?;

    Some(
        distinct(values)
            .into_iter()
            .map(|value| with_part(&parts, position, Filter::Compare { field, op: CmpOp::Eq, value }))
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::Schema;
    use serde_json::json;

    fn plan_for(model: &Model, filter: &serde_json::Value) -> Plan {
        plan(model, &Filter::parse(model, Some(filter)).unwrap())
    }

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
        let schema = schema();
        let model = schema.model("Warn").unwrap();

        let plan = plan_for(model, &json!({"guild_id": 1, "user_id": 2, "reason": {"contains": "x"}}));
        assert_eq!(plan.clause, r#" WHERE "guild_id" = ? AND "user_id" = ?"#);
        assert!(plan.single_partition && !plan.exact);
    }

    #[test]
    fn falls_back_to_an_index_then_a_scan() {
        let schema = schema();
        let model = schema.model("Warn").unwrap();

        let indexed = plan_for(model, &json!({"moderator": 5}));
        assert_eq!(indexed.clause, r#" WHERE "moderator" = ?"#);
        assert!(!indexed.single_partition && indexed.exact);

        let scan = plan_for(model, &json!({"user_id": 2}));
        assert!(scan.clause.is_empty() && !scan.exact);

        let partitions = plan_for(model, &json!({"guild_id": {"in": [1, 2]}}));
        assert_eq!(partitions.clause, r#" WHERE "guild_id" IN (?, ?)"#);
        assert!(!partitions.single_partition);
    }

    #[test]
    fn splits_partition_key_lists_over_the_server_limit() {
        let schema = schema();
        let model = schema.model("Warn").unwrap();

        let few = Filter::parse(model, Some(&json!({"guild_id": {"in": (0..100).collect::<Vec<_>>()}}))).unwrap();
        assert!(split_partition_in(model, &few).is_none());

        let ids: Vec<i64> = (0..250).chain(0..10).collect();
        let many = Filter::parse(model, Some(&json!({"guild_id": {"in": ids}, "reason": "x"}))).unwrap();
        let split = split_partition_in(model, &many).unwrap();
        let sizes: Vec<usize> = split
            .iter()
            .map(|filter| match conjuncts(filter)[0] {
                Filter::In { values, .. } => values.len(),
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(sizes, [100, 100, 50], "duplicates dropped, other conditions kept");
        assert!(split.iter().all(|filter| conjuncts(filter).len() == 2));

        let unplanned = Filter::parse(model, Some(&json!({"user_id": {"in": (0..500).collect::<Vec<_>>()}}))).unwrap();
        assert!(split_partition_in(model, &unplanned).is_none(), "only lists the plan would send");
    }

    #[test]
    fn a_default_is_not_looked_up_in_the_index() {
        let schema = Schema::from_json(
            br#"{"models":[{"name":"P","table":"p","primary_key":["id"],"indexes":[["level"]],"fields":[
                {"name":"id","column":"id","kind":"int"},
                {"name":"level","column":"level","kind":"int","default":1}]}]}"#,
        )
        .unwrap();
        let model = schema.model("P").unwrap();

        assert_eq!(plan_for(model, &json!({"level": 5})).clause, r#" WHERE "level" = ?"#);

        let default = plan_for(model, &json!({"level": 1}));
        assert!(default.clause.is_empty() && !default.exact, "rows from before push() hold null, not 1");
    }
}
