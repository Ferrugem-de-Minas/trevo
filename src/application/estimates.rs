//! What EXPLAIN says about the size of each step.
//!
//! The databases say how many rows they expect to give. From there up the rules
//! are simple guesses: a filter keeps a fifth, a join gives as many rows as its
//! larger side, and an aggregation has a group for every ten rows.

use std::sync::Arc;

use datafusion::error::Result;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{CrossJoinExec, HashJoinExec, NestedLoopJoinExec, SortMergeJoinExec};
use datafusion::physical_plan::ExecutionPlan;

use super::catalog::{self, Readings};

/// One line per step. What a database does inside is not counted.
pub async fn describe(plan: &Arc<dyn ExecutionPlan>) -> Result<String> {
    let readings = catalog::readings(plan).await?;
    let mut text = String::from("rows: how many come out; cost: how many Trevo handles until there; ?: unknown\n");
    walk(plan, &readings, 0, &mut text);
    Ok(text.trim_end().to_string())
}

#[derive(Clone, Copy)]
struct Size {
    rows: Option<u64>,
    cost: Option<u64>,
    /// The rows come from a database that has already applied the filter.
    filtered: bool,
}

fn walk(plan: &Arc<dyn ExecutionPlan>, readings: &Readings, depth: usize, text: &mut String) -> Size {
    let mut name = plan.name().trim_end_matches("Exec").to_string();
    let mut below = String::new();
    let inputs: Vec<Size> = plan.children().into_iter().map(|c| walk(c, readings, depth + 1, &mut below)).collect();
    let size = match catalog::reading(plan.as_ref(), readings) {
        Some((source, rows, filtered)) => {
            name = format!("reading {source}");
            Size { rows, cost: rows, filtered }
        }
        None => {
            let rows = rows(plan.as_ref(), &inputs);
            let rows = plan.fetch().map_or(rows, |n| Some(rows.unwrap_or(u64::MAX).min(n as u64)));
            let total = |a: Option<u64>, b: Option<u64>| a.zip(b).map(|(a, b)| a.saturating_add(b));
            let cost = inputs.iter().map(|i| total(i.cost, i.rows)).try_fold(0u64, |all, i| total(Some(all), i));
            let filter = plan.downcast_ref::<FilterExec>().is_some();
            Size { rows, cost, filtered: !filter && inputs.len() == 1 && inputs[0].filtered }
        }
    };
    let show = |n: Option<u64>| n.map_or("?".into(), grouped);
    text.push_str(&format!("{}{name}: rows={}, cost={}\n", "  ".repeat(depth), show(size.rows), show(size.cost)));
    text.push_str(&below);
    size
}

fn rows(plan: &dyn ExecutionPlan, inputs: &[Size]) -> Option<u64> {
    let first = inputs.first().and_then(|i| i.rows);
    let both = || first.zip(inputs.get(1).and_then(|i| i.rows));
    if let Some(a) = plan.downcast_ref::<AggregateExec>() {
        let groups = a.group_expr().expr().len();
        return match a.mode() {
            _ if groups == 0 => Some(1),
            // The first half has already counted them.
            AggregateMode::Final | AggregateMode::FinalPartitioned => first,
            _ => first.map(|n| n.div_ceil(10)),
        };
    }
    if plan.downcast_ref::<FilterExec>().is_some() {
        return if inputs[0].filtered { first } else { first.map(|n| n.div_ceil(5)) };
    }
    if plan.downcast_ref::<CrossJoinExec>().is_some() || plan.downcast_ref::<NestedLoopJoinExec>().is_some() {
        return both().map(|(a, b)| a.saturating_mul(b));
    }
    if plan.downcast_ref::<HashJoinExec>().is_some() || plan.downcast_ref::<SortMergeJoinExec>().is_some() {
        return both().map(|(a, b)| a.max(b));
    }
    match inputs.len() {
        0 => plan.name().contains("Placeholder").then_some(1),
        1 => first,
        _ => inputs.iter().map(|i| i.rows).sum(),
    }
}

/// 1234567 -> 1,234,567
fn grouped(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::new();
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

#[cfg(test)]
mod tests {
    #[test]
    fn grouped() {
        let cases = [(0, "0"), (999, "999"), (1000, "1,000"), (1234567, "1,234,567")];
        cases.into_iter().for_each(|(n, text)| assert_eq!(super::grouped(n), text));
    }
}
