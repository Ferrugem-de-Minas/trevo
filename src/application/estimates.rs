//! What EXPLAIN says about the size of each step.
//!
//! The databases tell the size of what they give (`readings`). From there up it
//! is arithmetic with the number of different values of each column.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::JoinType;
use datafusion::error::Result;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr, Column, DynamicFilterPhysicalExpr, InListExpr, IsNotNullExpr, IsNullExpr, Literal, NotExpr,
};
use datafusion::physical_expr::{split_conjunction, PhysicalExpr};
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{CrossJoinExec, HashJoinExec, NestedLoopJoinExec, SortMergeJoinExec};
use datafusion::physical_plan::limit::GlobalLimitExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::streaming::StreamingTableExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};

use super::catalog::RemoteExec;
use super::kept;
use super::readings::{self, seen, Readings, Values};

type Plan = Arc<dyn ExecutionPlan>;
type Expr = Arc<dyn PhysicalExpr>;
/// The different values of a key, on each side of a join.
type Pair = (Option<f64>, Option<f64>);

/// What a condition that nobody can measure keeps.
const GUESS: f64 = 0.3;
/// The rows of a batch.
const BATCH: f64 = 8192.0;
/// A join with more keys than this doesn't send them. The same number is in `engine`.
pub const MAX_KEYS: usize = 5000;

/// One operation of a plan. The ones it takes rows from come after it, one level deeper.
#[derive(Debug, Clone, PartialEq)]
pub struct Step {
    pub depth: usize,
    pub name: String,
    /// How many rows come out, or have come out so far.
    pub rows: Option<u64>,
    /// How many rows Trevo handles until there.
    pub cost: Option<u64>,
    note: String,
}

fn name(plan: &Plan) -> String {
    match plan.downcast_ref::<RemoteExec>() {
        Some(r) => format!("reading {}", r.origin),
        None => plan.name().trim_end_matches("Exec").to_string(),
    }
}

/// What each step of a query that is running has given.
pub fn progress(plan: &Plan) -> Vec<Step> {
    fn walk(plan: &Plan, depth: usize, steps: &mut Vec<Step>) {
        let rows = plan.metrics().and_then(|m| m.output_rows()).map(|n| n as u64);
        steps.push(Step { depth, name: name(plan), rows, cost: None, note: String::new() });
        plan.children().into_iter().for_each(|child| walk(child, depth + 1, steps));
    }
    let mut steps = vec![];
    walk(plan, 0, &mut steps);
    steps
}

/// One line per step.
pub fn describe(steps: &[Step]) -> String {
    let show = |n: Option<u64>| n.map_or("?".into(), grouped);
    let mut text = String::from("rows: how many come out; cost: how many Trevo handles until there; ?: unknown");
    for s in steps {
        let indent = "  ".repeat(s.depth);
        text.push_str(&format!("\n{indent}{}: rows={}, cost={}{}", s.name, show(s.rows), show(s.cost), s.note));
    }
    text
}

/// The estimate of each step. What a database does inside is not counted.
pub async fn estimate(plan: &Plan, limit: Duration) -> Result<Vec<Step>> {
    let mut found = vec![];
    plan.apply(|node| {
        found.extend(node.downcast_ref::<RemoteExec>().cloned());
        Ok(TreeNodeRecursion::Continue)
    })?;
    let readings = readings::ask(&found, &needed(plan)?, limit).await;
    let mut steps = vec![];
    walk(plan, &readings, &mut vec![], 0, &mut steps);
    Ok(steps)
}

/// The names of the columns in joins, groups and conditions.
fn needed(plan: &Plan) -> Result<BTreeSet<String>> {
    let mut names = BTreeSet::new();
    let add = |e: &Expr, names: &mut BTreeSet<String>| names.extend(columns(e).into_iter().map(|c| c.name().to_string()));
    plan.apply(|node| {
        if let Some(j) = node.downcast_ref::<HashJoinExec>() {
            j.on().iter().for_each(|(l, r)| [l, r].into_iter().for_each(|e| add(e, &mut names)));
        } else if let Some(j) = node.downcast_ref::<SortMergeJoinExec>() {
            j.on().iter().for_each(|(l, r)| [l, r].into_iter().for_each(|e| add(e, &mut names)));
        } else if let Some(a) = node.downcast_ref::<AggregateExec>() {
            a.group_expr().expr().iter().for_each(|(e, _)| add(e, &mut names));
        } else if let Some(f) = node.downcast_ref::<FilterExec>() {
            add(f.predicate(), &mut names);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    // From the names that projections give, back to the ones of the tables.
    loop {
        let before = names.len();
        plan.apply(|node| {
            for p in node.downcast_ref::<ProjectionExec>().map(|p| p.expr()).unwrap_or_default() {
                if names.contains(&p.alias) {
                    add(&p.expr, &mut names);
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        if names.len() == before {
            return Ok(names);
        }
    }
}

fn columns(e: &Expr) -> Vec<Column> {
    let mut found = vec![];
    let _ = e.apply(|e| {
        found.extend(e.downcast_ref::<Column>().cloned());
        Ok(TreeNodeRecursion::Continue)
    });
    found
}

/// What comes out of a step.
#[derive(Clone, Default)]
struct Size {
    rows: Option<f64>,
    cost: Option<f64>,
    columns: Vec<Values>,
    /// How many partitions have rows.
    busy: f64,
    /// The conditions that the database has already applied.
    applied: Vec<String>,
}

impl Size {
    fn new(rows: Option<f64>, columns: Vec<Values>) -> Size {
        let less = |d: Option<f64>| d.map(|d| rows.map_or(d, |rows| d.min(rows)));
        let columns = columns.into_iter().map(|c| Values { distinct: less(c.distinct), ..c }).collect();
        Size { rows, columns, busy: 1.0, ..Size::default() }
    }

    fn of(&self, e: &Expr) -> Values {
        let found = match e.downcast_ref::<Column>() {
            Some(c) => self.columns.get(c.index()).copied().unwrap_or_default(),
            // NULL for some column gives NULL for most functions.
            None => {
                let filled = columns(e).iter().try_fold(1.0, |all, c| Some(all * self.columns.get(c.index())?.filled?));
                Values { filled, ..Values::of(distinct(e, &self.columns)) }
            }
        };
        Values { distinct: found.distinct.map(|d| self.rows.map_or(d, |rows| d.min(rows))), ..found }
    }

    /// The same columns with other rows.
    fn resized(&self, rows: Option<f64>) -> Size {
        let less = |c: &Values| {
            let distinct = match (c.distinct, self.rows, rows) {
                (Some(d), Some(all), Some(part)) => Some(seen(d, all, part)),
                _ => None,
            };
            Values { distinct, ..*c }
        };
        Size { rows, columns: self.columns.iter().map(less).collect(), ..self.clone() }
    }
}

/// How many different values an expression has.
fn distinct(e: &Expr, of: &[Values]) -> Option<f64> {
    if e.downcast_ref::<Literal>().is_some() {
        return Some(1.0);
    }
    if let Some(c) = e.downcast_ref::<Column>() {
        return of.get(c.index())?.distinct;
    }
    let binary = e.downcast_ref::<BinaryExpr>();
    if let Some(b) = binary.filter(|b| *b.op() == Operator::Modulo) {
        let size = b.right().downcast_ref::<Literal>().and_then(|l| l.value().to_string().parse::<f64>().ok());
        if let Some(size) = size {
            return Some(distinct(b.left(), of).map_or(size, |d| d.min(size.abs())));
        }
    }
    let compares = |b: &BinaryExpr| b.op().supports_propagation() || matches!(b.op(), Operator::And | Operator::Or);
    if binary.is_some_and(compares) {
        return Some(2.0);
    }
    e.children().into_iter().try_fold(1.0, |all, e| Some(all * distinct(e, of)?))
}

/// The part of the rows that a condition keeps.
pub fn selectivity(e: &Expr, of: &[Values]) -> f64 {
    let filled = |e: &Expr| columns(e).iter().filter_map(|c| of.get(c.index())?.filled).product::<f64>();
    let equal = |e: &Expr| distinct(e, of).map_or(GUESS, |d| filled(e) / d.max(1.0));
    let known = |e: &Expr| columns(e).iter().all(|c| of.get(c.index()).is_some_and(|v| v.filled.is_some()));
    if let Some(l) = e.downcast_ref::<Literal>() {
        return if l.value().to_string() == "true" { 1.0 } else { 0.0 };
    }
    // Its effect is counted in the join that it comes from.
    if e.downcast_ref::<DynamicFilterPhysicalExpr>().is_some() {
        return 1.0;
    }
    if let Some(e) = e.downcast_ref::<NotExpr>() {
        return 1.0 - selectivity(e.arg(), of);
    }
    if let Some(e) = e.downcast_ref::<IsNullExpr>() {
        return if known(e.arg()) { 1.0 - filled(e.arg()) } else { 0.1 };
    }
    if let Some(e) = e.downcast_ref::<IsNotNullExpr>() {
        return if known(e.arg()) { filled(e.arg()) } else { 0.9 };
    }
    if let Some(l) = e.downcast_ref::<InListExpr>() {
        let kept = (equal(l.expr()) * l.list().len() as f64).min(1.0);
        return if l.negated() { 1.0 - kept } else { kept };
    }
    let Some(b) = e.downcast_ref::<BinaryExpr>() else { return GUESS };
    match b.op() {
        Operator::And => selectivity(b.left(), of) * selectivity(b.right(), of),
        Operator::Or => {
            let (l, r) = (selectivity(b.left(), of), selectivity(b.right(), of));
            l + r - l * r
        }
        Operator::Eq => equal(b.left()).min(equal(b.right())),
        Operator::NotEq => 1.0 - equal(b.left()).min(equal(b.right())),
        Operator::Lt | Operator::LtEq => below(b.left(), b.right(), of).unwrap_or(GUESS) * filled(e),
        Operator::Gt | Operator::GtEq => below(b.right(), b.left(), of).unwrap_or(GUESS) * filled(e),
        _ => GUESS,
    }
}

/// The part of the rows where `small < large`, when one is a column and the other a number.
fn below(small: &Expr, large: &Expr, of: &[Values]) -> Option<f64> {
    let number = |e: &Expr| e.downcast_ref::<Literal>()?.value().to_string().parse::<f64>().ok();
    let range = |e: &Expr| of.get(e.downcast_ref::<Column>()?.index())?.range.filter(|(a, b)| a < b);
    let part = |(least, most): (f64, f64), n: f64| ((n - least) / (most - least)).clamp(0.0, 1.0);
    match (range(small), number(large), number(small), range(large)) {
        (Some(range), Some(n), ..) => Some(part(range, n)),
        (_, _, Some(n), Some(range)) => Some(1.0 - part(range, n)),
        _ => None,
    }
}

/// `total@1 > 10` -> `total > 10`: the position changes from one step to another.
fn unplaced(e: &Expr) -> String {
    let text = e.to_string();
    let mut parts = text.split('@');
    let mut out = parts.next().unwrap_or_default().to_string();
    parts.for_each(|p| out.push_str(p.trim_start_matches(|c: char| c.is_ascii_digit())));
    out
}

/// `keys` are the ones that the joins above will send: column and how many.
fn walk(plan: &Plan, readings: &Readings, keys: &mut Vec<(String, f64)>, depth: usize, steps: &mut Vec<Step>) -> Size {
    let here = steps.len();
    steps.push(Step { depth, name: name(plan), rows: None, cost: None, note: String::new() });
    let mut inputs: Vec<Size> = vec![];
    let size = if let Some(r) = plan.downcast_ref::<RemoteExec>() {
        let reading = readings.get(&readings::key(r)).cloned().unwrap_or_default();
        steps[here].note = format!(" ({})", reading.origin);
        let applied = r.filters.iter().filter(|f| r.sends(f)).flat_map(|f| split_conjunction(f)).map(unplaced).collect();
        let size = Size { applied, ..Size::new(reading.rows, reading.columns) };
        let size = narrowed(r, size, keys);
        Size { cost: size.rows, ..size }
    } else if let Some(given) = given(plan) {
        let rows = Some(given as f64);
        Size { cost: rows, ..Size::new(rows, vec![Values::default(); plan.schema().fields().len()]) }
    } else {
        for child in plan.children() {
            // A hash join reads the left side first, and asks the right one only for the keys it found.
            let found = match plan.downcast_ref::<ProjectionExec>() {
                Some(p) => Some(renamed(p, keys)),
                None => plan.downcast_ref::<HashJoinExec>().zip(inputs.first()).map(|(j, left)| sent(j, left)),
            };
            let count = found.as_ref().map_or(0, Vec::len);
            keys.extend(found.into_iter().flatten());
            inputs.push(walk(child, readings, keys, depth + 1, steps));
            keys.truncate(keys.len() - count);
        }
        let mut size = step(plan, &inputs);
        if let Some(n) = plan.fetch() {
            // Each partition stops by itself, but in a sort they tell each other what they found.
            let partitions = plan.output_partitioning().partition_count() as f64;
            let sort = plan.downcast_ref::<SortExec>().is_some();
            let n = n as f64 * if sort { partitions.sqrt() } else { partitions };
            size = size.resized(Some(size.rows.map_or(n, |rows| rows.min(n))));
        }
        let cost = inputs.iter().try_fold(0.0, |all, i| Some(all + i.cost? + i.rows?));
        Size { cost: if inputs.is_empty() { size.rows } else { cost }, ..size }
    };
    let whole = |n: Option<f64>| n.map(|n| n.round() as u64);
    (steps[here].rows, steps[here].cost) = (whole(size.rows), whole(size.cost));
    size
}

/// How many rows a table of the program has.
fn given(plan: &Plan) -> Option<u64> {
    let reading = plan.downcast_ref::<StreamingTableExec>()?.partitions().first()?;
    reading.schema().metadata().get(kept::ROWS)?.parse().ok()
}

/// The keys that a join sends to its right side.
fn sent(join: &HashJoinExec, left: &Size) -> Vec<(String, f64)> {
    let on = join.on().iter().filter_map(|(l, r)| Some((r.downcast_ref::<Column>()?.name().to_string(), left.of(l).distinct?)));
    on.filter(|(_, n)| *n <= MAX_KEYS as f64).collect()
}

/// The keys by the names that they have below a projection.
fn renamed(p: &ProjectionExec, keys: &[(String, f64)]) -> Vec<(String, f64)> {
    let below = |(name, n): &(String, f64)| {
        let column = columns(&p.expr().iter().find(|e| e.alias == *name)?.expr).pop()?;
        (column.name() != name).then(|| (column.name().to_string(), *n))
    };
    keys.iter().filter_map(below).collect()
}

/// A reading after the keys of the joins above, which only show up when they run.
fn narrowed(r: &RemoteExec, mut size: Size, keys: &[(String, f64)]) -> Size {
    let dynamic =
        r.filters.iter().flat_map(|f| split_conjunction(f)).filter(|f| f.downcast_ref::<DynamicFilterPhysicalExpr>().is_some());
    let places: BTreeSet<usize> =
        dynamic.flat_map(|f| f.children().into_iter().flat_map(columns).collect::<Vec<_>>()).map(|c| c.index()).collect();
    for i in places.into_iter().filter(|i| *i < r.columns.len()) {
        let count = keys.iter().filter(|(name, _)| *name == r.columns[i].name).map(|(_, n)| *n).reduce(f64::min);
        let (Some(count), Some(own), Some(rows)) = (count, size.columns[i].distinct, size.rows) else { continue };
        // The ones that are NULL never match.
        let filled = size.columns[i].filled.unwrap_or(1.0);
        size = size.resized(Some(rows * filled * (count / own.max(1.0)).min(1.0)));
        size.columns[i] = Values { distinct: Some(count.min(own)), filled: Some(1.0), ..size.columns[i] };
    }
    size
}

fn step(plan: &Plan, inputs: &[Size]) -> Size {
    let width = plan.schema().fields().len();
    let first = inputs.first().cloned().unwrap_or_default();
    let project = |size: Size, picked: Option<&[usize]>| match picked {
        Some(picked) => {
            let columns = picked.iter().map(|i| size.columns.get(*i).copied().unwrap_or_default()).collect();
            Size { columns, ..size }
        }
        None => size,
    };
    if let Some(f) = plan.downcast_ref::<FilterExec>() {
        let mut conditions = split_conjunction(f.predicate());
        conditions.retain(|c| !first.applied.contains(&unplaced(c)));
        let kept: f64 = conditions.iter().map(|c| selectivity(c, &first.columns)).product();
        let rows = first.rows.map(|n| if kept < 1.0 { (n * kept).max(n.min(1.0)) } else { n });
        return project(first.resized(rows), f.projection().as_deref());
    }
    if let Some(p) = plan.downcast_ref::<ProjectionExec>() {
        let columns = p.expr().iter().map(|e| first.of(&e.expr)).collect();
        return Size { columns, applied: vec![], ..first };
    }
    if let Some(a) = plan.downcast_ref::<AggregateExec>() {
        return aggregate(a, &first, width);
    }
    if let [l, r] = inputs {
        if let Some(j) = plan.downcast_ref::<HashJoinExec>() {
            return project(join(l, r, j.on(), *j.join_type(), j.filter().is_some()), j.projection.as_deref());
        }
        if let Some(j) = plan.downcast_ref::<SortMergeJoinExec>() {
            return project(join(l, r, j.on(), j.join_type(), j.filter().is_some()), j.projection.as_deref());
        }
        if let Some(j) = plan.downcast_ref::<NestedLoopJoinExec>() {
            return project(join(l, r, &[], *j.join_type(), j.filter().is_some()), j.projection().as_deref());
        }
        if plan.downcast_ref::<CrossJoinExec>().is_some() {
            return join(l, r, &[], JoinType::Inner, false);
        }
    }
    match inputs {
        [] => {
            let known = StatisticsContext::default().compute(plan.as_ref(), &StatisticsArgs::new());
            let rows = known.ok().and_then(|s| s.num_rows.get_value().map(|n| *n as f64));
            Size::new(rows, vec![Values::default(); width])
        }
        [_] => {
            let skip = plan.downcast_ref::<GlobalLimitExec>().map_or(0, |l| l.skip()) as f64;
            let mut size = if skip > 0.0 { first.resized(first.rows.map(|n| (n - skip).max(0.0))) } else { first };
            // Windows add columns at the end.
            size.columns.resize(width, Values::default());
            if plan.downcast_ref::<RepartitionExec>().is_some() {
                // The rows travel in batches, and a few batches don't reach every partition.
                let partitions = plan.output_partitioning().partition_count() as f64;
                size.busy = size.rows.map_or(partitions, |rows| (rows / BATCH).ceil().clamp(1.0, partitions));
            }
            size
        }
        all => {
            let rows = all.iter().try_fold(0.0, |sum, i| Some(sum + i.rows?));
            let of = |c: usize| all.iter().try_fold(0.0, |sum, i| Some(sum + i.columns.get(c)?.distinct?));
            Size::new(rows, (0..width).map(|c| Values::of(of(c))).collect())
        }
    }
}

fn aggregate(a: &AggregateExec, input: &Size, width: usize) -> Size {
    let group = a.group_expr();
    let mut columns: Vec<Values> = group.expr().iter().map(|(e, _)| input.of(e)).collect();
    let first_half = matches!(a.mode(), AggregateMode::Partial);
    let rows = if columns.is_empty() {
        // Even the partitions without rows give one.
        Some(if first_half { a.input().output_partitioning().partition_count() as f64 } else { 1.0 })
    } else {
        input.rows.map(|rows| {
            // NULL is a group too.
            let of = |c: &Values| c.distinct.map(|d| if c.filled.is_some_and(|f| f < 1.0) { d + 1.0 } else { d });
            let groups = columns.iter().try_fold(1.0, |all, c| Some(all * of(c)?));
            let groups = groups.unwrap_or(rows / 10.0).max(rows.min(1.0)).min(rows);
            let sets = group.groups().len().max(1) as f64;
            // Every partition finds most of the groups by itself.
            let found = if first_half { input.busy * seen(groups, rows, rows / input.busy) } else { groups };
            (found * sets).min(rows * sets)
        })
    };
    columns.resize(width, Values::default());
    Size { busy: input.busy, ..Size::new(rows, columns) }
}

fn join(l: &Size, r: &Size, on: &[(Expr, Expr)], kind: JoinType, filtered: bool) -> Size {
    let values: Vec<_> = on.iter().map(|(a, b)| (l.of(a), r.of(b))).collect();
    let keys: Vec<_> = values.iter().map(|(a, b)| (a.distinct, b.distinct)).collect();
    let filled = |of: fn(&(Values, Values)) -> Values| values.iter().filter_map(|v| of(v).filled).product::<f64>();
    let (filled_left, filled_right) = (filled(|v| v.0), filled(|v| v.1));
    let extra = if filtered { GUESS } else { 1.0 };
    let matches = l.rows.zip(r.rows).map(|(a, b)| {
        // NULL is never equal to anything.
        let (a, b) = (a * filled_left, b * filled_right);
        let known = keys.iter().filter_map(|(x, y)| x.zip(*y).map(|(x, y)| x.max(y).max(1.0)));
        let known: Vec<f64> = known.collect();
        match (on.is_empty(), known.is_empty()) {
            (false, true) => a.max(b) * extra,
            _ => a * b / known.iter().product::<f64>() * extra,
        }
    });
    // The part of the rows of a side that finds a pair in the other.
    let paired = |own: fn(&Pair) -> Pair| {
        let part = keys.iter().map(own).filter_map(|(a, b)| a.zip(b)).map(|(a, b)| (b / a.max(1.0)).min(1.0));
        part.reduce(f64::min).unwrap_or(1.0) * extra
    };
    let (left, right) = (paired(|k| *k) * filled_left, paired(|k| (k.1, k.0)) * filled_right);
    let both = || l.columns.iter().chain(&r.columns).copied().collect::<Vec<_>>();
    let times = |rows: Option<f64>, part: f64| rows.map(|n| n * part);
    let most = |a: Option<f64>, b: Option<f64>| a.zip(b).map(|(a, b)| a.max(b));
    let (rows, columns) = match kind {
        JoinType::Inner => (matches, both()),
        JoinType::Left => (most(matches, l.rows), both()),
        JoinType::Right => (most(matches, r.rows), both()),
        JoinType::Full => {
            let alone = times(l.rows, 1.0 - left).zip(times(r.rows, 1.0 - right));
            (matches.zip(alone).map(|(m, (a, b))| m + a + b), both())
        }
        JoinType::LeftSemi => (times(l.rows, left), l.columns.clone()),
        JoinType::RightSemi => (times(r.rows, right), r.columns.clone()),
        JoinType::LeftAnti => (times(l.rows, 1.0 - left), l.columns.clone()),
        JoinType::RightAnti => (times(r.rows, 1.0 - right), r.columns.clone()),
        JoinType::LeftMark => (l.rows, l.columns.iter().copied().chain([Values::of(Some(2.0))]).collect()),
        JoinType::RightMark => (r.rows, r.columns.iter().copied().chain([Values::of(Some(2.0))]).collect()),
    };
    // The rows come from the right side, which is read in pieces.
    Size { busy: r.busy, ..Size::new(rows, columns) }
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
