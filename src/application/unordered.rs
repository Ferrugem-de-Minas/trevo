//! Which readings may give their rows in any order. A source can only read a table in
//! several parts at the same time when nobody would notice that they arrived mixed.

use std::sync::atomic::Ordering;
use std::sync::Arc;

use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::ExecutionPlan;

use super::catalog::RemoteExec;

/// Marks them. Whoever only reads a table still gets the rows as the database gives them,
/// and may stop before the end without having opened more connections.
pub fn mark(plan: &Arc<dyn ExecutionPlan>) {
    walk(plan, false);
}

fn walk(plan: &Arc<dyn ExecutionPlan>, free: bool) {
    if let Some(reading) = plan.downcast_ref::<RemoteExec>() {
        reading.unordered.store(free, Ordering::Relaxed);
        return;
    }
    // These take all the rows before they give the first one.
    let all = plan.downcast_ref::<AggregateExec>().is_some() || plan.downcast_ref::<SortExec>().is_some();
    let join = plan.downcast_ref::<HashJoinExec>().is_some();
    // A LIMIT gives the first rows that arrive.
    let some = plan.fetch().is_some() || plan.name().ends_with("LimitExec");
    let free = all || (free && !some);
    for (i, child) in plan.children().into_iter().enumerate() {
        walk(child, free || (join && i == 0));
    }
}
