//! How many rows a database will give, and how many different values each column has.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::time::Duration;

use datafusion::arrow::array::{Array, RecordBatch};
use datafusion::common::ScalarValue;
use tokio::sync::mpsc;

use super::catalog::{one, RemoteExec};
use super::estimates::selectivity;
use crate::domain::dialect::Dialect;
use crate::domain::types::{ColType, Column, Mapping};

/// Beyond this, only what the database already knows.
const MAX_COUNTED: u64 = 5_000_000;
/// The same, for a source that can't count and has to send the rows.
const MAX_BROUGHT: usize = 200_000;

/// What a column has.
#[derive(Debug, Clone, Copy, Default)]
pub struct Values {
    /// How many different ones, without NULL.
    pub distinct: Option<f64>,
    /// The part of the rows that is not NULL.
    pub filled: Option<f64>,
    /// The smallest and the largest, of fractional numbers. Trevo has to filter
    /// them by itself in some databases.
    pub range: Option<(f64, f64)>,
}

impl Values {
    pub fn of(distinct: Option<f64>) -> Values {
        Values { distinct, ..Values::default() }
    }
}

#[derive(Debug, Clone, Default)]
pub struct Reading {
    pub rows: Option<f64>,
    /// Of each column, when somebody needs it.
    pub columns: Vec<Values>,
    /// Where the numbers come from, for people.
    pub origin: &'static str,
}

/// Source and request -> its size.
pub type Readings = HashMap<(String, String), Reading>;

pub fn key(r: &RemoteExec) -> (String, String) {
    (r.origin.clone(), r.request())
}

/// `needed` are the names of the columns whose different values matter.
pub async fn ask(found: &[RemoteExec], needed: &BTreeSet<String>, limit: Duration) -> Readings {
    let asking = found.iter().map(|r| async move {
        let wanted: Vec<usize> = (0..r.columns.len())
            .filter(|i| needed.contains(&r.columns[*i].name) && r.columns[*i].ty() != ColType::Binary)
            .collect();
        let small = r.rows.is_none_or(|n| n <= MAX_COUNTED);
        let counted = match small && !limit.is_zero() {
            true => tokio::time::timeout(limit, count(r, &wanted)).await.ok().flatten(),
            false => None,
        };
        let reading = match counted {
            Some(reading) => reading,
            None => remembered(r).await,
        };
        (key(r), reading)
    });
    futures::future::join_all(asking).await.into_iter().collect()
}

fn number(name: String, ty: ColType) -> Column {
    Column { name, map: Mapping::opaque(ty, "1"), ..one() }
}

/// Runs a query and keeps its batches.
async fn collect(r: &RemoteExec, sql: &str, columns: &[Column], max: usize) -> Option<Vec<RecordBatch>> {
    let (send, mut receive) = mpsc::channel::<datafusion::error::Result<RecordBatch>>(2);
    let reading = async {
        let mut batches = vec![];
        let mut rows = 0;
        while let Some(batch) = receive.recv().await {
            let batch = batch.ok()?;
            rows += batch.num_rows();
            if rows > max {
                return None;
            }
            batches.push(batch);
        }
        Some(batches)
    };
    let work = async { r.source.stream(sql, columns, send).await.ok() };
    let (batches, _) = futures::future::try_join(async { reading.await.ok_or(()) }, async { work.await.ok_or(()) }).await.ok()?;
    Some(batches)
}

/// The exact numbers, by running the reading inside the database.
async fn count(r: &RemoteExec, wanted: &[usize]) -> Option<Reading> {
    let q = r.source.dialect();
    let mut columns = vec![Values::default(); r.columns.len()];
    if matches!(q, Dialect::Documents | Dialect::Cassandra) {
        let all = if r.columns.is_empty() { vec![one()] } else { r.columns.clone() };
        let batches = collect(r, &r.request(), &all, MAX_BROUGHT).await?;
        let rows = batches.iter().map(|b| b.num_rows()).sum::<usize>() as f64;
        for &i in wanted {
            let mut values = HashSet::new();
            let mut empty = 0;
            for batch in &batches {
                let column = batch.column(i);
                empty += column.null_count();
                values.extend(
                    (0..column.len())
                        .filter(|row| column.is_valid(*row))
                        .filter_map(|row| ScalarValue::try_from_array(column, row).ok()),
                );
            }
            columns[i] =
                Values { distinct: Some(values.len() as f64), filled: Some(1.0 - empty as f64 / rows.max(1.0)), range: None };
        }
        return Some(Reading { rows: Some(rows), columns, origin: "counted" });
    }
    let (numbers, wanted) = match measure(r, wanted).await {
        Some(numbers) => (numbers, wanted),
        // Some type can't be compared there.
        None if !wanted.is_empty() => (measure(r, &[]).await?, &wanted[..0]),
        None => return None,
    };
    let rows = numbers[0]?;
    let mut numbers = numbers[1..].iter().copied();
    let mut next = || numbers.next().flatten();
    for &i in wanted {
        let (distinct, filled) = (next(), next().map(|n| n / rows.max(1.0)));
        let range = if fractional(r, i) { next().zip(next()) } else { None };
        columns[i] = Values { distinct, filled, range };
    }
    Some(Reading { rows: Some(rows), columns, origin: "counted" })
}

fn fractional(r: &RemoteExec, i: usize) -> bool {
    matches!(r.columns[i].ty(), ColType::Float32 | ColType::Float64)
}

/// The number of rows and then, for each column, the different values, the ones
/// that are not NULL and, if it is fractional, the smallest and the largest.
async fn measure(r: &RemoteExec, wanted: &[usize]) -> Option<Vec<Option<f64>>> {
    let q = r.source.dialect();
    let mut select = vec![(q.count_rows().to_string(), ColType::Int64)];
    for &i in wanted {
        let column = format!("trevo_{i}");
        select.push((q.count_distinct(&column), ColType::Int64));
        select.push((q.count_filled(&column), ColType::Int64));
        if fractional(r, i) {
            select.extend(["min", "max"].map(|f| (format!("{f}({column})"), r.columns[i].ty())));
        }
    }
    let columns: Vec<_> = select.iter().enumerate().map(|(i, (_, ty))| number(format!("trevo_n{i}"), *ty)).collect();
    let select: Vec<_> = select.iter().zip(&columns).map(|((sql, _), c)| format!("{sql} AS {}", c.name)).collect();
    let sql = format!("SELECT {} FROM (\n{}\n) trevo_c", select.join(", "), r.request());
    let batches = collect(r, &sql, &columns, 1).await?;
    let batch = batches.iter().find(|b| b.num_rows() == 1)?;
    let cell = |i: usize| match ScalarValue::try_from_array(batch.column(i), 0).ok()? {
        ScalarValue::Int64(n) => n.map(|n| n as f64),
        ScalarValue::Float32(n) => n.map(f64::from),
        ScalarValue::Float64(n) => n,
        _ => None,
    };
    Some((0..batch.num_columns()).map(cell).collect())
}

/// From the statistics that the database keeps for its own use.
async fn remembered(r: &RemoteExec) -> Reading {
    let short = Duration::from_secs(5);
    let mut columns = vec![Values::default(); r.columns.len()];
    if let Some(table) = &r.table {
        let known = tokio::time::timeout(short, r.source.distinct(table)).await.unwrap_or_default();
        for (i, column) in r.columns.iter().enumerate() {
            columns[i].distinct = known.get(column.real.as_ref().unwrap_or(&column.name)).map(|n| *n as f64);
            if columns[i].distinct.is_none()
                && column.pk.is_some()
                && table.columns.iter().filter(|c| c.pk.is_some()).count() == 1
            {
                columns[i].distinct = r.rows.map(|n| n as f64);
            }
        }
    }
    let answer = tokio::time::timeout(short, r.source.estimate(&r.request())).await.ok().flatten();
    let all = r.rows.map(|n| n as f64);
    let (rows, origin) = match (answer, all) {
        (Some(n), _) => (Some(n as f64), "statistics"),
        (None, Some(n)) => {
            let kept: f64 = r.filters.iter().map(|f| selectivity(f, &columns)).product();
            (Some((n * kept).max(1.0)), "statistics")
        }
        (None, None) => (None, "unknown"),
    };
    let rows = rows.map(|n| r.limit.map_or(n, |l| n.min(l as f64)));
    if let (Some(rows), Some(all)) = (rows, all) {
        columns.iter_mut().for_each(|c| c.distinct = c.distinct.map(|d| seen(d, all, rows)));
    }
    Reading { rows, columns, origin }
}

/// How many of `distinct` values appear in a part of the rows.
pub fn seen(distinct: f64, all: f64, part: f64) -> f64 {
    if part >= all || distinct <= 1.0 || all <= 0.0 {
        return distinct.min(part.max(0.0));
    }
    (distinct * (1.0 - (1.0 - part / all).powf(all / distinct))).clamp(part.min(1.0), part.max(0.0))
}
