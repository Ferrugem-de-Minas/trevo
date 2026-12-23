//! Rows as PostgreSQL's `COPY ... TO STDOUT (FORMAT binary)` gives them. They arrive with less
//! work on both sides than the rows of a query.

use std::borrow::Cow;
use std::ops::Range;

use futures::{Stream, StreamExt};

use super::{sql_error, Batches, BATCH_ROWS};
use crate::domain::types::Column;
use crate::domain::values::{BatchBuilder, Cells};

const SIGNATURE: &[u8] = b"PGCOPY\n\xff\r\n\0";

/// One row: the bytes, and where each value is in them.
#[derive(Default)]
struct Fields<'a> {
    data: &'a [u8],
    at: Vec<Option<Range<usize>>>,
}

impl Fields<'_> {
    fn get(&self, i: usize) -> Result<Option<&[u8]>, String> {
        let field = self.at.get(i).ok_or("the server gave fewer columns than expected")?;
        Ok(field.clone().map(|range| &self.data[range]))
    }
}

impl Cells for Fields<'_> {
    fn int(&self, i: usize) -> Result<Option<i64>, String> {
        // A constant or a function may give a smaller integer.
        let read = |v: &[u8]| match v.len() {
            1..=8 => Ok(v[1..].iter().fold(v[0] as i8 as i64, |n, byte| n << 8 | *byte as i64)),
            size => Err(format!("expected an integer and got {size} bytes")),
        };
        self.get(i)?.map(read).transpose()
    }
    fn float(&self, i: usize) -> Result<Option<f64>, String> {
        let read = |v: &[u8]| match v.len() {
            8 => Ok(f64::from_be_bytes(v.try_into().unwrap())),
            4 => Ok(f32::from_be_bytes(v.try_into().unwrap()) as f64),
            size => Err(format!("expected a number and got {size} bytes")),
        };
        self.get(i)?.map(read).transpose()
    }
    fn text(&self, i: usize) -> Result<Option<Cow<'_, str>>, String> {
        self.get(i)?.map(|v| std::str::from_utf8(v).map(Cow::Borrowed).map_err(|e| e.to_string())).transpose()
    }
    fn bytes(&self, i: usize) -> Result<Option<Cow<'_, [u8]>>, String> {
        Ok(self.get(i)?.map(Cow::Borrowed))
    }
}

enum Step {
    /// How many bytes the row took.
    Row(usize),
    /// The rest of the row has not arrived.
    More,
    End,
}

/// Reads one row from the start of `data`.
fn row(data: &[u8], at: &mut Vec<Option<Range<usize>>>) -> Result<Step, String> {
    let broken = || "the server sent a row that Trevo can't read".to_string();
    at.clear();
    let Some(count) = data.first_chunk::<2>() else { return Ok(Step::More) };
    let count = i16::from_be_bytes(*count);
    if count == -1 {
        return Ok(Step::End);
    }
    let mut from = 2;
    for _ in 0..usize::try_from(count).map_err(|_| broken())? {
        let Some(size) = data[from..].first_chunk::<4>() else { return Ok(Step::More) };
        let size = i32::from_be_bytes(*size);
        from += 4;
        if size == -1 {
            at.push(None);
            continue;
        }
        let end = from + usize::try_from(size).map_err(|_| broken())?;
        if end > data.len() {
            return Ok(Step::More);
        }
        at.push(Some(from..end));
        from = end;
    }
    Ok(Step::Row(from))
}

/// How many bytes come before the first row, if they have all arrived.
fn header(data: &[u8]) -> Result<Option<usize>, String> {
    let known = data.len().min(SIGNATURE.len());
    if data[..known] != SIGNATURE[..known] {
        return Err("the server doesn't copy rows in PostgreSQL's format".into());
    }
    // Then come the flags, and an extension with its size.
    let Some(size) = data.get(SIGNATURE.len() + 4..).and_then(|rest| rest.first_chunk::<4>()) else { return Ok(None) };
    let end = SIGNATURE.len() + 8 + u32::from_be_bytes(*size) as usize;
    Ok((data.len() >= end).then_some(end))
}

/// Turns what the server copies into batches. `Ok(false)` when the receiver gave up before the end.
pub async fn pump<B: AsRef<[u8]>>(
    mut parts: impl Stream<Item = sqlx::Result<B>> + Unpin,
    columns: &[Column],
    out: &Batches,
) -> Result<bool, String> {
    let (mut batch, mut at) = (BatchBuilder::new(columns), vec![]);
    // The server sends a row in each part, but doesn't promise it.
    let mut left: Vec<u8> = vec![];
    let (mut started, mut ended) = (false, false);
    while let Some(part) = parts.next().await {
        let part = part.map_err(sql_error)?;
        let mut data = part.as_ref();
        if !left.is_empty() {
            left.extend_from_slice(data);
            data = &left;
        }
        let mut from = 0;
        if !started {
            if let Some(end) = header(data)? {
                (started, from) = (true, end);
            }
        }
        while started && !ended && from < data.len() {
            match row(&data[from..], &mut at)? {
                Step::More => break,
                Step::End => ended = true,
                Step::Row(size) => {
                    let fields = Fields { data: &data[from..], at: std::mem::take(&mut at) };
                    batch.push(&fields)?;
                    at = fields.at;
                    from += size;
                    if batch.rows == BATCH_ROWS && out.send(Ok(batch.finish()?)).await.is_err() {
                        return Ok(false);
                    }
                }
            }
        }
        left = if ended { vec![] } else { data[from..].to_vec() };
    }
    if !ended {
        return Err("the server stopped before the last row".into());
    }
    Ok(batch.rows == 0 || out.send(Ok(batch.finish()?)).await.is_ok())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::types::{ColType, Mapping};
    use crate::domain::values::{value, Value};

    fn copied() -> Vec<u8> {
        let mut all = SIGNATURE.to_vec();
        // Flags, and an extension of 3 bytes.
        all.extend([0, 0, 0, 0, 0, 0, 0, 3, 9, 9, 9]);
        for (n, text) in [(Some(7i64), Some("á")), (None, Some("")), (Some(-1), None)] {
            all.extend(2i16.to_be_bytes());
            for field in [n.map(|n| n.to_be_bytes().to_vec()), text.map(|t| t.as_bytes().to_vec())] {
                all.extend(field.as_ref().map_or(-1, |f| f.len() as i32).to_be_bytes());
                all.extend(field.unwrap_or_default());
            }
        }
        all.extend((-1i16).to_be_bytes());
        all
    }

    async fn read(parts: Vec<Vec<u8>>) -> Result<Vec<(Value, Value)>, String> {
        let column = |ty| Column {
            name: "c".into(),
            real: None,
            native: String::new(),
            nullable: true,
            pk: None,
            map: Mapping::opaque(ty, "c"),
        };
        let columns = [column(ColType::Int64), column(ColType::Text)];
        let (send, mut receive) = tokio::sync::mpsc::channel(9);
        pump(futures::stream::iter(parts.into_iter().map(sqlx::Result::Ok)), &columns, &send).await?;
        drop(send);
        let mut rows = vec![];
        while let Some(batch) = receive.recv().await {
            let batch = batch.unwrap();
            let get = |c: usize, r, ty| value(batch.column(c).as_ref(), r, ty);
            rows.extend((0..batch.num_rows()).map(|r| (get(0, r, ColType::Int64), get(1, r, ColType::Text))));
        }
        Ok(rows)
    }

    #[tokio::test]
    async fn parts_of_any_size() {
        let text = |t: &str| Value::Text(t.into());
        let rows = vec![(Value::Int(7), text("á")), (Value::Null, text("")), (Value::Int(-1), Value::Null)];
        let all = copied();
        for size in 1..=all.len() {
            assert_eq!(read(all.chunks(size).map(<[u8]>::to_vec).collect()).await.unwrap(), rows, "{size}");
        }
    }

    #[test]
    fn integers_of_every_size() {
        for n in [0i64, 1, -1, 127, -128] {
            for size in 1..=8 {
                let data = &n.to_be_bytes()[8 - size..];
                assert_eq!(Fields { data, at: vec![Some(0..size)] }.int(0), Ok(Some(n)), "{n} in {size}");
            }
        }
        assert_eq!(Fields { data: &i64::MIN.to_be_bytes(), at: vec![Some(0..8)] }.int(0), Ok(Some(i64::MIN)));
        assert!(Fields { data: &[], at: vec![Some(0..0)] }.int(0).is_err());
    }

    #[tokio::test]
    async fn a_copy_that_stops_is_an_error() {
        let all = copied();
        for end in 0..all.len() - 2 {
            assert!(read(vec![all[..end].to_vec()]).await.is_err(), "{end}");
        }
        assert!(read(vec![b"7\tsome text\n".to_vec()]).await.is_err());
    }
}
