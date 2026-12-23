//! Tables that the program gives, such as a ResultSet that came from somewhere
//! else. They wait in a temporary file, so they may be larger than the memory.

use std::collections::HashMap;
use std::fs::File;
use std::sync::Arc;

use arrow_ipc::reader::FileReader;
use arrow_ipc::writer::FileWriter;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::catalog::streaming::StreamingTable;
use datafusion::catalog::TableProvider;
use datafusion::common::exec_datafusion_err;
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_plan::stream::RecordBatchReceiverStreamBuilder;
use datafusion::physical_plan::streaming::PartitionStream;
use tempfile::NamedTempFile;

use crate::domain::types::{arrow_schema, Column};

/// Where the schema says how many rows there are, for the estimates.
pub const ROWS: &str = "trevo.rows";

#[derive(Debug)]
pub struct KeptTable {
    pub columns: Vec<Column>,
    schema: SchemaRef,
    /// Deleted with the table.
    file: NamedTempFile,
}

/// A table that is still arriving.
pub struct Keeping {
    file: NamedTempFile,
    writer: FileWriter<File>,
    pub columns: Vec<Column>,
    schema: SchemaRef,
    rows: u64,
}

impl Keeping {
    pub fn new(columns: Vec<Column>) -> Result<Self, String> {
        let schema = arrow_schema(&columns);
        let wrong = |e: &dyn std::fmt::Display| format!("can't write a temporary file: {e}");
        let file = NamedTempFile::new().map_err(|e| wrong(&e))?;
        let writer = FileWriter::try_new(file.reopen().map_err(|e| wrong(&e))?, &schema).map_err(|e| wrong(&e))?;
        Ok(Self { file, writer, columns, schema, rows: 0 })
    }

    pub fn push(&mut self, batch: &RecordBatch) -> Result<(), String> {
        self.rows += batch.num_rows() as u64;
        self.writer.write(batch).map_err(|e| format!("can't write a temporary file: {e}"))
    }

    pub fn finish(mut self) -> Result<KeptTable, String> {
        self.writer.finish().map_err(|e| format!("can't write a temporary file: {e}"))?;
        let metadata = HashMap::from([(ROWS.to_string(), self.rows.to_string())]);
        let schema = Arc::new(self.schema.as_ref().clone().with_metadata(metadata));
        Ok(KeptTable { columns: self.columns, schema, file: self.file })
    }
}

/// A reading of it, which keeps the file while it lasts.
#[derive(Debug)]
struct KeptReading(Arc<KeptTable>);

impl PartitionStream for KeptReading {
    fn schema(&self) -> &SchemaRef {
        &self.0.schema
    }

    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        let mut stream = RecordBatchReceiverStreamBuilder::new(self.0.schema.clone(), 2);
        let (out, table) = (stream.tx(), self.0.clone());
        stream.spawn_blocking(move || {
            let wrong = |e: &dyn std::fmt::Display| exec_datafusion_err!("can't read a temporary file: {e}");
            let file = table.file.reopen().map_err(|e| wrong(&e))?;
            for batch in FileReader::try_new_buffered(file, None).map_err(|e| wrong(&e))? {
                // The file doesn't have the number of rows, and some joins compare the schemas.
                let batch = batch.and_then(|b| b.with_schema(table.schema.clone()));
                if out.blocking_send(batch.map_err(|e| wrong(&e))).is_err() {
                    break;
                }
            }
            Ok(())
        });
        stream.build()
    }
}

pub fn provider(table: &Arc<KeptTable>) -> Result<Arc<dyn TableProvider>> {
    let reading = Arc::new(KeptReading(table.clone()));
    Ok(Arc::new(StreamingTable::try_new(table.schema.clone(), vec![reading])?))
}
