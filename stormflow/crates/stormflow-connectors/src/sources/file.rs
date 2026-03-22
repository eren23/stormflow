use std::fs::File;
use std::io::{BufRead, BufReader};

use stormflow_core::{Result, Schema, Source, StormFlowError, StreamEvent, Value};

use crate::serde_format::SerdeFormat;

/// A source that reads line-delimited records from a file.
pub struct FileSource {
    path: String,
    format: SerdeFormat,
    schema: Schema,
    event_time_col: Option<usize>,
    reader: Option<BufReader<File>>,
    byte_offset: u64,
}

impl FileSource {
    pub fn new(path: String, format: SerdeFormat, schema: Schema) -> Self {
        Self {
            path,
            format,
            schema,
            event_time_col: None,
            reader: None,
            byte_offset: 0,
        }
    }

    /// Set the column name used to extract event-time timestamps.
    pub fn with_event_time_col(mut self, col: &str) -> Self {
        self.event_time_col = self.schema.index_of(col);
        self
    }

    /// Current byte offset into the file (for checkpointing).
    pub fn byte_offset(&self) -> u64 {
        self.byte_offset
    }

    fn extract_timestamp(&self, row: &stormflow_core::Row) -> i64 {
        if let Some(idx) = self.event_time_col {
            if let Some(v) = row.get(idx) {
                match v {
                    Value::Timestamp(ts) => return *ts,
                    other => {
                        if let Some(ts) = other.to_f64() {
                            return ts as i64;
                        }
                    }
                }
            }
        }
        stormflow_core::now_millis()
    }
}

impl Source for FileSource {
    fn open(&mut self) -> Result<()> {
        let file = File::open(&self.path)
            .map_err(|e| StormFlowError::IoError(format!("open '{}': {}", self.path, e)))?;
        self.reader = Some(BufReader::new(file));
        self.byte_offset = 0;
        Ok(())
    }

    fn next(&mut self) -> Result<Option<StreamEvent>> {
        let reader = self
            .reader
            .as_mut()
            .ok_or_else(|| StormFlowError::SourceError("source not opened".into()))?;

        let mut line = String::new();
        let bytes_read = reader
            .read_line(&mut line)
            .map_err(|e| StormFlowError::IoError(format!("read: {}", e)))?;

        if bytes_read == 0 {
            return Ok(None); // EOF
        }

        self.byte_offset += bytes_read as u64;

        let trimmed = line.trim();
        if trimmed.is_empty() {
            return self.next(); // skip blank lines
        }

        let row = self.format.deserialize_row(trimmed, &self.schema)?;
        let ts = self.extract_timestamp(&row);
        Ok(Some(StreamEvent::data(row, ts)))
    }

    fn close(&mut self) -> Result<()> {
        self.reader = None;
        Ok(())
    }
}
