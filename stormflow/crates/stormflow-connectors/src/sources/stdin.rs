use std::io::{self, BufRead, BufReader};

use stormflow_core::{Result, Schema, Source, StormFlowError, StreamEvent};

use crate::serde_format::SerdeFormat;

/// A source that reads line-delimited records from standard input.
pub struct StdinSource {
    format: SerdeFormat,
    schema: Schema,
    event_time_col: Option<usize>,
    reader: Option<BufReader<io::Stdin>>,
}

impl StdinSource {
    pub fn new(format: SerdeFormat, schema: Schema) -> Self {
        Self {
            format,
            schema,
            event_time_col: None,
            reader: None,
        }
    }

    pub fn with_event_time_col(mut self, col: &str) -> Self {
        self.event_time_col = self.schema.index_of(col);
        self
    }

    fn extract_timestamp(&self, row: &stormflow_core::Row) -> i64 {
        if let Some(idx) = self.event_time_col {
            if let Some(v) = row.get(idx) {
                match v {
                    stormflow_core::Value::Timestamp(ts) => return *ts,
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

impl Source for StdinSource {
    fn open(&mut self) -> Result<()> {
        self.reader = Some(BufReader::new(io::stdin()));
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
            .map_err(|e| StormFlowError::IoError(format!("stdin read: {}", e)))?;

        if bytes_read == 0 {
            return Ok(None); // EOF
        }

        let trimmed = line.trim();
        if trimmed.is_empty() {
            return self.next();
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
