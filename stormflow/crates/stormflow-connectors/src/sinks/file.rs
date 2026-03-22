use std::fs::File;
use std::io::{BufWriter, Write};

use stormflow_core::{Result, Schema, Sink, StormFlowError, StreamEvent};

use crate::serde_format::SerdeFormat;

/// A sink that writes line-delimited records to a file.
pub struct FileSink {
    path: String,
    format: SerdeFormat,
    schema: Schema,
    writer: Option<BufWriter<File>>,
    write_offset: u64,
    committed_offset: u64,
}

impl FileSink {
    pub fn new(path: String, format: SerdeFormat, schema: Schema) -> Self {
        Self {
            path,
            format,
            schema,
            writer: None,
            write_offset: 0,
            committed_offset: 0,
        }
    }

    /// Current write offset (bytes written so far).
    pub fn write_offset(&self) -> u64 {
        self.write_offset
    }

    /// Last committed offset.
    pub fn committed_offset(&self) -> u64 {
        self.committed_offset
    }

    /// Commit: flush buffered data and record the current offset.
    pub fn commit(&mut self) -> Result<()> {
        self.flush()?;
        self.committed_offset = self.write_offset;
        Ok(())
    }
}

impl Sink for FileSink {
    fn open(&mut self) -> Result<()> {
        let file = File::create(&self.path)
            .map_err(|e| StormFlowError::IoError(format!("create '{}': {}", self.path, e)))?;
        self.writer = Some(BufWriter::new(file));
        self.write_offset = 0;
        self.committed_offset = 0;
        Ok(())
    }

    fn write(&mut self, event: StreamEvent) -> Result<()> {
        if let StreamEvent::Data { row, .. } = event {
            let writer = self
                .writer
                .as_mut()
                .ok_or_else(|| StormFlowError::SinkError("sink not opened".into()))?;

            let line = self.format.serialize_row(&row, &self.schema)?;
            let bytes = format!("{}\n", line);
            writer
                .write_all(bytes.as_bytes())
                .map_err(|e| StormFlowError::IoError(format!("write: {}", e)))?;
            self.write_offset += bytes.len() as u64;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        if let Some(w) = self.writer.as_mut() {
            w.flush()
                .map_err(|e| StormFlowError::IoError(format!("flush: {}", e)))?;
        }
        Ok(())
    }

    fn close(&mut self) -> Result<()> {
        self.flush()?;
        self.writer = None;
        Ok(())
    }
}
