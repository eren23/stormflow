use std::io::{self, Write};

use stormflow_core::{Result, Schema, Sink, StormFlowError, StreamEvent};

use crate::serde_format::SerdeFormat;

/// A sink that writes line-delimited records to standard output.
pub struct StdoutSink {
    format: SerdeFormat,
    schema: Schema,
}

impl StdoutSink {
    pub fn new(format: SerdeFormat, schema: Schema) -> Self {
        Self { format, schema }
    }
}

impl Sink for StdoutSink {
    fn open(&mut self) -> Result<()> {
        Ok(())
    }

    fn write(&mut self, event: StreamEvent) -> Result<()> {
        if let StreamEvent::Data { row, .. } = event {
            let line = self.format.serialize_row(&row, &self.schema)?;
            let stdout = io::stdout();
            let mut handle = stdout.lock();
            writeln!(handle, "{}", line)
                .map_err(|e| StormFlowError::IoError(format!("stdout write: {}", e)))?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        let stdout = io::stdout();
        let mut handle = stdout.lock();
        handle
            .flush()
            .map_err(|e| StormFlowError::IoError(format!("stdout flush: {}", e)))?;
        Ok(())
    }

    fn close(&mut self) -> Result<()> {
        self.flush()
    }
}
