use std::io::Write;
use std::net::TcpStream;
use std::thread;
use std::time::Duration;

use stormflow_core::{Result, Schema, Sink, StormFlowError, StreamEvent};

use crate::serde_format::SerdeFormat;

const INITIAL_BACKOFF_MS: u64 = 100;
const MAX_BACKOFF_MS: u64 = 30_000;

/// A sink that writes line-delimited records to a TCP connection
/// with exponential backoff reconnection on failure.
pub struct TcpSink {
    addr: String,
    format: SerdeFormat,
    schema: Schema,
    stream: Option<TcpStream>,
    backoff_ms: u64,
}

impl TcpSink {
    pub fn new(addr: String, format: SerdeFormat, schema: Schema) -> Self {
        Self {
            addr,
            format,
            schema,
            stream: None,
            backoff_ms: INITIAL_BACKOFF_MS,
        }
    }

    fn try_connect(&mut self) -> Result<()> {
        match TcpStream::connect(&self.addr) {
            Ok(stream) => {
                self.stream = Some(stream);
                self.backoff_ms = INITIAL_BACKOFF_MS;
                Ok(())
            }
            Err(e) => Err(StormFlowError::IoError(format!(
                "tcp connect '{}': {}",
                self.addr, e
            ))),
        }
    }

    fn reconnect(&mut self) -> Result<()> {
        self.stream = None;
        thread::sleep(Duration::from_millis(self.backoff_ms));
        let result = self.try_connect();
        if result.is_err() {
            self.backoff_ms = (self.backoff_ms * 2).min(MAX_BACKOFF_MS);
        }
        result
    }

    fn write_line(&mut self, line: &str) -> Result<()> {
        let data = format!("{}\n", line);
        // First attempt
        if let Some(stream) = &mut self.stream {
            match stream.write_all(data.as_bytes()) {
                Ok(()) => return Ok(()),
                Err(_) => {
                    // Connection lost, try reconnect
                    self.stream = None;
                }
            }
        }

        // Reconnect and retry once
        self.reconnect()?;
        if let Some(stream) = &mut self.stream {
            stream
                .write_all(data.as_bytes())
                .map_err(|e| StormFlowError::IoError(format!("tcp write: {}", e)))?;
        }
        Ok(())
    }
}

impl Sink for TcpSink {
    fn open(&mut self) -> Result<()> {
        self.try_connect()
    }

    fn write(&mut self, event: StreamEvent) -> Result<()> {
        if let StreamEvent::Data { row, .. } = event {
            let line = self.format.serialize_row(&row, &self.schema)?;
            self.write_line(&line)?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        if let Some(stream) = &mut self.stream {
            stream
                .flush()
                .map_err(|e| StormFlowError::IoError(format!("tcp flush: {}", e)))?;
        }
        Ok(())
    }

    fn close(&mut self) -> Result<()> {
        self.flush()?;
        self.stream = None;
        Ok(())
    }
}
