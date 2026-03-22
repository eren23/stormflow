use std::io::{BufRead, BufReader};
use std::net::{TcpListener, TcpStream};

use stormflow_core::{Result, Schema, Source, StormFlowError, StreamEvent};

use crate::serde_format::SerdeFormat;

/// A source that accepts TCP connections and reads line-delimited records.
///
/// Binds a `TcpListener`, accepts connections one at a time, and reads
/// lines from each connection until it closes, then accepts the next one.
pub struct TcpSource {
    addr: String,
    format: SerdeFormat,
    schema: Schema,
    event_time_col: Option<usize>,
    listener: Option<TcpListener>,
    current_reader: Option<BufReader<TcpStream>>,
}

impl TcpSource {
    pub fn new(addr: String, format: SerdeFormat, schema: Schema) -> Self {
        Self {
            addr,
            format,
            schema,
            event_time_col: None,
            listener: None,
            current_reader: None,
        }
    }

    pub fn with_event_time_col(mut self, col: &str) -> Self {
        self.event_time_col = self.schema.index_of(col);
        self
    }

    /// Return the local address the listener is bound to.
    /// Useful when binding to port 0 to discover the assigned port.
    pub fn local_addr(&self) -> Result<std::net::SocketAddr> {
        self.listener
            .as_ref()
            .ok_or_else(|| StormFlowError::SourceError("source not opened".into()))?
            .local_addr()
            .map_err(|e| StormFlowError::IoError(format!("local_addr: {}", e)))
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

    /// Try to read the next line from the current connection,
    /// or accept a new connection if none is active.
    fn try_read_line(&mut self) -> Result<Option<String>> {
        // Try current connection first
        if let Some(reader) = &mut self.current_reader {
            let mut line = String::new();
            match reader.read_line(&mut line) {
                Ok(0) => {
                    // Connection closed
                    self.current_reader = None;
                }
                Ok(_) => return Ok(Some(line)),
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    return Ok(None);
                }
                Err(e) => {
                    self.current_reader = None;
                    return Err(StormFlowError::IoError(format!("tcp read: {}", e)));
                }
            }
        }

        // Accept a new connection
        let listener = self
            .listener
            .as_ref()
            .ok_or_else(|| StormFlowError::SourceError("source not opened".into()))?;

        match listener.accept() {
            Ok((stream, _addr)) => {
                self.current_reader = Some(BufReader::new(stream));
                // Recurse to read from the new connection
                self.try_read_line()
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => Ok(None),
            Err(e) => Err(StormFlowError::IoError(format!("tcp accept: {}", e))),
        }
    }
}

impl Source for TcpSource {
    fn open(&mut self) -> Result<()> {
        let listener = TcpListener::bind(&self.addr)
            .map_err(|e| StormFlowError::IoError(format!("bind '{}': {}", self.addr, e)))?;
        // Non-blocking so next() can return None instead of blocking forever
        listener
            .set_nonblocking(true)
            .map_err(|e| StormFlowError::IoError(format!("set_nonblocking: {}", e)))?;
        self.listener = Some(listener);
        Ok(())
    }

    fn next(&mut self) -> Result<Option<StreamEvent>> {
        match self.try_read_line()? {
            Some(line) => {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    return self.next();
                }
                let row = self.format.deserialize_row(trimmed, &self.schema)?;
                let ts = self.extract_timestamp(&row);
                Ok(Some(StreamEvent::data(row, ts)))
            }
            None => Ok(None),
        }
    }

    fn close(&mut self) -> Result<()> {
        self.current_reader = None;
        self.listener = None;
        Ok(())
    }
}
