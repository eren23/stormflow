use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;

use stormflow_core::{Result, Schema, Sink, StormFlowError, StreamEvent};

use crate::serde_format::SerdeFormat;

/// A sink that batches records and sends them as HTTP POST requests
/// to a webhook endpoint.
pub struct HttpWebhookSink {
    url: String,
    host: String,
    port: u16,
    path: String,
    format: SerdeFormat,
    schema: Schema,
    batch_size: usize,
    buffer: Vec<String>,
}

impl HttpWebhookSink {
    /// Create a new sink that POSTs to the given URL.
    ///
    /// `url` should be in the form `http://host:port/path`.
    /// `batch_size` controls how many records are batched per POST (minimum 1).
    pub fn new(url: String, format: SerdeFormat, schema: Schema, batch_size: usize) -> Result<Self> {
        let (host, port, path) = parse_http_url(&url)?;
        Ok(Self {
            url,
            host,
            port,
            path,
            format,
            schema,
            batch_size: batch_size.max(1),
            buffer: Vec::new(),
        })
    }

    fn send_batch(&mut self) -> Result<()> {
        if self.buffer.is_empty() {
            return Ok(());
        }

        let body = self.buffer.join("\n");
        self.buffer.clear();

        let addr = format!("{}:{}", self.host, self.port);
        let mut stream = TcpStream::connect(&addr)
            .map_err(|e| StormFlowError::IoError(format!("http connect '{}': {}", self.url, e)))?;

        let content_type = match &self.format {
            SerdeFormat::Json => "application/x-ndjson",
            SerdeFormat::Csv => "text/csv",
        };

        let request = format!(
            "POST {} HTTP/1.1\r\nHost: {}:{}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            self.path, self.host, self.port, content_type, body.len(), body
        );

        stream
            .write_all(request.as_bytes())
            .map_err(|e| StormFlowError::IoError(format!("http write: {}", e)))?;
        stream
            .flush()
            .map_err(|e| StormFlowError::IoError(format!("http flush: {}", e)))?;

        // Read response status
        let mut reader = BufReader::new(&stream);
        let mut status_line = String::new();
        reader
            .read_line(&mut status_line)
            .map_err(|e| StormFlowError::IoError(format!("http read response: {}", e)))?;

        if !status_line.contains("200") && !status_line.contains("201") && !status_line.contains("204") {
            return Err(StormFlowError::SinkError(format!(
                "HTTP POST failed: {}",
                status_line.trim()
            )));
        }

        Ok(())
    }
}

impl Sink for HttpWebhookSink {
    fn open(&mut self) -> Result<()> {
        self.buffer.clear();
        Ok(())
    }

    fn write(&mut self, event: StreamEvent) -> Result<()> {
        if let StreamEvent::Data { row, .. } = event {
            let line = self.format.serialize_row(&row, &self.schema)?;
            self.buffer.push(line);
            if self.buffer.len() >= self.batch_size {
                self.send_batch()?;
            }
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        self.send_batch()
    }

    fn close(&mut self) -> Result<()> {
        self.flush()
    }
}

/// Parse a simple HTTP URL into (host, port, path).
fn parse_http_url(url: &str) -> Result<(String, u16, String)> {
    let rest = url
        .strip_prefix("http://")
        .ok_or_else(|| StormFlowError::ConfigError(format!("URL must start with http://: {}", url)))?;

    let (host_port, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, "/"),
    };

    let (host, port) = match host_port.find(':') {
        Some(idx) => {
            let h = &host_port[..idx];
            let p: u16 = host_port[idx + 1..]
                .parse()
                .map_err(|e| StormFlowError::ConfigError(format!("invalid port: {}", e)))?;
            (h.to_string(), p)
        }
        None => (host_port.to_string(), 80),
    };

    Ok((host, port, path.to_string()))
}
