use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use stormflow_core::{Result, Schema, Source, StormFlowError, StreamEvent};

use crate::serde_format::SerdeFormat;

/// A source backed by a background HTTP server.
///
/// Spawns a thread that listens for HTTP POST requests and pushes
/// the request body lines into an internal channel.  `next()` reads
/// from the channel.
pub struct HttpSource {
    addr: String,
    format: SerdeFormat,
    schema: Schema,
    event_time_col: Option<usize>,
    receiver: Mutex<Option<Receiver<String>>>,
    shutdown: Arc<AtomicBool>,
    handle: Mutex<Option<thread::JoinHandle<()>>>,
}

impl HttpSource {
    pub fn new(addr: String, format: SerdeFormat, schema: Schema) -> Self {
        Self {
            addr,
            format,
            schema,
            event_time_col: None,
            receiver: Mutex::new(None),
            shutdown: Arc::new(AtomicBool::new(false)),
            handle: Mutex::new(None),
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

impl Source for HttpSource {
    fn open(&mut self) -> Result<()> {
        let listener = TcpListener::bind(&self.addr)
            .map_err(|e| StormFlowError::IoError(format!("http bind '{}': {}", self.addr, e)))?;
        listener
            .set_nonblocking(false)
            .map_err(|e| StormFlowError::IoError(format!("set_nonblocking: {}", e)))?;

        // Short accept timeout so the thread can check shutdown flag
        let accept_timeout = Duration::from_millis(200);

        let (tx, rx) = mpsc::channel();
        let shutdown = self.shutdown.clone();

        let handle = thread::spawn(move || {
            // Set a timeout so accept doesn't block forever
            listener
                .set_nonblocking(true)
                .expect("set_nonblocking on http listener");

            while !shutdown.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        if let Err(_) = Self::handle_http_connection(stream, &tx) {
                            // Connection handling failed, continue accepting
                        }
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(accept_timeout);
                    }
                    Err(_) => break,
                }
            }
        });

        *self.receiver.lock().unwrap() = Some(rx);
        *self.handle.lock().unwrap() = Some(handle);
        Ok(())
    }

    fn next(&mut self) -> Result<Option<StreamEvent>> {
        let guard = self.receiver.lock().unwrap();
        let rx = guard
            .as_ref()
            .ok_or_else(|| StormFlowError::SourceError("http source not opened".into()))?;

        match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(line) => {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    drop(guard);
                    return self.next();
                }
                let row = self.format.deserialize_row(trimmed, &self.schema)?;
                let ts = self.extract_timestamp(&row);
                Ok(Some(StreamEvent::data(row, ts)))
            }
            Err(mpsc::RecvTimeoutError::Timeout) => Ok(None),
            Err(mpsc::RecvTimeoutError::Disconnected) => Ok(None),
        }
    }

    fn close(&mut self) -> Result<()> {
        self.shutdown.store(true, Ordering::Relaxed);
        let handle = self.handle.lock().unwrap().take();
        if let Some(h) = handle {
            let _ = h.join();
        }
        *self.receiver.lock().unwrap() = None;
        Ok(())
    }
}

impl HttpSource {
    /// Read an HTTP request from a TCP connection, extract the body,
    /// and send each line to the channel.
    fn handle_http_connection(
        stream: std::net::TcpStream,
        tx: &mpsc::Sender<String>,
    ) -> std::io::Result<()> {
        let mut reader = BufReader::new(&stream);

        // Read request line
        let mut request_line = String::new();
        reader.read_line(&mut request_line)?;

        // Read headers, extract Content-Length
        let mut content_length: usize = 0;
        loop {
            let mut header = String::new();
            reader.read_line(&mut header)?;
            let trimmed = header.trim();
            if trimmed.is_empty() {
                break; // end of headers
            }
            if let Some(val) = trimmed.strip_prefix("Content-Length:") {
                if let Ok(len) = val.trim().parse::<usize>() {
                    content_length = len;
                }
            }
            if let Some(val) = trimmed.strip_prefix("content-length:") {
                if let Ok(len) = val.trim().parse::<usize>() {
                    content_length = len;
                }
            }
        }

        // Read body
        if content_length > 0 {
            let mut body = vec![0u8; content_length];
            std::io::Read::read_exact(&mut reader, &mut body)?;
            let body_str = String::from_utf8_lossy(&body);
            for line in body_str.lines() {
                if !line.trim().is_empty() {
                    let _ = tx.send(line.to_string());
                }
            }
        }

        // Send 200 OK response
        let response = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
        let mut writer = &stream;
        let _ = writer.write_all(response.as_bytes());
        let _ = writer.flush();

        Ok(())
    }
}
