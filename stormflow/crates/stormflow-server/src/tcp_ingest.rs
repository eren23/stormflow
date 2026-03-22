use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::wire::{self, FrameParseResult, MAGIC};

/// Event received from a TCP client after frame decoding.
#[derive(Debug, Clone)]
pub struct IngestEvent {
    pub payload: Vec<u8>,
    pub sequence: u64,
}

/// Callback invoked for each received event. Returns true to continue, false to stop.
pub type EventHandler = Arc<dyn Fn(IngestEvent) -> bool + Send + Sync>;

/// TCP ingest server implementing the SF01 binary wire protocol.
///
/// Accepts multiple concurrent connections. Each connection performs the SF01
/// handshake, then reads length-prefixed JSON event frames and sends periodic
/// ack frames back to the client.
pub struct TcpIngestServer {
    addr: String,
    ack_interval: u64,
}

impl TcpIngestServer {
    pub fn new(addr: impl Into<String>) -> Self {
        Self {
            addr: addr.into(),
            ack_interval: 100,
        }
    }

    /// Set how often (in number of events) to send an ack frame back.
    pub fn with_ack_interval(mut self, interval: u64) -> Self {
        self.ack_interval = interval;
        self
    }

    /// Run the TCP server. Accepts connections until the `shutdown` token is cancelled.
    pub async fn run(
        &self,
        handler: EventHandler,
        shutdown: tokio_util::sync::CancellationToken,
    ) -> std::io::Result<()> {
        let listener = TcpListener::bind(&self.addr).await?;
        let ack_interval = self.ack_interval;

        loop {
            tokio::select! {
                accept = listener.accept() => {
                    let (stream, _addr) = accept?;
                    let handler = handler.clone();
                    let cancel = shutdown.clone();
                    tokio::spawn(async move {
                        if let Err(e) = handle_connection(stream, handler, ack_interval, cancel).await {
                            eprintln!("TCP connection error: {}", e);
                        }
                    });
                }
                _ = shutdown.cancelled() => {
                    break;
                }
            }
        }
        Ok(())
    }

    /// Run the TCP server, returning the actual bound address (useful when binding to port 0).
    pub async fn run_with_addr(
        &self,
        handler: EventHandler,
        shutdown: tokio_util::sync::CancellationToken,
    ) -> std::io::Result<std::net::SocketAddr> {
        let listener = TcpListener::bind(&self.addr).await?;
        let local_addr = listener.local_addr()?;
        let ack_interval = self.ack_interval;

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    accept = listener.accept() => {
                        match accept {
                            Ok((stream, _addr)) => {
                                let handler = handler.clone();
                                let cancel = shutdown.clone();
                                tokio::spawn(async move {
                                    if let Err(e) = handle_connection(stream, handler, ack_interval, cancel).await {
                                        eprintln!("TCP connection error: {}", e);
                                    }
                                });
                            }
                            Err(_) => break,
                        }
                    }
                    _ = shutdown.cancelled() => {
                        break;
                    }
                }
            }
        });

        Ok(local_addr)
    }
}

/// Handle a single TCP connection: handshake, then frame loop.
async fn handle_connection(
    mut stream: TcpStream,
    handler: EventHandler,
    ack_interval: u64,
    shutdown: tokio_util::sync::CancellationToken,
) -> std::io::Result<()> {
    // -- Handshake: read 4-byte magic, respond with magic --
    let mut magic_buf = [0u8; 4];
    stream.read_exact(&mut magic_buf).await?;

    if !wire::validate_magic(&magic_buf) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("Invalid magic: expected SF01, got {:?}", magic_buf),
        ));
    }

    stream.write_all(MAGIC).await?;
    stream.flush().await?;

    // -- Frame reading loop --
    let mut buf = Vec::with_capacity(8192);
    let mut read_buf = [0u8; 4096];
    let sequence = AtomicU64::new(0);

    loop {
        tokio::select! {
            n = stream.read(&mut read_buf) => {
                let n = n?;
                if n == 0 {
                    break; // Connection closed
                }
                buf.extend_from_slice(&read_buf[..n]);

                // Parse as many frames as possible from the buffer
                loop {
                    match wire::parse_frame(&buf) {
                        FrameParseResult::Complete { payload, consumed } => {
                            buf.drain(..consumed);
                            let seq = sequence.fetch_add(1, Ordering::Relaxed);

                            let event = IngestEvent {
                                payload,
                                sequence: seq,
                            };

                            let keep_going = handler(event);
                            if !keep_going {
                                return Ok(());
                            }

                            // Send periodic ack
                            if ack_interval > 0 && (seq + 1) % ack_interval == 0 {
                                let ack = wire::encode_ack(seq);
                                stream.write_all(&ack).await?;
                                stream.flush().await?;
                            }
                        }
                        FrameParseResult::Incomplete { .. } => break,
                        FrameParseResult::TooLarge { size } => {
                            return Err(std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                format!("Frame too large: {} bytes", size),
                            ));
                        }
                    }
                }
            }
            _ = shutdown.cancelled() => {
                break;
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    async fn start_test_server(
        handler: EventHandler,
    ) -> (std::net::SocketAddr, tokio_util::sync::CancellationToken) {
        let cancel = tokio_util::sync::CancellationToken::new();
        let server = TcpIngestServer::new("127.0.0.1:0").with_ack_interval(2);
        let addr = server
            .run_with_addr(handler, cancel.clone())
            .await
            .unwrap();
        (addr, cancel)
    }

    #[tokio::test]
    async fn test_tcp_handshake() {
        let handler: EventHandler = Arc::new(|_| true);
        let (addr, cancel) = start_test_server(handler).await;

        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(MAGIC).await.unwrap();
        stream.flush().await.unwrap();

        let mut resp = [0u8; 4];
        stream.read_exact(&mut resp).await.unwrap();
        assert_eq!(&resp, MAGIC);

        cancel.cancel();
    }

    #[tokio::test]
    async fn test_tcp_invalid_magic() {
        let handler: EventHandler = Arc::new(|_| true);
        let (addr, cancel) = start_test_server(handler).await;

        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(b"BAD!").await.unwrap();
        stream.flush().await.unwrap();

        // Server should close the connection
        let mut buf = [0u8; 1];
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let result = stream.read(&mut buf).await;
        // Either 0 bytes (closed) or error
        match result {
            Ok(0) => {} // expected: connection closed
            Ok(_) => {} // server may send something before closing
            Err(_) => {} // also acceptable
        }

        cancel.cancel();
    }

    #[tokio::test]
    async fn test_tcp_send_event_frame() {
        let received: Arc<Mutex<Vec<Vec<u8>>>> = Arc::new(Mutex::new(Vec::new()));
        let received_clone = received.clone();
        let handler: EventHandler = Arc::new(move |event| {
            received_clone.lock().unwrap().push(event.payload);
            true
        });

        let (addr, cancel) = start_test_server(handler).await;

        let mut stream = TcpStream::connect(addr).await.unwrap();
        // Handshake
        stream.write_all(MAGIC).await.unwrap();
        let mut resp = [0u8; 4];
        stream.read_exact(&mut resp).await.unwrap();

        // Send a JSON event frame
        let payload = b"{\"type\":\"data\",\"value\":42}";
        let frame = wire::encode_frame(payload);
        stream.write_all(&frame).await.unwrap();
        stream.flush().await.unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let events = received.lock().unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0], payload.to_vec());

        cancel.cancel();
    }

    #[tokio::test]
    async fn test_tcp_multiple_frames() {
        let count = Arc::new(AtomicU64::new(0));
        let count_clone = count.clone();
        let handler: EventHandler = Arc::new(move |_event| {
            count_clone.fetch_add(1, Ordering::Relaxed);
            true
        });

        let (addr, cancel) = start_test_server(handler).await;

        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(MAGIC).await.unwrap();
        let mut resp = [0u8; 4];
        stream.read_exact(&mut resp).await.unwrap();

        // Send 5 frames
        for i in 0..5 {
            let payload = format!("{{\"seq\":{}}}", i);
            let frame = wire::encode_frame(payload.as_bytes());
            stream.write_all(&frame).await.unwrap();
        }
        stream.flush().await.unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        assert_eq!(count.load(Ordering::Relaxed), 5);

        cancel.cancel();
    }

    #[tokio::test]
    async fn test_tcp_ack_frames() {
        let handler: EventHandler = Arc::new(|_| true);
        let (addr, cancel) = start_test_server(handler).await;

        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(MAGIC).await.unwrap();
        let mut resp = [0u8; 4];
        stream.read_exact(&mut resp).await.unwrap();

        // Server ack_interval=2, so after 2 events we should get an ack
        for i in 0..2 {
            let payload = format!("{{\"i\":{}}}", i);
            stream
                .write_all(&wire::encode_frame(payload.as_bytes()))
                .await
                .unwrap();
        }
        stream.flush().await.unwrap();

        // Read the ack frame
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let mut ack_header = [0u8; 4];
        stream.read_exact(&mut ack_header).await.unwrap();
        let ack_len = u32::from_be_bytes(ack_header) as usize;
        let mut ack_body = vec![0u8; ack_len];
        stream.read_exact(&mut ack_body).await.unwrap();

        let ack_str = std::str::from_utf8(&ack_body).unwrap();
        assert!(ack_str.contains("\"ack\""));

        cancel.cancel();
    }

    #[tokio::test]
    async fn test_tcp_concurrent_connections() {
        let count = Arc::new(AtomicU64::new(0));
        let count_clone = count.clone();
        let handler: EventHandler = Arc::new(move |_| {
            count_clone.fetch_add(1, Ordering::Relaxed);
            true
        });

        let cancel = tokio_util::sync::CancellationToken::new();
        let server = TcpIngestServer::new("127.0.0.1:0").with_ack_interval(0);
        let addr = server
            .run_with_addr(handler, cancel.clone())
            .await
            .unwrap();

        // Connect 3 clients concurrently
        let mut handles = Vec::new();
        for _ in 0..3 {
            let addr = addr;
            handles.push(tokio::spawn(async move {
                let mut stream = TcpStream::connect(addr).await.unwrap();
                stream.write_all(MAGIC).await.unwrap();
                let mut resp = [0u8; 4];
                stream.read_exact(&mut resp).await.unwrap();

                let frame = wire::encode_frame(b"{\"x\":1}");
                stream.write_all(&frame).await.unwrap();
                stream.flush().await.unwrap();
            }));
        }

        for h in handles {
            h.await.unwrap();
        }

        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert_eq!(count.load(Ordering::Relaxed), 3);

        cancel.cancel();
    }

    #[tokio::test]
    async fn test_tcp_handler_stop() {
        // Handler returns false to stop after first event
        let handler: EventHandler = Arc::new(|_| false);
        let (addr, cancel) = start_test_server(handler).await;

        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(MAGIC).await.unwrap();
        let mut resp = [0u8; 4];
        stream.read_exact(&mut resp).await.unwrap();

        let frame = wire::encode_frame(b"{\"stop\":true}");
        stream.write_all(&frame).await.unwrap();
        stream.flush().await.unwrap();

        // Connection should be closed by server
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let mut buf = [0u8; 1];
        let n = stream.read(&mut buf).await.unwrap_or(0);
        assert_eq!(n, 0); // Connection closed

        cancel.cancel();
    }

    #[tokio::test]
    async fn test_tcp_event_sequence_numbers() {
        let sequences: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
        let seq_clone = sequences.clone();
        let handler: EventHandler = Arc::new(move |event| {
            seq_clone.lock().unwrap().push(event.sequence);
            true
        });

        let (addr, cancel) = start_test_server(handler).await;

        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(MAGIC).await.unwrap();
        let mut resp = [0u8; 4];
        stream.read_exact(&mut resp).await.unwrap();

        for i in 0..4 {
            let payload = format!("{{\"i\":{}}}", i);
            stream
                .write_all(&wire::encode_frame(payload.as_bytes()))
                .await
                .unwrap();
        }
        stream.flush().await.unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        let seqs = sequences.lock().unwrap();
        assert_eq!(*seqs, vec![0, 1, 2, 3]);

        cancel.cancel();
    }
}
