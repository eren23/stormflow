pub mod wire;
pub mod job_state;
pub mod job_manager;
pub mod http_api;
pub mod tcp_ingest;

use std::sync::Arc;

use job_manager::JobManager;
use tcp_ingest::{EventHandler, TcpIngestServer};

/// Combined HTTP + TCP server for StormFlow.
pub struct StormFlowServer {
    http_addr: String,
    tcp_addr: String,
    job_manager: Arc<JobManager>,
}

impl StormFlowServer {
    pub fn new(http_addr: impl Into<String>, tcp_addr: impl Into<String>) -> Self {
        Self {
            http_addr: http_addr.into(),
            tcp_addr: tcp_addr.into(),
            job_manager: Arc::new(JobManager::new()),
        }
    }

    /// Access the shared job manager.
    pub fn job_manager(&self) -> &Arc<JobManager> {
        &self.job_manager
    }

    /// Run both the HTTP API and TCP ingest servers until shutdown is signalled.
    pub async fn run(
        &self,
        event_handler: EventHandler,
        shutdown: tokio_util::sync::CancellationToken,
    ) -> std::io::Result<()> {
        let app = http_api::router(self.job_manager.clone());
        let listener = tokio::net::TcpListener::bind(&self.http_addr).await?;

        let tcp_server = TcpIngestServer::new(&self.tcp_addr);
        let tcp_shutdown = shutdown.clone();
        let http_shutdown = shutdown.clone();

        let tcp_handle = tokio::spawn(async move {
            tcp_server.run(event_handler, tcp_shutdown).await
        });

        let http_handle = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    http_shutdown.cancelled().await;
                })
                .await
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, e))
        });

        // Wait for either to finish (or shutdown)
        tokio::select! {
            r = tcp_handle => {
                let inner: std::io::Result<()> = r.unwrap();
                inner
            },
            r = http_handle => {
                let inner: std::io::Result<()> = r.unwrap();
                inner
            },
            _ = shutdown.cancelled() => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_stormflow_server_new() {
        let server = StormFlowServer::new("127.0.0.1:8080", "127.0.0.1:9090");
        assert_eq!(server.http_addr, "127.0.0.1:8080");
        assert_eq!(server.tcp_addr, "127.0.0.1:9090");
    }

    #[test]
    fn test_stormflow_server_job_manager() {
        let server = StormFlowServer::new("127.0.0.1:0", "127.0.0.1:0");
        let mgr = server.job_manager();
        // Should be able to access the job manager
        assert!(Arc::strong_count(mgr) >= 1);
    }

    #[tokio::test]
    async fn test_stormflow_server_shutdown() {
        let server = StormFlowServer::new("127.0.0.1:0", "127.0.0.1:0");
        let handler: EventHandler = Arc::new(|_| true);
        let cancel = tokio_util::sync::CancellationToken::new();
        let cancel2 = cancel.clone();

        // Cancel immediately
        cancel2.cancel();

        let result = server.run(handler, cancel).await;
        assert!(result.is_ok());
    }
}
