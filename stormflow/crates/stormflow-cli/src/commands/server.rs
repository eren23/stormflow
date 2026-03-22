use std::sync::Arc;

use stormflow_server::StormFlowServer;
use stormflow_server::tcp_ingest::EventHandler;

/// Start the StormFlow server (HTTP API + TCP ingest).
pub async fn execute(http_addr: &str, tcp_addr: &str) {
    let server = StormFlowServer::new(http_addr, tcp_addr);
    let cancel = tokio_util::sync::CancellationToken::new();

    // Default event handler: accept all ingest events
    let handler: EventHandler = Arc::new(|_event| true);

    eprintln!("StormFlow server starting...");
    eprintln!("  HTTP API: {http_addr}");
    eprintln!("  TCP Ingest: {tcp_addr}");

    // Install ctrl-c handler
    let cancel_clone = cancel.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            eprintln!("\nShutting down...");
            cancel_clone.cancel();
        }
    });

    if let Err(e) = server.run(handler, cancel).await {
        eprintln!("server error: {e}");
        std::process::exit(2);
    }
}
