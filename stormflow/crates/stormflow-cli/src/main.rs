mod commands;
mod output;

use std::path::PathBuf;

use clap::{Parser, Subcommand};

/// StormFlow — distributed stream processing engine.
#[derive(Parser, Debug)]
#[command(name = "stormflow", version, about)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand, Debug)]
pub enum Command {
    /// Execute a query locally.
    Run {
        /// Path to the SQL query file.
        query_file: PathBuf,

        /// Checkpoint interval in milliseconds.
        #[arg(long, default_value_t = 30000)]
        checkpoint_interval: u64,

        /// Channel capacity between DAG nodes.
        #[arg(long, default_value_t = 1024)]
        channel_capacity: usize,
    },

    /// Submit a query to a remote server.
    Submit {
        /// Path to the SQL query file.
        query_file: PathBuf,

        /// Server base URL.
        #[arg(long, default_value = "http://127.0.0.1:8080")]
        server: String,
    },

    /// List all jobs on a remote server.
    Jobs {
        /// Server base URL.
        #[arg(long, default_value = "http://127.0.0.1:8080")]
        server: String,
    },

    /// Inspect a specific job on a remote server.
    Inspect {
        /// The job ID to inspect.
        job_id: String,

        /// Server base URL.
        #[arg(long, default_value = "http://127.0.0.1:8080")]
        server: String,
    },

    /// Trigger a checkpoint for a running job.
    Checkpoint {
        /// The job ID to checkpoint.
        job_id: String,

        /// Server base URL.
        #[arg(long, default_value = "http://127.0.0.1:8080")]
        server: String,
    },

    /// Start the StormFlow server.
    Server {
        /// HTTP API listen address.
        #[arg(long, default_value = "127.0.0.1:8080")]
        http: String,

        /// TCP ingest listen address.
        #[arg(long, default_value = "127.0.0.1:9090")]
        tcp: String,
    },
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();

    match cli.command {
        Command::Run {
            query_file,
            checkpoint_interval,
            channel_capacity,
        } => {
            commands::run::execute(query_file, checkpoint_interval, channel_capacity).await;
        }
        Command::Submit { query_file, server } => {
            commands::submit::execute(query_file, &server).await;
        }
        Command::Jobs { server } => {
            commands::jobs::execute(&server).await;
        }
        Command::Inspect { job_id, server } => {
            commands::inspect::execute(&job_id, &server).await;
        }
        Command::Checkpoint { job_id, server } => {
            commands::checkpoint::execute(&job_id, &server).await;
        }
        Command::Server { http, tcp } => {
            commands::server::execute(&http, &tcp).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    // -----------------------------------------------------------------------
    // Argument parsing tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_parse_run_command() {
        let cli = Cli::parse_from(["stormflow", "run", "query.sql"]);
        match cli.command {
            Command::Run {
                query_file,
                checkpoint_interval,
                channel_capacity,
            } => {
                assert_eq!(query_file, PathBuf::from("query.sql"));
                assert_eq!(checkpoint_interval, 30000);
                assert_eq!(channel_capacity, 1024);
            }
            _ => panic!("expected Run command"),
        }
    }

    #[test]
    fn test_parse_run_with_options() {
        let cli = Cli::parse_from([
            "stormflow",
            "run",
            "my_query.sql",
            "--checkpoint-interval",
            "5000",
            "--channel-capacity",
            "256",
        ]);
        match cli.command {
            Command::Run {
                query_file,
                checkpoint_interval,
                channel_capacity,
            } => {
                assert_eq!(query_file, PathBuf::from("my_query.sql"));
                assert_eq!(checkpoint_interval, 5000);
                assert_eq!(channel_capacity, 256);
            }
            _ => panic!("expected Run command"),
        }
    }

    #[test]
    fn test_parse_submit_command() {
        let cli = Cli::parse_from(["stormflow", "submit", "job.sql"]);
        match cli.command {
            Command::Submit { query_file, server } => {
                assert_eq!(query_file, PathBuf::from("job.sql"));
                assert_eq!(server, "http://127.0.0.1:8080");
            }
            _ => panic!("expected Submit command"),
        }
    }

    #[test]
    fn test_parse_submit_with_server() {
        let cli = Cli::parse_from([
            "stormflow",
            "submit",
            "job.sql",
            "--server",
            "http://prod:9000",
        ]);
        match cli.command {
            Command::Submit { server, .. } => {
                assert_eq!(server, "http://prod:9000");
            }
            _ => panic!("expected Submit command"),
        }
    }

    #[test]
    fn test_parse_jobs_command() {
        let cli = Cli::parse_from(["stormflow", "jobs"]);
        match cli.command {
            Command::Jobs { server } => {
                assert_eq!(server, "http://127.0.0.1:8080");
            }
            _ => panic!("expected Jobs command"),
        }
    }

    #[test]
    fn test_parse_inspect_command() {
        let cli = Cli::parse_from(["stormflow", "inspect", "abc-123"]);
        match cli.command {
            Command::Inspect { job_id, server } => {
                assert_eq!(job_id, "abc-123");
                assert_eq!(server, "http://127.0.0.1:8080");
            }
            _ => panic!("expected Inspect command"),
        }
    }

    #[test]
    fn test_parse_checkpoint_command() {
        let cli = Cli::parse_from(["stormflow", "checkpoint", "job-42"]);
        match cli.command {
            Command::Checkpoint { job_id, server } => {
                assert_eq!(job_id, "job-42");
                assert_eq!(server, "http://127.0.0.1:8080");
            }
            _ => panic!("expected Checkpoint command"),
        }
    }

    #[test]
    fn test_parse_server_command_defaults() {
        let cli = Cli::parse_from(["stormflow", "server"]);
        match cli.command {
            Command::Server { http, tcp } => {
                assert_eq!(http, "127.0.0.1:8080");
                assert_eq!(tcp, "127.0.0.1:9090");
            }
            _ => panic!("expected Server command"),
        }
    }

    #[test]
    fn test_parse_server_command_custom() {
        let cli = Cli::parse_from([
            "stormflow",
            "server",
            "--http",
            "0.0.0.0:3000",
            "--tcp",
            "0.0.0.0:4000",
        ]);
        match cli.command {
            Command::Server { http, tcp } => {
                assert_eq!(http, "0.0.0.0:3000");
                assert_eq!(tcp, "0.0.0.0:4000");
            }
            _ => panic!("expected Server command"),
        }
    }

    #[test]
    fn test_parse_missing_subcommand_fails() {
        let result = Cli::try_parse_from(["stormflow"]);
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_unknown_subcommand_fails() {
        let result = Cli::try_parse_from(["stormflow", "foobar"]);
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_run_missing_file_fails() {
        let result = Cli::try_parse_from(["stormflow", "run"]);
        assert!(result.is_err());
    }

    // -----------------------------------------------------------------------
    // Output formatting tests (additional, beyond output.rs unit tests)
    // -----------------------------------------------------------------------

    #[test]
    fn test_output_format_status_all_variants() {
        use crate::output::format_status;
        // All known statuses produce colored output
        for status in &["running", "failed", "completed", "pending", "cancelled"] {
            let formatted = format_status(status);
            assert!(formatted.contains(status));
            assert!(formatted.contains("\x1b["));
        }
    }

    #[test]
    fn test_output_format_table_single_column() {
        use crate::output::format_table;
        let rows = vec![vec!["alpha".into()], vec!["beta".into()]];
        let result = format_table(&["ITEM"], &rows);
        assert!(result.contains("ITEM"));
        assert!(result.contains("alpha"));
        assert!(result.contains("beta"));
        assert_eq!(result.lines().count(), 4); // header + sep + 2 rows
    }
}
