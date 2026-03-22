use std::process;

use crate::output::{format_dag, format_status};

/// Inspect a specific job on a remote StormFlow server.
pub async fn execute(job_id: &str, server: &str) {
    let url = format!("{server}/api/v1/jobs/{job_id}");
    let client = reqwest::Client::new();

    match client.get(&url).send().await {
        Ok(resp) => {
            let status = resp.status();
            match resp.json::<serde_json::Value>().await {
                Ok(json) => {
                    if !status.is_success() {
                        eprintln!(
                            "server error ({}): {}",
                            status,
                            json.get("error")
                                .and_then(|v| v.as_str())
                                .unwrap_or("unknown error")
                        );
                        process::exit(1);
                    }

                    println!("Job: {}", json["id"].as_str().unwrap_or("-"));
                    println!("Name: {}", json["name"].as_str().unwrap_or("-"));
                    println!(
                        "Status: {}",
                        format_status(json["status"].as_str().unwrap_or("unknown"))
                    );
                    println!("Query: {}", json["query"].as_str().unwrap_or("-"));

                    if let Some(metrics) = json.get("metrics") {
                        println!(
                            "Events processed: {}",
                            metrics["events_processed"].as_u64().unwrap_or(0)
                        );
                        println!(
                            "Nodes executed: {}",
                            metrics["nodes_executed"].as_u64().unwrap_or(0)
                        );
                        println!(
                            "Checkpoints: {}",
                            metrics["checkpoints_completed"].as_u64().unwrap_or(0)
                        );
                        println!(
                            "Elapsed: {}ms",
                            metrics["elapsed_ms"].as_u64().unwrap_or(0)
                        );
                    }

                    if let Some(err) = json.get("error_message").and_then(|v| v.as_str()) {
                        println!("Error: {err}");
                    }

                    // Print DAG if available
                    if let Some(dag) = json.get("dag") {
                        if let (Some(nodes_arr), Some(edges_arr)) =
                            (dag["nodes"].as_array(), dag["edges"].as_array())
                        {
                            let nodes: Vec<(usize, String, String)> = nodes_arr
                                .iter()
                                .map(|n| {
                                    (
                                        n["id"].as_u64().unwrap_or(0) as usize,
                                        n["name"]
                                            .as_str()
                                            .unwrap_or("?")
                                            .to_string(),
                                        n["kind"]
                                            .as_str()
                                            .unwrap_or("?")
                                            .to_string(),
                                    )
                                })
                                .collect();
                            let edges: Vec<(usize, usize)> = edges_arr
                                .iter()
                                .map(|e| {
                                    (
                                        e["from"].as_u64().unwrap_or(0) as usize,
                                        e["to"].as_u64().unwrap_or(0) as usize,
                                    )
                                })
                                .collect();
                            println!("\nExecution DAG:");
                            print!("{}", format_dag(&nodes, &edges));
                        }
                    }
                }
                Err(e) => {
                    eprintln!("error parsing response: {e}");
                    process::exit(1);
                }
            }
        }
        Err(e) => {
            eprintln!("error: cannot reach server at {url}: {e}");
            process::exit(2);
        }
    }
}
