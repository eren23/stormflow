use std::process;

use crate::output::{format_status, print_table};

/// List all jobs on a remote StormFlow server.
pub async fn execute(server: &str) {
    let url = format!("{server}/api/v1/jobs");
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

                    let jobs = json["jobs"].as_array();
                    match jobs {
                        Some(arr) if arr.is_empty() => {
                            println!("No jobs found.");
                        }
                        Some(arr) => {
                            let headers = &["ID", "NAME", "STATUS", "ELAPSED"];
                            let rows: Vec<Vec<String>> = arr
                                .iter()
                                .map(|j| {
                                    vec![
                                        j["id"]
                                            .as_str()
                                            .unwrap_or("-")
                                            .to_string(),
                                        j["name"]
                                            .as_str()
                                            .unwrap_or("-")
                                            .to_string(),
                                        format_status(
                                            j["status"].as_str().unwrap_or("unknown"),
                                        ),
                                        format!(
                                            "{}ms",
                                            j["elapsed_ms"].as_u64().unwrap_or(0)
                                        ),
                                    ]
                                })
                                .collect();
                            print_table(headers, &rows);
                        }
                        None => {
                            eprintln!("unexpected response format");
                            process::exit(1);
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
