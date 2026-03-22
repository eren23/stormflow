use std::process;

/// Trigger a checkpoint for a running job on a remote StormFlow server.
pub async fn execute(job_id: &str, server: &str) {
    let url = format!("{server}/api/v1/jobs/{job_id}/checkpoint");
    let client = reqwest::Client::new();

    match client.post(&url).send().await {
        Ok(resp) => {
            let status = resp.status();
            match resp.text().await {
                Ok(text) => {
                    if status.is_success() {
                        println!("Checkpoint triggered for job {job_id}");
                    } else {
                        eprintln!("error ({}): {}", status, text);
                        process::exit(1);
                    }
                }
                Err(e) => {
                    eprintln!("error reading response: {e}");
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
