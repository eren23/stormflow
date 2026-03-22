use std::path::PathBuf;
use std::process;

/// Submit a query file to a remote StormFlow server.
pub async fn execute(query_file: PathBuf, server: &str) {
    let sql = match std::fs::read_to_string(&query_file) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("error: cannot read '{}': {}", query_file.display(), e);
            process::exit(2);
        }
    };

    let name = query_file
        .file_stem()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| "unnamed".into());

    let url = format!("{server}/api/v1/submit");
    let client = reqwest::Client::new();

    let body = serde_json::json!({
        "name": name,
        "query": sql,
    });

    match client.post(&url).json(&body).send().await {
        Ok(resp) => {
            let status = resp.status();
            match resp.text().await {
                Ok(text) => {
                    if status.is_success() || status.as_u16() == 202 {
                        if let Ok(json) = serde_json::from_str::<serde_json::Value>(&text) {
                            println!(
                                "Job submitted: id={}",
                                json["job_id"].as_str().unwrap_or("unknown")
                            );
                        } else {
                            println!("{text}");
                        }
                    } else {
                        eprintln!("server error ({}): {}", status, text);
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
