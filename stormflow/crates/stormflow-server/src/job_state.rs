use std::time::Instant;

use serde::{Deserialize, Serialize};

/// Status of a managed job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    Pending,
    Running,
    Completed,
    Failed,
    Cancelled,
}

/// Description of the execution DAG for API responses.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DagDescription {
    pub nodes: Vec<NodeDescription>,
    pub edges: Vec<EdgeDescription>,
}

/// A single node in the DAG description.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeDescription {
    pub id: usize,
    pub name: String,
    pub kind: String,
}

/// A single edge in the DAG description.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EdgeDescription {
    pub from: usize,
    pub to: usize,
}

/// Runtime metrics for a job.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobMetrics {
    pub events_processed: u64,
    pub nodes_executed: usize,
    pub checkpoints_completed: u64,
    pub elapsed_ms: u64,
}

impl JobMetrics {
    pub fn new() -> Self {
        Self {
            events_processed: 0,
            nodes_executed: 0,
            checkpoints_completed: 0,
            elapsed_ms: 0,
        }
    }
}

impl Default for JobMetrics {
    fn default() -> Self {
        Self::new()
    }
}

/// Internal state of a managed job, tracked by the JobManager.
pub struct ManagedJob {
    pub id: String,
    pub name: String,
    pub query: String,
    pub status: JobStatus,
    pub dag_description: Option<DagDescription>,
    pub metrics: JobMetrics,
    pub created_at: Instant,
    pub started_at: Option<Instant>,
    pub finished_at: Option<Instant>,
    pub error_message: Option<String>,
    pub cancel_token: tokio_util::sync::CancellationToken,
}

impl ManagedJob {
    pub fn new(id: String, name: String, query: String) -> Self {
        Self {
            id,
            name,
            query,
            status: JobStatus::Pending,
            dag_description: None,
            metrics: JobMetrics::new(),
            created_at: Instant::now(),
            started_at: None,
            finished_at: None,
            error_message: None,
            cancel_token: tokio_util::sync::CancellationToken::new(),
        }
    }

    pub fn elapsed_ms(&self) -> u64 {
        let end = self.finished_at.unwrap_or_else(Instant::now);
        let start = self.started_at.unwrap_or(self.created_at);
        end.duration_since(start).as_millis() as u64
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_job_status_serialization() {
        assert_eq!(
            serde_json::to_string(&JobStatus::Pending).unwrap(),
            "\"pending\""
        );
        assert_eq!(
            serde_json::to_string(&JobStatus::Running).unwrap(),
            "\"running\""
        );
        assert_eq!(
            serde_json::to_string(&JobStatus::Completed).unwrap(),
            "\"completed\""
        );
        assert_eq!(
            serde_json::to_string(&JobStatus::Failed).unwrap(),
            "\"failed\""
        );
        assert_eq!(
            serde_json::to_string(&JobStatus::Cancelled).unwrap(),
            "\"cancelled\""
        );
    }

    #[test]
    fn test_job_status_deserialization() {
        let status: JobStatus = serde_json::from_str("\"running\"").unwrap();
        assert_eq!(status, JobStatus::Running);
    }

    #[test]
    fn test_job_metrics_default() {
        let m = JobMetrics::new();
        assert_eq!(m.events_processed, 0);
        assert_eq!(m.nodes_executed, 0);
        assert_eq!(m.checkpoints_completed, 0);
        assert_eq!(m.elapsed_ms, 0);
    }

    #[test]
    fn test_managed_job_new() {
        let job = ManagedJob::new(
            "j-1".into(),
            "test-job".into(),
            "SELECT * FROM events".into(),
        );
        assert_eq!(job.id, "j-1");
        assert_eq!(job.name, "test-job");
        assert_eq!(job.status, JobStatus::Pending);
        assert!(job.started_at.is_none());
        assert!(job.finished_at.is_none());
        assert!(job.error_message.is_none());
    }

    #[test]
    fn test_managed_job_elapsed() {
        let job = ManagedJob::new("j-2".into(), "job".into(), "query".into());
        // elapsed should be very small since created just now
        assert!(job.elapsed_ms() < 100);
    }

    #[test]
    fn test_dag_description_serialization() {
        let dag = DagDescription {
            nodes: vec![
                NodeDescription {
                    id: 0,
                    name: "source_input".into(),
                    kind: "source".into(),
                },
                NodeDescription {
                    id: 1,
                    name: "filter_1".into(),
                    kind: "operator".into(),
                },
            ],
            edges: vec![EdgeDescription { from: 0, to: 1 }],
        };
        let json = serde_json::to_string(&dag).unwrap();
        assert!(json.contains("source_input"));
        assert!(json.contains("filter_1"));

        let roundtrip: DagDescription = serde_json::from_str(&json).unwrap();
        assert_eq!(roundtrip.nodes.len(), 2);
        assert_eq!(roundtrip.edges.len(), 1);
    }

    #[test]
    fn test_node_description_kinds() {
        for kind in &["source", "operator", "sink"] {
            let node = NodeDescription {
                id: 0,
                name: "test".into(),
                kind: kind.to_string(),
            };
            let json = serde_json::to_string(&node).unwrap();
            assert!(json.contains(kind));
        }
    }
}
