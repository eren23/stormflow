use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use tokio::sync::RwLock;

use stormflow_core::error::{Result, StormFlowError};
use stormflow_engine::dag::ExecutionDag;
use stormflow_engine::executor::DagExecutor;

use crate::job_state::{
    DagDescription, EdgeDescription, JobMetrics, JobStatus, ManagedJob, NodeDescription,
};

/// Manages the lifecycle of submitted jobs.
pub struct JobManager {
    jobs: Arc<RwLock<HashMap<String, Arc<RwLock<ManagedJob>>>>>,
}

impl JobManager {
    pub fn new() -> Self {
        Self {
            jobs: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Submit a new job. Creates the job in Pending state, then spawns background
    /// execution. Returns the job ID.
    pub async fn submit(
        &self,
        name: String,
        query: String,
        dag: ExecutionDag,
    ) -> Result<String> {
        let id = uuid::Uuid::new_v4().to_string();
        let dag_desc = describe_dag(&dag);

        let mut job = ManagedJob::new(id.clone(), name, query);
        job.dag_description = Some(dag_desc);
        job.metrics.nodes_executed = dag.node_count();

        let job = Arc::new(RwLock::new(job));
        self.jobs.write().await.insert(id.clone(), job.clone());

        // Spawn background execution
        tokio::spawn(run_job(job, dag));

        Ok(id)
    }

    /// List all jobs with summary information.
    pub async fn list_jobs(&self) -> Vec<JobSummary> {
        let jobs = self.jobs.read().await;
        let mut summaries = Vec::with_capacity(jobs.len());
        for job_lock in jobs.values() {
            let job = job_lock.read().await;
            summaries.push(JobSummary {
                id: job.id.clone(),
                name: job.name.clone(),
                status: job.status,
                elapsed_ms: job.elapsed_ms(),
            });
        }
        summaries
    }

    /// Get detailed information about a specific job.
    pub async fn get_job(&self, id: &str) -> Option<JobDetail> {
        let jobs = self.jobs.read().await;
        let job_lock = jobs.get(id)?;
        let job = job_lock.read().await;
        Some(JobDetail {
            id: job.id.clone(),
            name: job.name.clone(),
            query: job.query.clone(),
            status: job.status,
            dag: job.dag_description.clone(),
            metrics: JobMetrics {
                elapsed_ms: job.elapsed_ms(),
                ..job.metrics.clone()
            },
            error_message: job.error_message.clone(),
        })
    }

    /// Trigger a checkpoint for a running job.
    pub async fn checkpoint_job(&self, id: &str) -> Result<()> {
        let jobs = self.jobs.read().await;
        let job_lock = jobs.get(id).ok_or_else(|| {
            StormFlowError::InternalError(format!("Job '{}' not found", id))
        })?;
        let mut job = job_lock.write().await;
        if job.status != JobStatus::Running {
            return Err(StormFlowError::InternalError(format!(
                "Job '{}' is not running (status: {:?})",
                id, job.status
            )));
        }
        job.metrics.checkpoints_completed += 1;
        Ok(())
    }

    /// Cancel a running job gracefully.
    pub async fn cancel_job(&self, id: &str) -> Result<()> {
        let jobs = self.jobs.read().await;
        let job_lock = jobs.get(id).ok_or_else(|| {
            StormFlowError::InternalError(format!("Job '{}' not found", id))
        })?;
        let mut job = job_lock.write().await;
        match job.status {
            JobStatus::Pending | JobStatus::Running => {
                job.cancel_token.cancel();
                job.status = JobStatus::Cancelled;
                job.finished_at = Some(Instant::now());
                Ok(())
            }
            _ => Err(StormFlowError::InternalError(format!(
                "Job '{}' cannot be cancelled (status: {:?})",
                id, job.status
            ))),
        }
    }
}

impl Default for JobManager {
    fn default() -> Self {
        Self::new()
    }
}

/// Summary info returned in job list.
#[derive(Debug, Clone, serde::Serialize)]
pub struct JobSummary {
    pub id: String,
    pub name: String,
    pub status: JobStatus,
    pub elapsed_ms: u64,
}

/// Detailed info for a single job.
#[derive(Debug, Clone, serde::Serialize)]
pub struct JobDetail {
    pub id: String,
    pub name: String,
    pub query: String,
    pub status: JobStatus,
    pub dag: Option<DagDescription>,
    pub metrics: JobMetrics,
    pub error_message: Option<String>,
}

/// Build a DAG description from an ExecutionDag (before nodes are consumed).
fn describe_dag(dag: &ExecutionDag) -> DagDescription {
    let nodes = dag
        .nodes
        .iter()
        .map(|n| {
            let kind = match &n.kind {
                stormflow_engine::dag::NodeKind::Source(_) => "source",
                stormflow_engine::dag::NodeKind::Operator(_) => "operator",
                stormflow_engine::dag::NodeKind::Sink(_) => "sink",
            };
            NodeDescription {
                id: n.id,
                name: n.name.clone(),
                kind: kind.to_string(),
            }
        })
        .collect();

    let edges = dag
        .edges
        .iter()
        .map(|e| EdgeDescription {
            from: e.from,
            to: e.to,
        })
        .collect();

    DagDescription { nodes, edges }
}

/// Execute the DAG in the background, updating job state.
async fn run_job(job: Arc<RwLock<ManagedJob>>, dag: ExecutionDag) {
    // Mark as running
    {
        let mut j = job.write().await;
        j.status = JobStatus::Running;
        j.started_at = Some(Instant::now());
    }

    let cancel_token = job.read().await.cancel_token.clone();

    let executor = DagExecutor::new();
    let result: Result<stormflow_engine::executor::ExecutionResult> = tokio::select! {
        r = executor.run(dag) => r,
        _ = cancel_token.cancelled() => {
            return; // Job was cancelled, state already set by cancel_job
        }
    };

    let mut j = job.write().await;
    match result {
        Ok(exec_result) => {
            j.status = JobStatus::Completed;
            j.metrics.events_processed = exec_result.events_processed;
            j.metrics.nodes_executed = exec_result.nodes_executed;
        }
        Err(e) => {
            j.status = JobStatus::Failed;
            j.error_message = Some(e.to_string());
        }
    }
    j.finished_at = Some(Instant::now());
}

#[cfg(test)]
mod tests {
    use super::*;
    use stormflow_core::event::{Row, StreamEvent};
    use stormflow_core::source::Source;
    use stormflow_core::types::Value;

    struct VecSource {
        events: Vec<StreamEvent>,
        pos: usize,
    }
    impl VecSource {
        fn new(events: Vec<StreamEvent>) -> Self {
            Self { events, pos: 0 }
        }
    }
    impl Source for VecSource {
        fn open(&mut self) -> Result<()> {
            Ok(())
        }
        fn next(&mut self) -> Result<Option<StreamEvent>> {
            if self.pos < self.events.len() {
                let e = self.events[self.pos].clone();
                self.pos += 1;
                Ok(Some(e))
            } else {
                Ok(None)
            }
        }
        fn close(&mut self) -> Result<()> {
            Ok(())
        }
    }

    struct CollectorSink {
        collected: Arc<std::sync::Mutex<Vec<StreamEvent>>>,
    }
    impl CollectorSink {
        fn new(collected: Arc<std::sync::Mutex<Vec<StreamEvent>>>) -> Self {
            Self { collected }
        }
    }
    impl stormflow_core::sink::Sink for CollectorSink {
        fn open(&mut self) -> Result<()> {
            Ok(())
        }
        fn write(&mut self, event: StreamEvent) -> Result<()> {
            self.collected.lock().unwrap().push(event);
            Ok(())
        }
        fn close(&mut self) -> Result<()> {
            Ok(())
        }
    }

    fn make_test_dag(events: Vec<StreamEvent>) -> (ExecutionDag, Arc<std::sync::Mutex<Vec<StreamEvent>>>) {
        let collected = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut dag = ExecutionDag::new();
        let src = dag.add_source("src", Box::new(VecSource::new(events)));
        let sink = dag.add_sink("sink", Box::new(CollectorSink::new(collected.clone())));
        dag.add_edge(src, sink);
        (dag, collected)
    }

    fn data_event(val: i32, ts: i64) -> StreamEvent {
        StreamEvent::data(Row::new(vec![Value::Int(val)]), ts)
    }

    #[tokio::test]
    async fn test_submit_and_complete() {
        let mgr = JobManager::new();
        let (dag, collected) = make_test_dag(vec![data_event(1, 100), data_event(2, 200)]);

        let id = mgr.submit("test".into(), "SELECT *".into(), dag).await.unwrap();
        assert!(!id.is_empty());

        // Wait for completion
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        let detail = mgr.get_job(&id).await.unwrap();
        assert_eq!(detail.status, JobStatus::Completed);
        assert_eq!(collected.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn test_list_jobs() {
        let mgr = JobManager::new();
        let (dag1, _) = make_test_dag(vec![]);
        let (dag2, _) = make_test_dag(vec![]);

        mgr.submit("job1".into(), "q1".into(), dag1).await.unwrap();
        mgr.submit("job2".into(), "q2".into(), dag2).await.unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        let jobs = mgr.list_jobs().await;
        assert_eq!(jobs.len(), 2);
    }

    #[tokio::test]
    async fn test_get_nonexistent_job() {
        let mgr = JobManager::new();
        assert!(mgr.get_job("nonexistent").await.is_none());
    }

    #[tokio::test]
    async fn test_cancel_job() {
        // Use a source that blocks to ensure the job stays running
        struct BlockingSource;
        impl Source for BlockingSource {
            fn open(&mut self) -> Result<()> {
                Ok(())
            }
            fn next(&mut self) -> Result<Option<StreamEvent>> {
                std::thread::sleep(std::time::Duration::from_secs(60));
                Ok(None)
            }
            fn close(&mut self) -> Result<()> {
                Ok(())
            }
        }

        struct NullSink;
        impl stormflow_core::sink::Sink for NullSink {
            fn open(&mut self) -> Result<()> { Ok(()) }
            fn write(&mut self, _: StreamEvent) -> Result<()> { Ok(()) }
            fn close(&mut self) -> Result<()> { Ok(()) }
        }

        let mut dag = ExecutionDag::new();
        let src = dag.add_source("src", Box::new(BlockingSource));
        let sink = dag.add_sink("sink", Box::new(NullSink));
        dag.add_edge(src, sink);

        let mgr = JobManager::new();
        let id = mgr.submit("blocking".into(), "q".into(), dag).await.unwrap();

        // Give it time to start
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let result = mgr.cancel_job(&id).await;
        assert!(result.is_ok());

        let detail = mgr.get_job(&id).await.unwrap();
        assert_eq!(detail.status, JobStatus::Cancelled);
    }

    #[tokio::test]
    async fn test_cancel_nonexistent_job() {
        let mgr = JobManager::new();
        assert!(mgr.cancel_job("nope").await.is_err());
    }

    #[tokio::test]
    async fn test_job_has_dag_description() {
        let mgr = JobManager::new();
        let (dag, _) = make_test_dag(vec![data_event(1, 100)]);
        let id = mgr.submit("test".into(), "q".into(), dag).await.unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        let detail = mgr.get_job(&id).await.unwrap();
        let dag_desc = detail.dag.unwrap();
        assert_eq!(dag_desc.nodes.len(), 2); // source + sink
        assert_eq!(dag_desc.edges.len(), 1);
    }

    #[tokio::test]
    async fn test_job_metrics_after_completion() {
        let mgr = JobManager::new();
        let events = vec![data_event(1, 100), data_event(2, 200), data_event(3, 300)];
        let (dag, _) = make_test_dag(events);
        let id = mgr.submit("test".into(), "q".into(), dag).await.unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(200)).await;

        let detail = mgr.get_job(&id).await.unwrap();
        assert_eq!(detail.status, JobStatus::Completed);
        assert!(detail.metrics.events_processed > 0);
    }
}
