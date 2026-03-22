use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use stormflow_core::error::{Result, StormFlowError};
use stormflow_core::operator::OperatorId;

/// Status of a checkpoint in the Chandy-Lamport protocol.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CheckpointStatus {
    InProgress,
    Completed,
    Failed,
}

/// Metadata for a single checkpoint.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckpointMeta {
    pub checkpoint_id: u64,
    pub timestamp: i64,
    pub status: CheckpointStatus,
    pub operator_ids: Vec<OperatorId>,
    pub acknowledged: Vec<OperatorId>,
    pub wal_barrier_seq: Option<u64>,
}

/// Write checkpoint metadata to disk as JSON.
fn write_meta(base_dir: &Path, meta: &CheckpointMeta) -> Result<()> {
    let path = base_dir
        .join(format!("checkpoint-{}", meta.checkpoint_id))
        .join("meta.json");
    let json = serde_json::to_string_pretty(meta)
        .map_err(|e| StormFlowError::StateError(format!("json serialization failed: {}", e)))?;
    fs::write(&path, json).map_err(|e| StormFlowError::IoError(e.to_string()))?;
    Ok(())
}

/// Coordinates the Chandy-Lamport checkpoint protocol.
///
/// Storage layout:
/// ```text
/// {base_dir}/
///   checkpoint-{N}/
///     meta.json
///     op-{id}.snap
///     source-offsets.json
/// ```
pub struct CheckpointCoordinator {
    base_dir: PathBuf,
    max_retained: usize,
    active: Option<CheckpointMeta>,
}

impl CheckpointCoordinator {
    /// Create a new coordinator with the given base directory and max retained checkpoints.
    pub fn new(base_dir: impl AsRef<Path>, max_retained: usize) -> Self {
        CheckpointCoordinator {
            base_dir: base_dir.as_ref().to_path_buf(),
            max_retained,
            active: None,
        }
    }

    /// Directory path for a specific checkpoint.
    fn checkpoint_dir(&self, checkpoint_id: u64) -> PathBuf {
        self.base_dir.join(format!("checkpoint-{}", checkpoint_id))
    }

    /// Initiate a new checkpoint. Creates the directory and writes initial metadata.
    pub fn initiate(
        &mut self,
        checkpoint_id: u64,
        timestamp: i64,
        operator_ids: Vec<OperatorId>,
    ) -> Result<()> {
        if self.active.is_some() {
            return Err(StormFlowError::StateError(
                "checkpoint already in progress".into(),
            ));
        }

        let dir = self.checkpoint_dir(checkpoint_id);
        fs::create_dir_all(&dir).map_err(|e| StormFlowError::IoError(e.to_string()))?;

        let meta = CheckpointMeta {
            checkpoint_id,
            timestamp,
            status: CheckpointStatus::InProgress,
            operator_ids,
            acknowledged: Vec::new(),
            wal_barrier_seq: None,
        };

        write_meta(&self.base_dir, &meta)?;
        self.active = Some(meta);
        Ok(())
    }

    /// Acknowledge a checkpoint from an operator, storing its snapshot.
    pub fn acknowledge(
        &mut self,
        checkpoint_id: u64,
        operator_id: &OperatorId,
        snapshot: &[u8],
    ) -> Result<()> {
        // Validate using immutable borrow
        let meta = self.active.as_ref().ok_or_else(|| {
            StormFlowError::StateError("no active checkpoint".into())
        })?;

        if meta.checkpoint_id != checkpoint_id {
            return Err(StormFlowError::StateError(format!(
                "checkpoint id mismatch: expected {}, got {}",
                meta.checkpoint_id, checkpoint_id
            )));
        }

        if !meta.operator_ids.contains(operator_id) {
            return Err(StormFlowError::StateError(format!(
                "unknown operator: {}",
                operator_id
            )));
        }

        // Write operator snapshot
        let snap_path = self
            .checkpoint_dir(checkpoint_id)
            .join(format!("op-{}.snap", operator_id));
        fs::write(&snap_path, snapshot)
            .map_err(|e| StormFlowError::IoError(e.to_string()))?;

        // Update acknowledged list
        let meta = self.active.as_mut().unwrap();
        if !meta.acknowledged.contains(operator_id) {
            meta.acknowledged.push(operator_id.clone());
        }

        write_meta(&self.base_dir, meta)?;
        Ok(())
    }

    /// Check if all operators have acknowledged the checkpoint.
    pub fn is_complete(&self, checkpoint_id: u64) -> bool {
        match &self.active {
            Some(meta) if meta.checkpoint_id == checkpoint_id => {
                !meta.operator_ids.is_empty()
                    && meta
                        .operator_ids
                        .iter()
                        .all(|id| meta.acknowledged.contains(id))
            }
            _ => false,
        }
    }

    /// Mark the checkpoint as completed.
    pub fn complete(&mut self, checkpoint_id: u64) -> Result<()> {
        let meta = self.active.as_mut().ok_or_else(|| {
            StormFlowError::StateError("no active checkpoint".into())
        })?;

        if meta.checkpoint_id != checkpoint_id {
            return Err(StormFlowError::StateError(format!(
                "checkpoint id mismatch: expected {}, got {}",
                meta.checkpoint_id, checkpoint_id
            )));
        }

        meta.status = CheckpointStatus::Completed;
        write_meta(&self.base_dir, meta)?;
        self.active = None;
        Ok(())
    }

    /// Set the WAL barrier sequence number for the active checkpoint.
    pub fn set_wal_barrier_seq(&mut self, checkpoint_id: u64, seq: u64) -> Result<()> {
        let meta = self.active.as_mut().ok_or_else(|| {
            StormFlowError::StateError("no active checkpoint".into())
        })?;

        if meta.checkpoint_id != checkpoint_id {
            return Err(StormFlowError::StateError("checkpoint id mismatch".into()));
        }

        meta.wal_barrier_seq = Some(seq);
        write_meta(&self.base_dir, meta)?;
        Ok(())
    }

    /// Save source offsets for a checkpoint.
    pub fn save_source_offsets(
        &self,
        checkpoint_id: u64,
        offsets: &HashMap<String, u64>,
    ) -> Result<()> {
        let path = self
            .checkpoint_dir(checkpoint_id)
            .join("source-offsets.json");
        let json = serde_json::to_string_pretty(offsets)
            .map_err(|e| StormFlowError::StateError(format!("json serialization failed: {}", e)))?;
        fs::write(&path, json).map_err(|e| StormFlowError::IoError(e.to_string()))?;
        Ok(())
    }

    /// Load source offsets for a checkpoint.
    pub fn load_source_offsets(
        &self,
        checkpoint_id: u64,
    ) -> Result<HashMap<String, u64>> {
        let path = self
            .checkpoint_dir(checkpoint_id)
            .join("source-offsets.json");
        if !path.exists() {
            return Ok(HashMap::new());
        }
        let data = fs::read_to_string(&path)
            .map_err(|e| StormFlowError::IoError(e.to_string()))?;
        serde_json::from_str(&data)
            .map_err(|e| StormFlowError::StateError(format!("json deserialization failed: {}", e)))
    }

    /// Load metadata for a checkpoint from disk.
    pub fn load_meta(&self, checkpoint_id: u64) -> Result<CheckpointMeta> {
        let path = self.checkpoint_dir(checkpoint_id).join("meta.json");
        let data = fs::read_to_string(&path)
            .map_err(|e| StormFlowError::IoError(e.to_string()))?;
        serde_json::from_str(&data)
            .map_err(|e| StormFlowError::StateError(format!("json deserialization failed: {}", e)))
    }

    /// List all checkpoint IDs sorted in ascending order.
    pub fn list_checkpoints(&self) -> Result<Vec<u64>> {
        if !self.base_dir.exists() {
            return Ok(Vec::new());
        }

        let mut ids = Vec::new();
        let entries = fs::read_dir(&self.base_dir)
            .map_err(|e| StormFlowError::IoError(e.to_string()))?;

        for entry in entries {
            let entry = entry.map_err(|e| StormFlowError::IoError(e.to_string()))?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if let Some(id_str) = name.strip_prefix("checkpoint-") {
                if let Ok(id) = id_str.parse::<u64>() {
                    ids.push(id);
                }
            }
        }

        ids.sort();
        Ok(ids)
    }

    /// Remove old checkpoints beyond max_retained.
    /// Keeps only the N most recent completed checkpoints.
    pub fn cleanup_old_checkpoints(&self) -> Result<()> {
        let ids = self.list_checkpoints()?;

        let mut completed: Vec<u64> = Vec::new();
        for &id in &ids {
            if let Ok(meta) = self.load_meta(id) {
                if meta.status == CheckpointStatus::Completed {
                    completed.push(id);
                }
            }
        }

        if completed.len() <= self.max_retained {
            return Ok(());
        }

        let to_remove = completed.len() - self.max_retained;
        for &id in completed.iter().take(to_remove) {
            let dir = self.checkpoint_dir(id);
            fs::remove_dir_all(&dir)
                .map_err(|e| StormFlowError::IoError(e.to_string()))?;
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn test_initiate_creates_directory() {
        let dir = tempdir().unwrap();
        let mut coord = CheckpointCoordinator::new(dir.path(), 3);

        coord
            .initiate(1, 1000, vec!["op1".into(), "op2".into()])
            .unwrap();

        assert!(dir.path().join("checkpoint-1").exists());
    }

    #[test]
    fn test_initiate_writes_meta() {
        let dir = tempdir().unwrap();
        let mut coord = CheckpointCoordinator::new(dir.path(), 3);

        coord
            .initiate(1, 1000, vec!["op1".into(), "op2".into()])
            .unwrap();

        let meta = coord.load_meta(1).unwrap();
        assert_eq!(meta.checkpoint_id, 1);
        assert_eq!(meta.timestamp, 1000);
        assert_eq!(meta.status, CheckpointStatus::InProgress);
        assert_eq!(meta.operator_ids, vec!["op1", "op2"]);
        assert!(meta.acknowledged.is_empty());
    }

    #[test]
    fn test_acknowledge_writes_snapshot() {
        let dir = tempdir().unwrap();
        let mut coord = CheckpointCoordinator::new(dir.path(), 3);

        coord.initiate(1, 1000, vec!["op1".into()]).unwrap();
        coord.acknowledge(1, &"op1".into(), b"snap-data").unwrap();

        let snap_path = dir.path().join("checkpoint-1").join("op-op1.snap");
        assert_eq!(fs::read(&snap_path).unwrap(), b"snap-data");
    }

    #[test]
    fn test_acknowledge_updates_meta() {
        let dir = tempdir().unwrap();
        let mut coord = CheckpointCoordinator::new(dir.path(), 3);

        coord
            .initiate(1, 1000, vec!["op1".into(), "op2".into()])
            .unwrap();
        coord
            .acknowledge(1, &"op1".into(), b"snap1")
            .unwrap();

        let meta = coord.load_meta(1).unwrap();
        assert_eq!(meta.acknowledged, vec!["op1"]);
    }

    #[test]
    fn test_is_complete_false_when_partial() {
        let dir = tempdir().unwrap();
        let mut coord = CheckpointCoordinator::new(dir.path(), 3);

        coord
            .initiate(1, 1000, vec!["op1".into(), "op2".into()])
            .unwrap();
        coord.acknowledge(1, &"op1".into(), b"s1").unwrap();

        assert!(!coord.is_complete(1));
    }

    #[test]
    fn test_is_complete_true_when_all_acked() {
        let dir = tempdir().unwrap();
        let mut coord = CheckpointCoordinator::new(dir.path(), 3);

        coord
            .initiate(1, 1000, vec!["op1".into(), "op2".into()])
            .unwrap();
        coord.acknowledge(1, &"op1".into(), b"s1").unwrap();
        coord.acknowledge(1, &"op2".into(), b"s2").unwrap();

        assert!(coord.is_complete(1));
    }

    #[test]
    fn test_complete_updates_status() {
        let dir = tempdir().unwrap();
        let mut coord = CheckpointCoordinator::new(dir.path(), 3);

        coord.initiate(1, 1000, vec!["op1".into()]).unwrap();
        coord.acknowledge(1, &"op1".into(), b"snap").unwrap();
        coord.complete(1).unwrap();

        let meta = coord.load_meta(1).unwrap();
        assert_eq!(meta.status, CheckpointStatus::Completed);
    }

    #[test]
    fn test_save_and_load_source_offsets() {
        let dir = tempdir().unwrap();
        let mut coord = CheckpointCoordinator::new(dir.path(), 3);

        coord.initiate(1, 1000, vec!["op1".into()]).unwrap();

        let mut offsets = HashMap::new();
        offsets.insert("source-a".into(), 42u64);
        offsets.insert("source-b".into(), 99u64);
        coord.save_source_offsets(1, &offsets).unwrap();

        let loaded = coord.load_source_offsets(1).unwrap();
        assert_eq!(loaded["source-a"], 42);
        assert_eq!(loaded["source-b"], 99);
    }

    #[test]
    fn test_list_checkpoints() {
        let dir = tempdir().unwrap();
        let mut coord = CheckpointCoordinator::new(dir.path(), 10);

        coord.initiate(3, 3000, vec!["op1".into()]).unwrap();
        coord.acknowledge(3, &"op1".into(), b"s").unwrap();
        coord.complete(3).unwrap();

        coord.initiate(1, 1000, vec!["op1".into()]).unwrap();
        coord.acknowledge(1, &"op1".into(), b"s").unwrap();
        coord.complete(1).unwrap();

        coord.initiate(5, 5000, vec!["op1".into()]).unwrap();
        coord.acknowledge(5, &"op1".into(), b"s").unwrap();
        coord.complete(5).unwrap();

        let ids = coord.list_checkpoints().unwrap();
        assert_eq!(ids, vec![1, 3, 5]);
    }

    #[test]
    fn test_load_meta_roundtrip() {
        let dir = tempdir().unwrap();
        let mut coord = CheckpointCoordinator::new(dir.path(), 3);

        coord
            .initiate(42, 9999, vec!["a".into(), "b".into(), "c".into()])
            .unwrap();
        coord.set_wal_barrier_seq(42, 7).unwrap();

        let meta = coord.load_meta(42).unwrap();
        assert_eq!(meta.checkpoint_id, 42);
        assert_eq!(meta.timestamp, 9999);
        assert_eq!(meta.wal_barrier_seq, Some(7));
        assert_eq!(meta.operator_ids.len(), 3);
    }

    #[test]
    fn test_initiate_while_active_fails() {
        let dir = tempdir().unwrap();
        let mut coord = CheckpointCoordinator::new(dir.path(), 3);

        coord.initiate(1, 1000, vec!["op1".into()]).unwrap();
        let result = coord.initiate(2, 2000, vec!["op1".into()]);
        assert!(result.is_err());
    }

    #[test]
    fn test_acknowledge_wrong_checkpoint_fails() {
        let dir = tempdir().unwrap();
        let mut coord = CheckpointCoordinator::new(dir.path(), 3);

        coord.initiate(1, 1000, vec!["op1".into()]).unwrap();
        let result = coord.acknowledge(999, &"op1".into(), b"snap");
        assert!(result.is_err());
    }

    #[test]
    fn test_cleanup_removes_oldest() {
        let dir = tempdir().unwrap();
        let mut coord = CheckpointCoordinator::new(dir.path(), 2);

        for id in 1..=4 {
            coord
                .initiate(id, id as i64 * 1000, vec!["op1".into()])
                .unwrap();
            coord.acknowledge(id, &"op1".into(), b"s").unwrap();
            coord.complete(id).unwrap();
        }

        coord.cleanup_old_checkpoints().unwrap();

        let remaining = coord.list_checkpoints().unwrap();
        assert_eq!(remaining, vec![3, 4]);
    }

    #[test]
    fn test_cleanup_keeps_max_retained() {
        let dir = tempdir().unwrap();
        let mut coord = CheckpointCoordinator::new(dir.path(), 3);

        for id in 1..=3 {
            coord
                .initiate(id, id as i64 * 1000, vec!["op1".into()])
                .unwrap();
            coord.acknowledge(id, &"op1".into(), b"s").unwrap();
            coord.complete(id).unwrap();
        }

        coord.cleanup_old_checkpoints().unwrap();

        let remaining = coord.list_checkpoints().unwrap();
        assert_eq!(remaining, vec![1, 2, 3]);
    }

    #[test]
    fn test_cleanup_no_excess() {
        let dir = tempdir().unwrap();
        let mut coord = CheckpointCoordinator::new(dir.path(), 5);

        coord.initiate(1, 1000, vec!["op1".into()]).unwrap();
        coord.acknowledge(1, &"op1".into(), b"s").unwrap();
        coord.complete(1).unwrap();

        coord.cleanup_old_checkpoints().unwrap();

        let remaining = coord.list_checkpoints().unwrap();
        assert_eq!(remaining, vec![1]);
    }
}
