use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

use stormflow_core::error::{Result, StormFlowError};
use stormflow_core::operator::OperatorId;

use crate::checkpoint::{CheckpointMeta, CheckpointStatus};
use crate::wal::{WalEntry, WriteAheadLog};

/// Result of a recovery operation.
#[derive(Debug)]
pub struct RecoveryResult {
    pub checkpoint_id: u64,
    pub operator_snapshots: HashMap<OperatorId, Vec<u8>>,
    pub source_offsets: HashMap<String, u64>,
    pub wal_entries: Vec<WalEntry>,
}

/// Manages recovery from checkpoints and WAL replay.
pub struct RecoveryManager {
    checkpoint_dir: PathBuf,
}

impl RecoveryManager {
    /// Create a new recovery manager with the given checkpoint directory.
    pub fn new(checkpoint_dir: impl AsRef<Path>) -> Self {
        RecoveryManager {
            checkpoint_dir: checkpoint_dir.as_ref().to_path_buf(),
        }
    }

    /// Find the latest completed checkpoint by scanning the checkpoint directory.
    ///
    /// Returns `None` if no completed checkpoint exists or the directory does not exist.
    pub fn find_latest_checkpoint(&self) -> Result<Option<u64>> {
        if !self.checkpoint_dir.exists() {
            return Ok(None);
        }

        let entries = fs::read_dir(&self.checkpoint_dir)
            .map_err(|e| StormFlowError::IoError(e.to_string()))?;

        let mut latest: Option<u64> = None;

        for entry in entries {
            let entry = entry.map_err(|e| StormFlowError::IoError(e.to_string()))?;
            let name = entry.file_name();
            let name = name.to_string_lossy();

            if let Some(id_str) = name.strip_prefix("checkpoint-") {
                if let Ok(id) = id_str.parse::<u64>() {
                    let meta_path = self
                        .checkpoint_dir
                        .join(format!("checkpoint-{}", id))
                        .join("meta.json");

                    if let Ok(data) = fs::read_to_string(&meta_path) {
                        if let Ok(meta) = serde_json::from_str::<CheckpointMeta>(&data) {
                            if meta.status == CheckpointStatus::Completed {
                                latest = Some(latest.map_or(id, |l: u64| l.max(id)));
                            }
                        }
                    }
                }
            }
        }

        Ok(latest)
    }

    /// Restore operator snapshots from a checkpoint.
    ///
    /// Reads all `op-{id}.snap` files from the checkpoint directory and returns
    /// a map from operator ID to snapshot data.
    pub fn restore_operators(
        &self,
        checkpoint_id: u64,
    ) -> Result<HashMap<OperatorId, Vec<u8>>> {
        let dir = self
            .checkpoint_dir
            .join(format!("checkpoint-{}", checkpoint_id));

        if !dir.exists() {
            return Err(StormFlowError::StateError(format!(
                "checkpoint directory not found: checkpoint-{}",
                checkpoint_id
            )));
        }

        let mut snapshots = HashMap::new();
        let entries = fs::read_dir(&dir)
            .map_err(|e| StormFlowError::IoError(e.to_string()))?;

        for entry in entries {
            let entry = entry.map_err(|e| StormFlowError::IoError(e.to_string()))?;
            let name = entry.file_name();
            let name_str = name.to_string_lossy();

            if let Some(id_part) = name_str.strip_prefix("op-") {
                if let Some(operator_id) = id_part.strip_suffix(".snap") {
                    let data = fs::read(entry.path())
                        .map_err(|e| StormFlowError::IoError(e.to_string()))?;
                    snapshots.insert(operator_id.to_string(), data);
                }
            }
        }

        Ok(snapshots)
    }

    /// Restore source offsets from a checkpoint.
    ///
    /// Returns an empty map if the `source-offsets.json` file does not exist.
    pub fn restore_source_offsets(
        &self,
        checkpoint_id: u64,
    ) -> Result<HashMap<String, u64>> {
        let path = self
            .checkpoint_dir
            .join(format!("checkpoint-{}", checkpoint_id))
            .join("source-offsets.json");

        if !path.exists() {
            return Ok(HashMap::new());
        }

        let data = fs::read_to_string(&path)
            .map_err(|e| StormFlowError::IoError(e.to_string()))?;
        serde_json::from_str(&data)
            .map_err(|e| StormFlowError::StateError(format!("json deserialization failed: {}", e)))
    }

    /// Full recovery: find the latest completed checkpoint, restore operator
    /// snapshots and source offsets, and replay WAL entries from after the
    /// checkpoint barrier.
    ///
    /// Returns `None` if no completed checkpoint exists.
    pub fn recover(
        &self,
        wal: &mut WriteAheadLog,
    ) -> Result<Option<RecoveryResult>> {
        let checkpoint_id = match self.find_latest_checkpoint()? {
            Some(id) => id,
            None => return Ok(None),
        };

        let operator_snapshots = self.restore_operators(checkpoint_id)?;
        let source_offsets = self.restore_source_offsets(checkpoint_id)?;

        // Load meta to get WAL barrier sequence
        let meta_path = self
            .checkpoint_dir
            .join(format!("checkpoint-{}", checkpoint_id))
            .join("meta.json");
        let meta_data = fs::read_to_string(&meta_path)
            .map_err(|e| StormFlowError::IoError(e.to_string()))?;
        let meta: CheckpointMeta = serde_json::from_str(&meta_data)
            .map_err(|e| StormFlowError::StateError(format!("json deserialization failed: {}", e)))?;

        // Replay WAL entries after the barrier
        let wal_entries = match meta.wal_barrier_seq {
            Some(seq) => wal.replay_from(seq + 1)?,
            None => Vec::new(),
        };

        Ok(Some(RecoveryResult {
            checkpoint_id,
            operator_snapshots,
            source_offsets,
            wal_entries,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::checkpoint::{CheckpointCoordinator, CheckpointStatus};
    use tempfile::tempdir;

    /// Helper: create a completed checkpoint with operator snapshots and source offsets.
    fn create_checkpoint(
        dir: &Path,
        id: u64,
        operators: &[(&str, &[u8])],
        offsets: Option<&HashMap<String, u64>>,
        wal_seq: Option<u64>,
    ) {
        let mut coord = CheckpointCoordinator::new(dir, 10);
        let op_ids: Vec<String> = operators.iter().map(|(name, _)| name.to_string()).collect();

        coord.initiate(id, id as i64 * 1000, op_ids).unwrap();

        if let Some(seq) = wal_seq {
            coord.set_wal_barrier_seq(id, seq).unwrap();
        }

        for (name, snap) in operators {
            coord.acknowledge(id, &name.to_string(), snap).unwrap();
        }

        if let Some(off) = offsets {
            coord.save_source_offsets(id, off).unwrap();
        }

        coord.complete(id).unwrap();
    }

    #[test]
    fn test_find_latest_checkpoint_nonexistent_dir() {
        let rm = RecoveryManager::new("/tmp/nonexistent_checkpoint_dir_12345");
        assert_eq!(rm.find_latest_checkpoint().unwrap(), None);
    }

    #[test]
    fn test_find_latest_checkpoint_empty_dir() {
        let dir = tempdir().unwrap();
        let rm = RecoveryManager::new(dir.path());
        assert_eq!(rm.find_latest_checkpoint().unwrap(), None);
    }

    #[test]
    fn test_find_latest_checkpoint_finds_highest() {
        let dir = tempdir().unwrap();

        create_checkpoint(dir.path(), 1, &[("op1", b"s1")], None, None);
        create_checkpoint(dir.path(), 5, &[("op1", b"s5")], None, None);
        create_checkpoint(dir.path(), 3, &[("op1", b"s3")], None, None);

        let rm = RecoveryManager::new(dir.path());
        assert_eq!(rm.find_latest_checkpoint().unwrap(), Some(5));
    }

    #[test]
    fn test_find_latest_skips_incomplete() {
        let dir = tempdir().unwrap();

        // Create a completed checkpoint
        create_checkpoint(dir.path(), 1, &[("op1", b"s1")], None, None);

        // Create an in-progress checkpoint manually
        let ckpt_dir = dir.path().join("checkpoint-10");
        fs::create_dir_all(&ckpt_dir).unwrap();
        let meta = CheckpointMeta {
            checkpoint_id: 10,
            timestamp: 10000,
            status: CheckpointStatus::InProgress,
            operator_ids: vec!["op1".into()],
            acknowledged: vec![],
            wal_barrier_seq: None,
        };
        let json = serde_json::to_string_pretty(&meta).unwrap();
        fs::write(ckpt_dir.join("meta.json"), json).unwrap();

        let rm = RecoveryManager::new(dir.path());
        // Should find checkpoint 1, not the incomplete checkpoint 10
        assert_eq!(rm.find_latest_checkpoint().unwrap(), Some(1));
    }

    #[test]
    fn test_restore_operators_reads_snaps() {
        let dir = tempdir().unwrap();

        create_checkpoint(
            dir.path(),
            1,
            &[("op_a", b"snap-a"), ("op_b", b"snap-b")],
            None,
            None,
        );

        let rm = RecoveryManager::new(dir.path());
        let snaps = rm.restore_operators(1).unwrap();

        assert_eq!(snaps.len(), 2);
        assert_eq!(snaps["op_a"], b"snap-a");
        assert_eq!(snaps["op_b"], b"snap-b");
    }

    #[test]
    fn test_restore_source_offsets() {
        let dir = tempdir().unwrap();

        let mut offsets = HashMap::new();
        offsets.insert("kafka-topic-0".into(), 42u64);
        offsets.insert("kafka-topic-1".into(), 100u64);

        create_checkpoint(dir.path(), 1, &[("op1", b"s")], Some(&offsets), None);

        let rm = RecoveryManager::new(dir.path());
        let loaded = rm.restore_source_offsets(1).unwrap();
        assert_eq!(loaded["kafka-topic-0"], 42);
        assert_eq!(loaded["kafka-topic-1"], 100);
    }

    #[test]
    fn test_restore_source_offsets_missing_file() {
        let dir = tempdir().unwrap();

        create_checkpoint(dir.path(), 1, &[("op1", b"s")], None, None);

        let rm = RecoveryManager::new(dir.path());
        let loaded = rm.restore_source_offsets(1).unwrap();
        assert!(loaded.is_empty());
    }

    #[test]
    fn test_recover_full() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("wal.log");

        // Create WAL with some entries
        let mut wal = WriteAheadLog::new(&wal_path).unwrap();
        wal.append_set(b"k1", b"v1").unwrap(); // seq 0
        wal.append_set(b"k2", b"v2").unwrap(); // seq 1
        let barrier_seq = wal.append_barrier().unwrap(); // seq 2
        wal.append_set(b"k3", b"v3").unwrap(); // seq 3 (after barrier)
        wal.append_set(b"k4", b"v4").unwrap(); // seq 4 (after barrier)
        wal.flush().unwrap();

        assert_eq!(barrier_seq, 2);

        // Create a completed checkpoint referencing the barrier
        let mut offsets = HashMap::new();
        offsets.insert("src-0".into(), 50u64);

        create_checkpoint(
            dir.path(),
            1,
            &[("op1", b"state-data")],
            Some(&offsets),
            Some(barrier_seq),
        );

        // Recover
        let rm = RecoveryManager::new(dir.path());
        let result = rm.recover(&mut wal).unwrap().unwrap();

        assert_eq!(result.checkpoint_id, 1);
        assert_eq!(result.operator_snapshots["op1"], b"state-data");
        assert_eq!(result.source_offsets["src-0"], 50);

        // WAL entries after barrier (seq 3 and 4)
        assert_eq!(result.wal_entries.len(), 2);
        assert_eq!(result.wal_entries[0].seq_no, 3);
        assert_eq!(result.wal_entries[0].key, b"k3");
        assert_eq!(result.wal_entries[1].seq_no, 4);
        assert_eq!(result.wal_entries[1].key, b"k4");
    }

    #[test]
    fn test_recover_no_checkpoint() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("wal.log");

        let mut wal = WriteAheadLog::new(&wal_path).unwrap();
        wal.append_set(b"k1", b"v1").unwrap();
        wal.flush().unwrap();

        let rm = RecoveryManager::new(dir.path());
        let result = rm.recover(&mut wal).unwrap();
        assert!(result.is_none());
    }

    #[test]
    fn test_recover_no_wal_seq() {
        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("wal.log");

        let mut wal = WriteAheadLog::new(&wal_path).unwrap();
        wal.append_set(b"k1", b"v1").unwrap();
        wal.flush().unwrap();

        // Checkpoint without wal_barrier_seq
        create_checkpoint(dir.path(), 1, &[("op1", b"snap")], None, None);

        let rm = RecoveryManager::new(dir.path());
        let result = rm.recover(&mut wal).unwrap().unwrap();

        assert_eq!(result.checkpoint_id, 1);
        // No WAL entries since no barrier seq recorded
        assert!(result.wal_entries.is_empty());
    }
}
