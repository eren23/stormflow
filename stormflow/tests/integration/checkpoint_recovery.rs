//! Integration tests for checkpoint creation, recovery, WAL replay,
//! and old checkpoint cleanup.

use std::collections::HashMap;
use std::fs;

use stormflow_state::{
    CheckpointCoordinator, CheckpointMeta, CheckpointStatus,
    RecoveryManager, WriteAheadLog,
};
use tempfile::tempdir;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Create a completed checkpoint with operator snapshots and optional source offsets.
fn create_completed_checkpoint(
    dir: &std::path::Path,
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

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[test]
fn test_checkpoint_creates_files_on_disk() {
    let dir = tempdir().unwrap();
    let mut coord = CheckpointCoordinator::new(dir.path(), 5);

    coord.initiate(1, 1000, vec!["filter".into(), "agg".into()]).unwrap();

    // Directory should exist
    assert!(dir.path().join("checkpoint-1").exists());

    // Meta file should exist
    let meta_path = dir.path().join("checkpoint-1").join("meta.json");
    assert!(meta_path.exists());

    // Acknowledge operators — snapshot files should be created
    coord.acknowledge(1, &"filter".into(), b"filter-state").unwrap();
    coord.acknowledge(1, &"agg".into(), b"agg-state").unwrap();

    assert!(dir.path().join("checkpoint-1").join("op-filter.snap").exists());
    assert!(dir.path().join("checkpoint-1").join("op-agg.snap").exists());

    // Complete
    coord.complete(1).unwrap();

    let meta = coord.load_meta(1).unwrap();
    assert_eq!(meta.status, CheckpointStatus::Completed);
    assert_eq!(meta.acknowledged.len(), 2);
}

#[test]
fn test_recovery_from_checkpoint() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("wal.log");

    // Create a WAL with some entries
    let mut wal = WriteAheadLog::new(&wal_path).unwrap();
    wal.append_set(b"key_before", b"val_before").unwrap(); // seq 0
    let barrier = wal.append_barrier().unwrap();            // seq 1
    wal.append_set(b"key_after_1", b"val_after_1").unwrap(); // seq 2
    wal.append_set(b"key_after_2", b"val_after_2").unwrap(); // seq 3
    wal.flush().unwrap();

    // Create completed checkpoint referencing the barrier
    let mut offsets = HashMap::new();
    offsets.insert("file_source".into(), 1024u64);

    create_completed_checkpoint(
        dir.path(),
        1,
        &[("op_filter", b"filter-snapshot"), ("op_agg", b"agg-snapshot")],
        Some(&offsets),
        Some(barrier),
    );

    // Recover
    let rm = RecoveryManager::new(dir.path());
    let result = rm.recover(&mut wal).unwrap().unwrap();

    assert_eq!(result.checkpoint_id, 1);
    assert_eq!(result.operator_snapshots.len(), 2);
    assert_eq!(result.operator_snapshots["op_filter"], b"filter-snapshot");
    assert_eq!(result.operator_snapshots["op_agg"], b"agg-snapshot");
    assert_eq!(result.source_offsets["file_source"], 1024);

    // WAL entries after barrier (seq 2 and 3)
    assert_eq!(result.wal_entries.len(), 2);
    assert_eq!(result.wal_entries[0].key, b"key_after_1");
    assert_eq!(result.wal_entries[1].key, b"key_after_2");
}

#[test]
fn test_windowed_state_checkpoint_with_multiple_operators() {
    let dir = tempdir().unwrap();

    // Simulate a windowed aggregation pipeline with 3 operators
    let operators = &[
        ("watermark_gen", b"wm_state:{ts:50000}" as &[u8]),
        ("window_agg", b"agg_state:{windows:[{id:t_0_60000,sum:1500}]}"),
        ("sink_writer", b"sink_state:{offset:2048}"),
    ];

    let mut offsets = HashMap::new();
    offsets.insert("kafka-topic-0".into(), 500u64);
    offsets.insert("kafka-topic-1".into(), 750u64);

    create_completed_checkpoint(dir.path(), 42, operators, Some(&offsets), Some(10));

    // Verify recovery finds it
    let rm = RecoveryManager::new(dir.path());
    let latest = rm.find_latest_checkpoint().unwrap();
    assert_eq!(latest, Some(42));

    let snaps = rm.restore_operators(42).unwrap();
    assert_eq!(snaps.len(), 3);
    assert!(snaps.contains_key("watermark_gen"));
    assert!(snaps.contains_key("window_agg"));
    assert!(snaps.contains_key("sink_writer"));

    let restored_offsets = rm.restore_source_offsets(42).unwrap();
    assert_eq!(restored_offsets["kafka-topic-0"], 500);
    assert_eq!(restored_offsets["kafka-topic-1"], 750);
}

#[test]
fn test_wal_replay_after_recovery() {
    let dir = tempdir().unwrap();
    let wal_path = dir.path().join("test.wal");

    // Write a sequence of WAL entries
    let mut wal = WriteAheadLog::new(&wal_path).unwrap();
    for i in 0..10 {
        wal.append_set(format!("key_{}", i).as_bytes(), format!("val_{}", i).as_bytes()).unwrap();
    }
    let barrier_seq = wal.append_barrier().unwrap(); // seq 10
    for i in 10..15 {
        wal.append_set(format!("key_{}", i).as_bytes(), format!("val_{}", i).as_bytes()).unwrap();
    }
    wal.flush().unwrap();

    // Replay from barrier+1 should give entries 11-14
    let entries = wal.replay_from(barrier_seq + 1).unwrap();
    assert_eq!(entries.len(), 5);
    assert_eq!(entries[0].seq_no, 11);
    assert_eq!(entries[4].seq_no, 15);

    // Verify WAL integrity
    assert!(wal.verify_integrity().unwrap());

    // Truncate entries before the barrier
    wal.truncate_before(barrier_seq).unwrap();
    let remaining = wal.replay_from(0).unwrap();
    // Should have barrier (seq 10) + 5 post-barrier entries = 6
    assert_eq!(remaining.len(), 6);
    assert_eq!(remaining[0].seq_no, barrier_seq);
}

#[test]
fn test_old_checkpoint_cleanup() {
    let dir = tempdir().unwrap();

    // Create 5 completed checkpoints
    for id in 1..=5 {
        create_completed_checkpoint(
            dir.path(),
            id,
            &[("op1", format!("snap_{}", id).as_bytes())],
            None,
            None,
        );
    }

    // Verify all 5 exist
    let coord = CheckpointCoordinator::new(dir.path(), 2);
    let ids = coord.list_checkpoints().unwrap();
    assert_eq!(ids.len(), 5);

    // Cleanup with max_retained=2
    coord.cleanup_old_checkpoints().unwrap();

    // Only 2 newest should remain
    let remaining = coord.list_checkpoints().unwrap();
    assert_eq!(remaining.len(), 2);
    assert_eq!(remaining, vec![4, 5]);

    // Removed checkpoints should not exist on disk
    assert!(!dir.path().join("checkpoint-1").exists());
    assert!(!dir.path().join("checkpoint-2").exists());
    assert!(!dir.path().join("checkpoint-3").exists());

    // Remaining checkpoints should still be loadable
    let meta4 = coord.load_meta(4).unwrap();
    assert_eq!(meta4.status, CheckpointStatus::Completed);
    let meta5 = coord.load_meta(5).unwrap();
    assert_eq!(meta5.status, CheckpointStatus::Completed);
}

#[test]
fn test_recovery_selects_latest_completed() {
    let dir = tempdir().unwrap();

    // Create checkpoints 1, 3, 5 (completed)
    create_completed_checkpoint(dir.path(), 1, &[("op", b"s1")], None, None);
    create_completed_checkpoint(dir.path(), 3, &[("op", b"s3")], None, None);
    create_completed_checkpoint(dir.path(), 5, &[("op", b"s5")], None, None);

    // Create an in-progress checkpoint 10
    let ckpt_dir = dir.path().join("checkpoint-10");
    fs::create_dir_all(&ckpt_dir).unwrap();
    let meta = CheckpointMeta {
        checkpoint_id: 10,
        timestamp: 10_000,
        status: CheckpointStatus::InProgress,
        operator_ids: vec!["op".into()],
        acknowledged: vec![],
        wal_barrier_seq: None,
    };
    fs::write(
        ckpt_dir.join("meta.json"),
        serde_json::to_string_pretty(&meta).unwrap(),
    ).unwrap();

    // Recovery should find checkpoint 5 (highest completed), not 10
    let rm = RecoveryManager::new(dir.path());
    assert_eq!(rm.find_latest_checkpoint().unwrap(), Some(5));
}
