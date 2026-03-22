use std::collections::{BTreeMap, HashMap};

use stormflow_core::error::{Result, StormFlowError};
use stormflow_core::state::StateBackend;

use crate::snapshot::{deserialize_state, serialize_state};
use crate::wal::WriteAheadLog;

const DEFAULT_STORE: &str = "default";

/// In-memory state backend with optional WAL integration.
///
/// Stores are organized as named `BTreeMap`s keyed by `String`.
/// The [`StateBackend`] trait implementation operates on a `"default"` store.
pub struct InMemoryStateBackend {
    stores: HashMap<String, BTreeMap<Vec<u8>, Vec<u8>>>,
    wal: Option<WriteAheadLog>,
    snapshots: HashMap<u64, Vec<u8>>,
}

impl Default for InMemoryStateBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl InMemoryStateBackend {
    /// Create a new backend with no WAL.
    pub fn new() -> Self {
        InMemoryStateBackend {
            stores: HashMap::new(),
            wal: None,
            snapshots: HashMap::new(),
        }
    }

    /// Create a new backend with WAL integration.
    /// All set/delete mutations will be written to the WAL.
    pub fn with_wal(wal: WriteAheadLog) -> Self {
        InMemoryStateBackend {
            stores: HashMap::new(),
            wal: Some(wal),
            snapshots: HashMap::new(),
        }
    }

    /// Set a key-value pair in the default store.
    pub fn set(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.set_in_store(DEFAULT_STORE, key, value)
    }

    /// Set a key-value pair in a named store.
    pub fn set_in_store(&mut self, store: &str, key: &[u8], value: &[u8]) -> Result<()> {
        if let Some(ref mut wal) = self.wal {
            wal.append_set(key, value)?;
        }
        self.stores
            .entry(store.to_string())
            .or_default()
            .insert(key.to_vec(), value.to_vec());
        Ok(())
    }

    /// Get a value from a named store.
    pub fn get_from_store(&self, store: &str, key: &[u8]) -> Result<Option<Vec<u8>>> {
        Ok(self.stores.get(store).and_then(|s| s.get(key).cloned()))
    }

    /// Delete a key from a named store.
    pub fn delete_from_store(&mut self, store: &str, key: &[u8]) -> Result<()> {
        if let Some(ref mut wal) = self.wal {
            wal.append_delete(key)?;
        }
        if let Some(store_map) = self.stores.get_mut(store) {
            store_map.remove(key);
        }
        Ok(())
    }

    /// Scan all key-value pairs in a named store, returned in key order.
    pub fn scan(&self, store: &str) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.stores
            .get(store)
            .map(|s| s.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
            .unwrap_or_default()
    }

    /// Scan key-value pairs whose key starts with `prefix`, returned in key order.
    pub fn prefix_scan(&self, store: &str, prefix: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
        let Some(store_map) = self.stores.get(store) else {
            return Vec::new();
        };

        let start = prefix.to_vec();
        let mut end = prefix.to_vec();

        if increment_prefix(&mut end) {
            store_map
                .range(start..end)
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect()
        } else {
            // All prefix bytes are 0xFF — scan to end
            store_map
                .range(start..)
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect()
        }
    }

    /// Remove all data from all stores.
    pub fn clear(&mut self) {
        self.stores.clear();
    }

    /// Flush the WAL to disk (no-op if no WAL is configured).
    pub fn flush_wal(&mut self) -> Result<()> {
        if let Some(ref mut wal) = self.wal {
            wal.flush()?;
        }
        Ok(())
    }

    /// Serialize all state stores to a binary snapshot.
    pub fn snapshot(&self) -> Result<Vec<u8>> {
        serialize_state(&self.stores)
    }

    /// Replace all state stores from a binary snapshot.
    pub fn restore_snapshot(&mut self, data: &[u8]) -> Result<()> {
        self.stores = deserialize_state(data)?;
        Ok(())
    }

    /// Access the underlying stores map.
    pub fn stores(&self) -> &HashMap<String, BTreeMap<Vec<u8>, Vec<u8>>> {
        &self.stores
    }
}

/// Increment the last non-0xFF byte and truncate. Returns false if all bytes are 0xFF.
fn increment_prefix(prefix: &mut Vec<u8>) -> bool {
    for i in (0..prefix.len()).rev() {
        if prefix[i] < 0xFF {
            prefix[i] += 1;
            prefix.truncate(i + 1);
            return true;
        }
    }
    false
}

impl StateBackend for InMemoryStateBackend {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.get_from_store(DEFAULT_STORE, key)
    }

    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        self.set(key, value)
    }

    fn delete(&mut self, key: &[u8]) -> Result<()> {
        self.delete_from_store(DEFAULT_STORE, key)
    }

    fn flush(&mut self) -> Result<()> {
        self.flush_wal()
    }

    fn checkpoint(&mut self, checkpoint_id: u64) -> Result<()> {
        let data = self.snapshot()?;
        self.snapshots.insert(checkpoint_id, data);
        Ok(())
    }

    fn restore(&mut self, checkpoint_id: u64) -> Result<()> {
        let data = self
            .snapshots
            .get(&checkpoint_id)
            .ok_or_else(|| {
                StormFlowError::StateError(format!("checkpoint {} not found", checkpoint_id))
            })?
            .clone();
        self.restore_snapshot(&data)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use stormflow_core::state::StateBackend;

    #[test]
    fn test_get_missing_key() {
        let backend = InMemoryStateBackend::new();
        assert_eq!(backend.get(b"nonexistent").unwrap(), None);
    }

    #[test]
    fn test_set_and_get() {
        let mut backend = InMemoryStateBackend::new();
        backend.put(b"key1", b"val1").unwrap();
        assert_eq!(backend.get(b"key1").unwrap(), Some(b"val1".to_vec()));
    }

    #[test]
    fn test_set_overwrite() {
        let mut backend = InMemoryStateBackend::new();
        backend.put(b"key1", b"val1").unwrap();
        backend.put(b"key1", b"val2").unwrap();
        assert_eq!(backend.get(b"key1").unwrap(), Some(b"val2".to_vec()));
    }

    #[test]
    fn test_delete_existing() {
        let mut backend = InMemoryStateBackend::new();
        backend.put(b"key1", b"val1").unwrap();
        backend.delete(b"key1").unwrap();
        assert_eq!(backend.get(b"key1").unwrap(), None);
    }

    #[test]
    fn test_delete_missing() {
        let mut backend = InMemoryStateBackend::new();
        // Deleting a non-existent key should not error
        backend.delete(b"nope").unwrap();
    }

    #[test]
    fn test_scan_all() {
        let mut backend = InMemoryStateBackend::new();
        backend.put(b"c", b"3").unwrap();
        backend.put(b"a", b"1").unwrap();
        backend.put(b"b", b"2").unwrap();

        let results = backend.scan(DEFAULT_STORE);
        assert_eq!(results.len(), 3);
        // BTreeMap returns in sorted order
        assert_eq!(results[0], (b"a".to_vec(), b"1".to_vec()));
        assert_eq!(results[1], (b"b".to_vec(), b"2".to_vec()));
        assert_eq!(results[2], (b"c".to_vec(), b"3".to_vec()));
    }

    #[test]
    fn test_scan_empty_store() {
        let backend = InMemoryStateBackend::new();
        let results = backend.scan("nonexistent");
        assert!(results.is_empty());
    }

    #[test]
    fn test_prefix_scan_matches() {
        let mut backend = InMemoryStateBackend::new();
        backend.set_in_store("s", b"user:1", b"alice").unwrap();
        backend.set_in_store("s", b"user:2", b"bob").unwrap();
        backend.set_in_store("s", b"order:1", b"pizza").unwrap();

        let results = backend.prefix_scan("s", b"user:");
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].0, b"user:1");
        assert_eq!(results[1].0, b"user:2");
    }

    #[test]
    fn test_prefix_scan_ordered() {
        let mut backend = InMemoryStateBackend::new();
        backend.set_in_store("s", b"ab3", b"v3").unwrap();
        backend.set_in_store("s", b"ab1", b"v1").unwrap();
        backend.set_in_store("s", b"ab2", b"v2").unwrap();
        backend.set_in_store("s", b"ac1", b"other").unwrap();

        let results = backend.prefix_scan("s", b"ab");
        assert_eq!(results.len(), 3);
        assert_eq!(results[0].0, b"ab1");
        assert_eq!(results[1].0, b"ab2");
        assert_eq!(results[2].0, b"ab3");
    }

    #[test]
    fn test_prefix_scan_empty_prefix() {
        let mut backend = InMemoryStateBackend::new();
        backend.set_in_store("s", b"a", b"1").unwrap();
        backend.set_in_store("s", b"b", b"2").unwrap();

        // Empty prefix matches everything
        let results = backend.prefix_scan("s", b"");
        assert_eq!(results.len(), 2);
    }

    #[test]
    fn test_clear() {
        let mut backend = InMemoryStateBackend::new();
        backend.put(b"k1", b"v1").unwrap();
        backend.set_in_store("other", b"k2", b"v2").unwrap();

        backend.clear();

        assert_eq!(backend.get(b"k1").unwrap(), None);
        assert_eq!(backend.get_from_store("other", b"k2").unwrap(), None);
    }

    #[test]
    fn test_checkpoint_restore() {
        let mut backend = InMemoryStateBackend::new();
        backend.put(b"key", b"original").unwrap();
        backend.checkpoint(1).unwrap();

        backend.put(b"key", b"modified").unwrap();
        backend.put(b"key2", b"added").unwrap();

        backend.restore(1).unwrap();
        assert_eq!(backend.get(b"key").unwrap(), Some(b"original".to_vec()));
        assert_eq!(backend.get(b"key2").unwrap(), None);
    }

    #[test]
    fn test_restore_missing_checkpoint() {
        let mut backend = InMemoryStateBackend::new();
        assert!(backend.restore(99).is_err());
    }

    #[test]
    fn test_multiple_stores() {
        let mut backend = InMemoryStateBackend::new();
        backend.set_in_store("a", b"key", b"val_a").unwrap();
        backend.set_in_store("b", b"key", b"val_b").unwrap();

        assert_eq!(
            backend.get_from_store("a", b"key").unwrap(),
            Some(b"val_a".to_vec())
        );
        assert_eq!(
            backend.get_from_store("b", b"key").unwrap(),
            Some(b"val_b".to_vec())
        );
    }

    #[test]
    fn test_flush_no_wal() {
        let mut backend = InMemoryStateBackend::new();
        backend.flush().unwrap(); // no-op, should not error
    }

    #[test]
    fn test_wal_integration() {
        use tempfile::tempdir;

        let dir = tempdir().unwrap();
        let wal_path = dir.path().join("wal");
        let wal = WriteAheadLog::new(&wal_path).unwrap();
        let mut backend = InMemoryStateBackend::with_wal(wal);

        backend.put(b"k1", b"v1").unwrap();
        backend.delete(b"k1").unwrap();
        backend.put(b"k2", b"v2").unwrap();
        backend.flush().unwrap();

        // Verify WAL recorded the mutations
        let mut wal2 = WriteAheadLog::new(&wal_path).unwrap();
        let entries = wal2.replay_from(0).unwrap();
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0].op, crate::wal::WalOp::Set);
        assert_eq!(entries[1].op, crate::wal::WalOp::Delete);
        assert_eq!(entries[2].op, crate::wal::WalOp::Set);
    }
}
