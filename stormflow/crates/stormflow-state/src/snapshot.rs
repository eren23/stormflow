use std::collections::{BTreeMap, HashMap};

use stormflow_core::error::{Result, StormFlowError};

/// Serialize state stores to a binary format using bincode.
pub fn serialize_state(
    stores: &HashMap<String, BTreeMap<Vec<u8>, Vec<u8>>>,
) -> Result<Vec<u8>> {
    bincode::serialize(stores)
        .map_err(|e| StormFlowError::StateError(format!("serialization failed: {}", e)))
}

/// Deserialize state stores from a binary format using bincode.
pub fn deserialize_state(
    data: &[u8],
) -> Result<HashMap<String, BTreeMap<Vec<u8>, Vec<u8>>>> {
    bincode::deserialize(data)
        .map_err(|e| StormFlowError::StateError(format!("deserialization failed: {}", e)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_snapshot_roundtrip_empty() {
        let stores: HashMap<String, BTreeMap<Vec<u8>, Vec<u8>>> = HashMap::new();
        let data = serialize_state(&stores).unwrap();
        let restored = deserialize_state(&data).unwrap();
        assert_eq!(stores, restored);
    }

    #[test]
    fn test_snapshot_roundtrip_single_store() {
        let mut stores = HashMap::new();
        let mut store = BTreeMap::new();
        store.insert(b"key1".to_vec(), b"val1".to_vec());
        store.insert(b"key2".to_vec(), b"val2".to_vec());
        stores.insert("default".to_string(), store);

        let data = serialize_state(&stores).unwrap();
        let restored = deserialize_state(&data).unwrap();
        assert_eq!(stores, restored);
    }

    #[test]
    fn test_snapshot_roundtrip_multi_store() {
        let mut stores = HashMap::new();

        let mut store_a = BTreeMap::new();
        store_a.insert(b"a1".to_vec(), b"v1".to_vec());
        stores.insert("store_a".to_string(), store_a);

        let mut store_b = BTreeMap::new();
        store_b.insert(b"b1".to_vec(), b"v1".to_vec());
        store_b.insert(b"b2".to_vec(), b"v2".to_vec());
        stores.insert("store_b".to_string(), store_b);

        let data = serialize_state(&stores).unwrap();
        let restored = deserialize_state(&data).unwrap();
        assert_eq!(stores, restored);
    }

    #[test]
    fn test_snapshot_roundtrip_large_values() {
        let mut stores = HashMap::new();
        let mut store = BTreeMap::new();

        let large_key = vec![0xABu8; 10_000];
        let large_val = vec![0xCDu8; 100_000];
        store.insert(large_key.clone(), large_val.clone());
        stores.insert("big".to_string(), store);

        let data = serialize_state(&stores).unwrap();
        let restored = deserialize_state(&data).unwrap();
        assert_eq!(
            restored["big"].get(&large_key).unwrap(),
            &large_val
        );
    }

    #[test]
    fn test_snapshot_corrupt_data() {
        let result = deserialize_state(b"not valid bincode data at all!!!");
        assert!(result.is_err());
    }

    #[test]
    fn test_snapshot_roundtrip_empty_values() {
        let mut stores = HashMap::new();
        let mut store = BTreeMap::new();
        store.insert(b"empty_val".to_vec(), Vec::new());
        store.insert(Vec::new(), b"empty_key".to_vec());
        stores.insert("default".to_string(), store);

        let data = serialize_state(&stores).unwrap();
        let restored = deserialize_state(&data).unwrap();
        assert_eq!(stores, restored);
    }
}
