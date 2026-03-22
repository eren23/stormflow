use crate::error::Result;

/// Trait for state management backends
pub trait StateBackend: Send + Sync {
    /// Get a value by key
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>>;

    /// Store a key-value pair
    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()>;

    /// Delete a key
    fn delete(&mut self, key: &[u8]) -> Result<()>;

    /// Flush pending writes
    fn flush(&mut self) -> Result<()>;

    /// Create a checkpoint of current state
    fn checkpoint(&mut self, checkpoint_id: u64) -> Result<()>;

    /// Restore state from a checkpoint
    fn restore(&mut self, checkpoint_id: u64) -> Result<()>;
}
