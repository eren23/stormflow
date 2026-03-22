use crate::event::StreamEvent;
use crate::error::Result;

/// Trait for stream data sources
pub trait Source: Send + Sync {
    /// Initialize the source
    fn open(&mut self) -> Result<()>;

    /// Read the next event from the source
    fn next(&mut self) -> Result<Option<StreamEvent>>;

    /// Close the source and release resources
    fn close(&mut self) -> Result<()>;
}
