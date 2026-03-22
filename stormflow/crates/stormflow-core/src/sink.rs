use crate::event::StreamEvent;
use crate::error::Result;

/// Trait for stream data sinks
pub trait Sink: Send + Sync {
    /// Initialize the sink
    fn open(&mut self) -> Result<()>;

    /// Write an event to the sink
    fn write(&mut self, event: StreamEvent) -> Result<()>;

    /// Flush any buffered data
    fn flush(&mut self) -> Result<()> {
        Ok(())
    }

    /// Close the sink and release resources
    fn close(&mut self) -> Result<()>;
}
