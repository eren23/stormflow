use crate::event::StreamEvent;
use crate::error::Result;

/// Unique identifier for an operator
pub type OperatorId = String;

/// Core trait for stream processing operators
pub trait Operator: Send + Sync {
    /// Returns the unique identifier of this operator
    fn id(&self) -> &OperatorId;

    /// Process a single stream event and produce zero or more output events
    fn process(&mut self, event: StreamEvent) -> Result<Vec<StreamEvent>>;

    /// Called when the operator is initialized
    fn open(&mut self) -> Result<()> {
        Ok(())
    }

    /// Called when the operator is shutting down
    fn close(&mut self) -> Result<()> {
        Ok(())
    }
}
