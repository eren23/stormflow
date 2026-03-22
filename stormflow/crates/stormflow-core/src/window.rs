use crate::types::Value;

/// Unique identifier for a window instance
pub type WindowId = String;

/// Specification for a window
#[derive(Debug, Clone)]
pub struct WindowSpec {
    pub window_type: WindowType,
    pub allowed_lateness_ms: u64,
}

impl WindowSpec {
    pub fn tumbling(size_ms: u64) -> Self {
        Self {
            window_type: WindowType::Tumbling { size_ms },
            allowed_lateness_ms: 0,
        }
    }

    pub fn sliding(size_ms: u64, slide_ms: u64) -> Self {
        Self {
            window_type: WindowType::Sliding { size_ms, slide_ms },
            allowed_lateness_ms: 0,
        }
    }

    pub fn session(gap_ms: u64) -> Self {
        Self {
            window_type: WindowType::Session { gap_ms },
            allowed_lateness_ms: 0,
        }
    }

    pub fn global() -> Self {
        Self {
            window_type: WindowType::Global,
            allowed_lateness_ms: 0,
        }
    }

    pub fn with_allowed_lateness(mut self, lateness_ms: u64) -> Self {
        self.allowed_lateness_ms = lateness_ms;
        self
    }
}

/// Types of windows
#[derive(Debug, Clone)]
pub enum WindowType {
    Tumbling { size_ms: u64 },
    Sliding { size_ms: u64, slide_ms: u64 },
    Session { gap_ms: u64 },
    Global,
}

/// Trait for assigning elements to windows
pub trait WindowAssigner: Send + Sync {
    /// Assign a timestamp to one or more windows
    fn assign_windows(&self, timestamp: i64) -> Vec<WindowId>;

    /// Get the default trigger for this window type
    fn default_trigger(&self) -> Box<dyn Trigger>;
}

/// Result of a trigger evaluation
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TriggerResult {
    Continue,
    Fire,
    FireAndPurge,
    Purge,
}

/// Trait for window triggers
pub trait Trigger: Send + Sync {
    /// Called for each element added to a window
    fn on_element(&mut self, timestamp: i64) -> TriggerResult;

    /// Called when processing time advances
    fn on_processing_time(&mut self, time: i64) -> TriggerResult;

    /// Called when event time advances (watermark)
    fn on_event_time(&mut self, watermark: i64) -> TriggerResult;

    /// Reset trigger state
    fn clear(&mut self);
}

/// Trait for aggregate functions over windows
pub trait AggregateFunction: Send + Sync {
    /// Create a new accumulator
    fn create_accumulator(&self) -> Box<dyn AccumulatorState>;

    /// Add a value to the accumulator
    fn add(&self, accumulator: &mut dyn AccumulatorState, value: &Value);

    /// Get the current result from the accumulator
    fn get_result(&self, accumulator: &dyn AccumulatorState) -> Value;

    /// Merge two accumulators
    fn merge(&self, a: &mut dyn AccumulatorState, b: &dyn AccumulatorState);
}

/// Trait for accumulator state in aggregate functions
pub trait AccumulatorState: Send + Sync + std::fmt::Debug {
    /// Serialize state to bytes
    fn serialize(&self) -> Vec<u8>;

    /// Reset accumulator to initial state
    fn reset(&mut self);

    /// Clone the accumulator state
    fn clone_state(&self) -> Box<dyn AccumulatorState>;
}
