use serde::{Serialize, Deserialize};
use crate::types::Value;

/// A row of data values
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Row {
    values: Vec<Value>,
}

impl Row {
    pub fn new(values: Vec<Value>) -> Self {
        Self { values }
    }

    pub fn values(&self) -> &[Value] {
        &self.values
    }

    /// Get value at index
    pub fn get(&self, index: usize) -> Option<&Value> {
        self.values.get(index)
    }

    /// Project specific columns by indices
    pub fn project(&self, indices: &[usize]) -> Row {
        let values = indices
            .iter()
            .filter_map(|&i| self.values.get(i).cloned())
            .collect();
        Row { values }
    }

    /// Concatenate with another row
    pub fn concat(&self, other: &Row) -> Row {
        let mut values = self.values.clone();
        values.extend(other.values.iter().cloned());
        Row { values }
    }

    pub fn len(&self) -> usize {
        self.values.len()
    }

    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }
}

/// Watermark indicating event-time progress
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Watermark {
    pub timestamp: i64,
}

impl Watermark {
    pub fn new(timestamp: i64) -> Self {
        Self { timestamp }
    }
}

/// Checkpoint barrier for exactly-once processing
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckpointBarrier {
    pub checkpoint_id: u64,
    pub timestamp: i64,
}

impl CheckpointBarrier {
    pub fn new(checkpoint_id: u64, timestamp: i64) -> Self {
        Self { checkpoint_id, timestamp }
    }
}

/// Events flowing through the stream processing pipeline
#[derive(Debug, Clone)]
pub enum StreamEvent {
    Data { row: Row, timestamp: i64 },
    Watermark(Watermark),
    Checkpoint(CheckpointBarrier),
}

impl StreamEvent {
    pub fn data(row: Row, timestamp: i64) -> Self {
        StreamEvent::Data { row, timestamp }
    }

    pub fn watermark(timestamp: i64) -> Self {
        StreamEvent::Watermark(Watermark::new(timestamp))
    }

    pub fn checkpoint(id: u64, timestamp: i64) -> Self {
        StreamEvent::Checkpoint(CheckpointBarrier::new(id, timestamp))
    }

    pub fn is_data(&self) -> bool {
        matches!(self, StreamEvent::Data { .. })
    }

    pub fn is_watermark(&self) -> bool {
        matches!(self, StreamEvent::Watermark(_))
    }

    pub fn is_checkpoint(&self) -> bool {
        matches!(self, StreamEvent::Checkpoint(_))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Value;

    #[test]
    fn test_row_get() {
        let row = Row::new(vec![Value::Int(1), Value::String("hello".into())]);
        assert!(matches!(row.get(0), Some(Value::Int(1))));
        assert!(row.get(5).is_none());
    }

    #[test]
    fn test_row_project() {
        let row = Row::new(vec![Value::Int(1), Value::Int(2), Value::Int(3)]);
        let projected = row.project(&[0, 2]);
        assert_eq!(projected.len(), 2);
        assert!(matches!(projected.get(0), Some(Value::Int(1))));
        assert!(matches!(projected.get(1), Some(Value::Int(3))));
    }

    #[test]
    fn test_row_concat() {
        let r1 = Row::new(vec![Value::Int(1)]);
        let r2 = Row::new(vec![Value::Int(2), Value::Int(3)]);
        let combined = r1.concat(&r2);
        assert_eq!(combined.len(), 3);
    }

    #[test]
    fn test_stream_event_data() {
        let row = Row::new(vec![Value::Int(42)]);
        let event = StreamEvent::data(row, 1000);
        assert!(event.is_data());
        assert!(!event.is_watermark());
        assert!(!event.is_checkpoint());
    }

    #[test]
    fn test_stream_event_watermark() {
        let event = StreamEvent::watermark(5000);
        assert!(event.is_watermark());
        assert!(!event.is_data());
    }

    #[test]
    fn test_stream_event_checkpoint() {
        let event = StreamEvent::checkpoint(1, 6000);
        assert!(event.is_checkpoint());
    }

    #[test]
    fn test_watermark_new() {
        let w = Watermark::new(12345);
        assert_eq!(w.timestamp, 12345);
    }

    #[test]
    fn test_checkpoint_barrier_new() {
        let cb = CheckpointBarrier::new(42, 99999);
        assert_eq!(cb.checkpoint_id, 42);
        assert_eq!(cb.timestamp, 99999);
    }
}
