use stormflow_core::error::Result;
use stormflow_core::event::StreamEvent;
use stormflow_core::operator::{Operator, OperatorId};

// ---------------------------------------------------------------------------
// Input tag for union
// ---------------------------------------------------------------------------

/// Tag indicating which input a union event came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnionInput {
    First,
    Second,
}

/// A tagged event for the union operator.
#[derive(Debug, Clone)]
pub struct UnionTaggedEvent {
    pub input: UnionInput,
    pub event: StreamEvent,
}

impl UnionTaggedEvent {
    pub fn first(event: StreamEvent) -> Self {
        Self {
            input: UnionInput::First,
            event,
        }
    }
    pub fn second(event: StreamEvent) -> Self {
        Self {
            input: UnionInput::Second,
            event,
        }
    }
}

// ---------------------------------------------------------------------------
// UnionOperator
// ---------------------------------------------------------------------------

/// Union operator that merges two input streams.
///
/// Data events are forwarded as-is. Watermarks are held until both inputs
/// have advanced, emitting the minimum watermark across both inputs.
pub struct UnionOperator {
    id: OperatorId,
    /// Last watermark seen from each input.
    watermarks: [i64; 2],
    /// The last emitted watermark.
    last_emitted: i64,
}

impl UnionOperator {
    pub fn new(id: impl Into<OperatorId>) -> Self {
        Self {
            id: id.into(),
            watermarks: [i64::MIN, i64::MIN],
            last_emitted: i64::MIN,
        }
    }

    /// Process a tagged event from one of the two inputs.
    pub fn process_tagged(&mut self, tagged: UnionTaggedEvent) -> Result<Vec<StreamEvent>> {
        let idx = match tagged.input {
            UnionInput::First => 0,
            UnionInput::Second => 1,
        };

        match tagged.event {
            StreamEvent::Data { .. } => Ok(vec![tagged.event]),

            StreamEvent::Watermark(ref wm) => {
                self.watermarks[idx] = self.watermarks[idx].max(wm.timestamp);
                let min_wm = self.watermarks[0].min(self.watermarks[1]);
                if min_wm > self.last_emitted {
                    self.last_emitted = min_wm;
                    Ok(vec![StreamEvent::watermark(min_wm)])
                } else {
                    Ok(vec![])
                }
            }

            StreamEvent::Checkpoint(_) => Ok(vec![tagged.event]),
        }
    }
}

impl Operator for UnionOperator {
    fn id(&self) -> &OperatorId {
        &self.id
    }

    fn process(&mut self, event: StreamEvent) -> Result<Vec<StreamEvent>> {
        // Default: treat as first input
        self.process_tagged(UnionTaggedEvent::first(event))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use stormflow_core::event::Row;
    use stormflow_core::types::Value;

    fn make_data(values: Vec<Value>, ts: i64) -> StreamEvent {
        StreamEvent::data(Row::new(values), ts)
    }

    #[test]
    fn test_union_forwards_data_from_first() {
        let mut op = UnionOperator::new("u1");
        let event = make_data(vec![Value::Int(1)], 100);
        let result = op.process_tagged(UnionTaggedEvent::first(event)).unwrap();
        assert_eq!(result.len(), 1);
        assert!(result[0].is_data());
    }

    #[test]
    fn test_union_forwards_data_from_second() {
        let mut op = UnionOperator::new("u1");
        let event = make_data(vec![Value::Int(2)], 200);
        let result = op.process_tagged(UnionTaggedEvent::second(event)).unwrap();
        assert_eq!(result.len(), 1);
        assert!(result[0].is_data());
    }

    #[test]
    fn test_union_watermark_held_until_both_advance() {
        let mut op = UnionOperator::new("u1");
        // First input watermark at 1000
        let r1 = op
            .process_tagged(UnionTaggedEvent::first(StreamEvent::watermark(1000)))
            .unwrap();
        // Should not emit yet since second is at MIN
        assert!(r1.is_empty());
    }

    #[test]
    fn test_union_watermark_emits_min() {
        let mut op = UnionOperator::new("u1");
        op.process_tagged(UnionTaggedEvent::first(StreamEvent::watermark(1000)))
            .unwrap();
        let r2 = op
            .process_tagged(UnionTaggedEvent::second(StreamEvent::watermark(500)))
            .unwrap();
        // min(1000, 500) = 500
        assert_eq!(r2.len(), 1);
        if let StreamEvent::Watermark(wm) = &r2[0] {
            assert_eq!(wm.timestamp, 500);
        }
    }

    #[test]
    fn test_union_watermark_advances() {
        let mut op = UnionOperator::new("u1");
        op.process_tagged(UnionTaggedEvent::first(StreamEvent::watermark(1000)))
            .unwrap();
        op.process_tagged(UnionTaggedEvent::second(StreamEvent::watermark(500)))
            .unwrap();

        // Advance second to 1500
        let r = op
            .process_tagged(UnionTaggedEvent::second(StreamEvent::watermark(1500)))
            .unwrap();
        // min(1000, 1500) = 1000
        assert_eq!(r.len(), 1);
        if let StreamEvent::Watermark(wm) = &r[0] {
            assert_eq!(wm.timestamp, 1000);
        }
    }

    #[test]
    fn test_union_watermark_no_duplicate_emit() {
        let mut op = UnionOperator::new("u1");
        op.process_tagged(UnionTaggedEvent::first(StreamEvent::watermark(1000)))
            .unwrap();
        op.process_tagged(UnionTaggedEvent::second(StreamEvent::watermark(500)))
            .unwrap();

        // Second watermark at same value should not re-emit
        let r = op
            .process_tagged(UnionTaggedEvent::second(StreamEvent::watermark(500)))
            .unwrap();
        assert!(r.is_empty());
    }

    #[test]
    fn test_union_checkpoint_from_first() {
        let mut op = UnionOperator::new("u1");
        let event = StreamEvent::checkpoint(1, 1000);
        let result = op
            .process_tagged(UnionTaggedEvent::first(event))
            .unwrap();
        assert_eq!(result.len(), 1);
        assert!(result[0].is_checkpoint());
    }

    #[test]
    fn test_union_checkpoint_from_second() {
        let mut op = UnionOperator::new("u1");
        let event = StreamEvent::checkpoint(2, 2000);
        let result = op
            .process_tagged(UnionTaggedEvent::second(event))
            .unwrap();
        assert_eq!(result.len(), 1);
        assert!(result[0].is_checkpoint());
    }

    #[test]
    fn test_union_preserves_data_row() {
        let mut op = UnionOperator::new("u1");
        let event = make_data(vec![Value::Int(42), Value::String("hello".into())], 100);
        let result = op
            .process_tagged(UnionTaggedEvent::first(event))
            .unwrap();
        if let StreamEvent::Data { row, timestamp } = &result[0] {
            assert_eq!(*timestamp, 100);
            assert_eq!(row.get(0).unwrap().clone(), Value::Int(42));
            assert_eq!(row.get(1).unwrap().clone(), Value::String("hello".into()));
        }
    }

    #[test]
    fn test_union_default_process() {
        let mut op = UnionOperator::new("u1");
        let event = make_data(vec![Value::Int(1)], 100);
        let result = op.process(event).unwrap();
        assert_eq!(result.len(), 1);
    }

    #[test]
    fn test_union_id() {
        let op = UnionOperator::new("my_union");
        assert_eq!(op.id(), "my_union");
    }

    #[test]
    fn test_union_watermark_both_advance_together() {
        let mut op = UnionOperator::new("u1");
        // Both advance to 1000
        op.process_tagged(UnionTaggedEvent::first(StreamEvent::watermark(1000)))
            .unwrap();
        let r = op
            .process_tagged(UnionTaggedEvent::second(StreamEvent::watermark(1000)))
            .unwrap();
        assert_eq!(r.len(), 1);
        if let StreamEvent::Watermark(wm) = &r[0] {
            assert_eq!(wm.timestamp, 1000);
        }
    }
}
