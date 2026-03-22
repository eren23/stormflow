use std::collections::HashMap;

use stormflow_core::error::Result;
use stormflow_core::event::{Row, StreamEvent};
use stormflow_core::operator::{Operator, OperatorId};
use stormflow_core::types::Value;
use stormflow_core::window::{WindowAssigner, WindowId};

use crate::expression::PhysicalExpr;

// ---------------------------------------------------------------------------
// Side tag for two-sided join
// ---------------------------------------------------------------------------

/// Indicates which side of the join an event comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinSide {
    Left,
    Right,
}

/// A tagged event carries the side tag so the join operator knows where it came from.
#[derive(Debug, Clone)]
pub struct TaggedEvent {
    pub side: JoinSide,
    pub event: StreamEvent,
}

impl TaggedEvent {
    pub fn left(event: StreamEvent) -> Self {
        Self {
            side: JoinSide::Left,
            event,
        }
    }
    pub fn right(event: StreamEvent) -> Self {
        Self {
            side: JoinSide::Right,
            event,
        }
    }
}

// ---------------------------------------------------------------------------
// WindowedJoinOperator
// ---------------------------------------------------------------------------

struct BufferedRow {
    row: Row,
    timestamp: i64,
}

/// Windowed join operator with two-sided buffering.
///
/// Events from both sides are buffered per (key, window). When a new event
/// arrives on one side, it is joined with all buffered events on the other side
/// in the same (key, window).
pub struct WindowedJoinOperator {
    id: OperatorId,
    left_key_expr: PhysicalExpr,
    right_key_expr: PhysicalExpr,
    window_assigner: Box<dyn WindowAssigner>,
    // (serialized_key, window_id) -> buffered rows
    left_buffer: HashMap<(String, WindowId), Vec<BufferedRow>>,
    right_buffer: HashMap<(String, WindowId), Vec<BufferedRow>>,
}

impl WindowedJoinOperator {
    pub fn new(
        id: impl Into<OperatorId>,
        left_key_expr: PhysicalExpr,
        right_key_expr: PhysicalExpr,
        window_assigner: Box<dyn WindowAssigner>,
    ) -> Self {
        Self {
            id: id.into(),
            left_key_expr,
            right_key_expr,
            window_assigner,
            left_buffer: HashMap::new(),
            right_buffer: HashMap::new(),
        }
    }

    /// Process a tagged event (left or right side).
    pub fn process_tagged(&mut self, tagged: TaggedEvent) -> Result<Vec<StreamEvent>> {
        match tagged.event {
            StreamEvent::Data { row, timestamp } => {
                let key_expr = match tagged.side {
                    JoinSide::Left => &self.left_key_expr,
                    JoinSide::Right => &self.right_key_expr,
                };
                let key = format!("{}", key_expr.evaluate(&row)?);
                let window_ids = self.window_assigner.assign_windows(timestamp);

                let mut output = Vec::new();

                for window_id in &window_ids {
                    let compound_key = (key.clone(), window_id.clone());

                    match tagged.side {
                        JoinSide::Left => {
                            // Join with right buffer
                            if let Some(right_rows) = self.right_buffer.get(&compound_key) {
                                for right in right_rows {
                                    let joined = row.concat(&right.row);
                                    let ts = timestamp.max(right.timestamp);
                                    output.push(StreamEvent::data(joined, ts));
                                }
                            }
                            self.left_buffer
                                .entry(compound_key)
                                .or_default()
                                .push(BufferedRow {
                                    row: row.clone(),
                                    timestamp,
                                });
                        }
                        JoinSide::Right => {
                            // Join with left buffer
                            if let Some(left_rows) = self.left_buffer.get(&compound_key) {
                                for left in left_rows {
                                    let joined = left.row.concat(&row);
                                    let ts = timestamp.max(left.timestamp);
                                    output.push(StreamEvent::data(joined, ts));
                                }
                            }
                            self.right_buffer
                                .entry(compound_key)
                                .or_default()
                                .push(BufferedRow {
                                    row: row.clone(),
                                    timestamp,
                                });
                        }
                    }
                }

                Ok(output)
            }
            StreamEvent::Watermark(_) | StreamEvent::Checkpoint(_) => Ok(vec![tagged.event]),
        }
    }
}

impl Operator for WindowedJoinOperator {
    fn id(&self) -> &OperatorId {
        &self.id
    }

    fn process(&mut self, event: StreamEvent) -> Result<Vec<StreamEvent>> {
        // Default: treat untagged events as left-side
        self.process_tagged(TaggedEvent::left(event))
    }
}

// ---------------------------------------------------------------------------
// LookupJoinOperator
// ---------------------------------------------------------------------------

/// Lookup function type: given a key, returns matching rows from a lookup table.
pub type LookupFn = Box<dyn Fn(&Value) -> Result<Vec<Row>> + Send + Sync>;

/// Lookup join operator: for each input row, extracts a key and looks up
/// matching rows from an external source (e.g., a dimension table).
pub struct LookupJoinOperator {
    id: OperatorId,
    key_expr: PhysicalExpr,
    lookup: LookupFn,
}

impl LookupJoinOperator {
    pub fn new(
        id: impl Into<OperatorId>,
        key_expr: PhysicalExpr,
        lookup: LookupFn,
    ) -> Self {
        Self {
            id: id.into(),
            key_expr,
            lookup,
        }
    }
}

impl Operator for LookupJoinOperator {
    fn id(&self) -> &OperatorId {
        &self.id
    }

    fn process(&mut self, event: StreamEvent) -> Result<Vec<StreamEvent>> {
        match event {
            StreamEvent::Data { row, timestamp } => {
                let key = self.key_expr.evaluate(&row)?;
                let lookup_rows = (self.lookup)(&key)?;

                if lookup_rows.is_empty() {
                    return Ok(vec![]);
                }

                Ok(lookup_rows
                    .into_iter()
                    .map(|lr| StreamEvent::data(row.concat(&lr), timestamp))
                    .collect())
            }
            StreamEvent::Watermark(_) | StreamEvent::Checkpoint(_) => Ok(vec![event]),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use stormflow_core::types::Value;
    use stormflow_window::tumbling::TumblingWindowAssigner;

    fn make_data(values: Vec<Value>, ts: i64) -> StreamEvent {
        StreamEvent::data(Row::new(values), ts)
    }

    // -- WindowedJoinOperator -------------------------------------------------

    #[test]
    fn test_windowed_join_basic() {
        let mut op = WindowedJoinOperator::new(
            "j1",
            PhysicalExpr::Column(0),
            PhysicalExpr::Column(0),
            Box::new(TumblingWindowAssigner::new(1000)),
        );

        let left = make_data(vec![Value::Int(1), Value::String("left".into())], 100);
        let right = make_data(vec![Value::Int(1), Value::String("right".into())], 200);

        let r1 = op.process_tagged(TaggedEvent::left(left)).unwrap();
        assert!(r1.is_empty()); // No right side yet

        let r2 = op.process_tagged(TaggedEvent::right(right)).unwrap();
        assert_eq!(r2.len(), 1);
        if let StreamEvent::Data { row, .. } = &r2[0] {
            assert_eq!(row.len(), 4); // 2 left + 2 right
        }
    }

    #[test]
    fn test_windowed_join_no_match_different_keys() {
        let mut op = WindowedJoinOperator::new(
            "j1",
            PhysicalExpr::Column(0),
            PhysicalExpr::Column(0),
            Box::new(TumblingWindowAssigner::new(1000)),
        );

        let left = make_data(vec![Value::Int(1)], 100);
        let right = make_data(vec![Value::Int(2)], 200);

        op.process_tagged(TaggedEvent::left(left)).unwrap();
        let r2 = op.process_tagged(TaggedEvent::right(right)).unwrap();
        assert!(r2.is_empty());
    }

    #[test]
    fn test_windowed_join_no_match_different_windows() {
        let mut op = WindowedJoinOperator::new(
            "j1",
            PhysicalExpr::Column(0),
            PhysicalExpr::Column(0),
            Box::new(TumblingWindowAssigner::new(1000)),
        );

        let left = make_data(vec![Value::Int(1)], 100);
        let right = make_data(vec![Value::Int(1)], 1100); // different window

        op.process_tagged(TaggedEvent::left(left)).unwrap();
        let r2 = op.process_tagged(TaggedEvent::right(right)).unwrap();
        assert!(r2.is_empty());
    }

    #[test]
    fn test_windowed_join_multiple_matches() {
        let mut op = WindowedJoinOperator::new(
            "j1",
            PhysicalExpr::Column(0),
            PhysicalExpr::Column(0),
            Box::new(TumblingWindowAssigner::new(1000)),
        );

        let l1 = make_data(vec![Value::Int(1), Value::String("l1".into())], 100);
        let l2 = make_data(vec![Value::Int(1), Value::String("l2".into())], 200);
        let right = make_data(vec![Value::Int(1), Value::String("r1".into())], 300);

        op.process_tagged(TaggedEvent::left(l1)).unwrap();
        op.process_tagged(TaggedEvent::left(l2)).unwrap();
        let result = op.process_tagged(TaggedEvent::right(right)).unwrap();
        assert_eq!(result.len(), 2); // matches both left rows
    }

    #[test]
    fn test_windowed_join_bidirectional() {
        let mut op = WindowedJoinOperator::new(
            "j1",
            PhysicalExpr::Column(0),
            PhysicalExpr::Column(0),
            Box::new(TumblingWindowAssigner::new(1000)),
        );

        let left = make_data(vec![Value::Int(1)], 100);
        let right = make_data(vec![Value::Int(1)], 200);
        let left2 = make_data(vec![Value::Int(1)], 300);

        op.process_tagged(TaggedEvent::left(left)).unwrap();
        let r1 = op.process_tagged(TaggedEvent::right(right)).unwrap();
        assert_eq!(r1.len(), 1);
        // Now left2 should match the buffered right
        let r2 = op.process_tagged(TaggedEvent::left(left2)).unwrap();
        assert_eq!(r2.len(), 1);
    }

    #[test]
    fn test_windowed_join_watermark_passthrough() {
        let mut op = WindowedJoinOperator::new(
            "j1",
            PhysicalExpr::Column(0),
            PhysicalExpr::Column(0),
            Box::new(TumblingWindowAssigner::new(1000)),
        );
        let wm = StreamEvent::watermark(5000);
        let result = op.process_tagged(TaggedEvent::left(wm)).unwrap();
        assert_eq!(result.len(), 1);
        assert!(result[0].is_watermark());
    }

    #[test]
    fn test_windowed_join_checkpoint_passthrough() {
        let mut op = WindowedJoinOperator::new(
            "j1",
            PhysicalExpr::Column(0),
            PhysicalExpr::Column(0),
            Box::new(TumblingWindowAssigner::new(1000)),
        );
        let cp = StreamEvent::checkpoint(1, 5000);
        let result = op.process_tagged(TaggedEvent::left(cp)).unwrap();
        assert_eq!(result.len(), 1);
        assert!(result[0].is_checkpoint());
    }

    #[test]
    fn test_windowed_join_default_process_is_left() {
        let mut op = WindowedJoinOperator::new(
            "j1",
            PhysicalExpr::Column(0),
            PhysicalExpr::Column(0),
            Box::new(TumblingWindowAssigner::new(1000)),
        );
        let left = make_data(vec![Value::Int(1)], 100);
        let r1 = op.process(left).unwrap();
        assert!(r1.is_empty());

        let right = make_data(vec![Value::Int(1)], 200);
        let r2 = op.process_tagged(TaggedEvent::right(right)).unwrap();
        assert_eq!(r2.len(), 1);
    }

    #[test]
    fn test_windowed_join_timestamp_max() {
        let mut op = WindowedJoinOperator::new(
            "j1",
            PhysicalExpr::Column(0),
            PhysicalExpr::Column(0),
            Box::new(TumblingWindowAssigner::new(1000)),
        );
        let left = make_data(vec![Value::Int(1)], 100);
        let right = make_data(vec![Value::Int(1)], 500);

        op.process_tagged(TaggedEvent::left(left)).unwrap();
        let r = op.process_tagged(TaggedEvent::right(right)).unwrap();
        if let StreamEvent::Data { timestamp, .. } = &r[0] {
            assert_eq!(*timestamp, 500); // max(100, 500)
        }
    }

    #[test]
    fn test_windowed_join_id() {
        let op = WindowedJoinOperator::new(
            "my_join",
            PhysicalExpr::Column(0),
            PhysicalExpr::Column(0),
            Box::new(TumblingWindowAssigner::new(1000)),
        );
        assert_eq!(op.id(), "my_join");
    }

    // -- LookupJoinOperator ---------------------------------------------------

    #[test]
    fn test_lookup_join_match() {
        let lookup: LookupFn = Box::new(|key| {
            if let Value::Int(1) = key {
                Ok(vec![Row::new(vec![Value::String("found".into())])])
            } else {
                Ok(vec![])
            }
        });
        let mut op = LookupJoinOperator::new("lj1", PhysicalExpr::Column(0), lookup);
        let event = make_data(vec![Value::Int(1)], 100);
        let result = op.process(event).unwrap();
        assert_eq!(result.len(), 1);
        if let StreamEvent::Data { row, .. } = &result[0] {
            assert_eq!(row.len(), 2);
            assert_eq!(row.get(1).unwrap().clone(), Value::String("found".into()));
        }
    }

    #[test]
    fn test_lookup_join_no_match() {
        let lookup: LookupFn = Box::new(|_| Ok(vec![]));
        let mut op = LookupJoinOperator::new("lj1", PhysicalExpr::Column(0), lookup);
        let event = make_data(vec![Value::Int(1)], 100);
        let result = op.process(event).unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn test_lookup_join_multiple_results() {
        let lookup: LookupFn = Box::new(|_| {
            Ok(vec![
                Row::new(vec![Value::String("r1".into())]),
                Row::new(vec![Value::String("r2".into())]),
            ])
        });
        let mut op = LookupJoinOperator::new("lj1", PhysicalExpr::Column(0), lookup);
        let event = make_data(vec![Value::Int(1)], 100);
        let result = op.process(event).unwrap();
        assert_eq!(result.len(), 2);
    }

    #[test]
    fn test_lookup_join_watermark() {
        let lookup: LookupFn = Box::new(|_| Ok(vec![]));
        let mut op = LookupJoinOperator::new("lj1", PhysicalExpr::Column(0), lookup);
        let event = StreamEvent::watermark(5000);
        let result = op.process(event).unwrap();
        assert_eq!(result.len(), 1);
        assert!(result[0].is_watermark());
    }

    #[test]
    fn test_lookup_join_checkpoint() {
        let lookup: LookupFn = Box::new(|_| Ok(vec![]));
        let mut op = LookupJoinOperator::new("lj1", PhysicalExpr::Column(0), lookup);
        let event = StreamEvent::checkpoint(1, 5000);
        let result = op.process(event).unwrap();
        assert_eq!(result.len(), 1);
        assert!(result[0].is_checkpoint());
    }

    #[test]
    fn test_lookup_join_preserves_timestamp() {
        let lookup: LookupFn = Box::new(|_| Ok(vec![Row::new(vec![Value::Int(99)])]));
        let mut op = LookupJoinOperator::new("lj1", PhysicalExpr::Column(0), lookup);
        let event = make_data(vec![Value::Int(1)], 42);
        let result = op.process(event).unwrap();
        if let StreamEvent::Data { timestamp, .. } = &result[0] {
            assert_eq!(*timestamp, 42);
        }
    }

    #[test]
    fn test_lookup_join_id() {
        let lookup: LookupFn = Box::new(|_| Ok(vec![]));
        let op = LookupJoinOperator::new("my_lookup", PhysicalExpr::Column(0), lookup);
        assert_eq!(op.id(), "my_lookup");
    }
}
