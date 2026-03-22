use stormflow_core::error::{Result, StormFlowError};
use stormflow_core::event::StreamEvent;
use stormflow_core::operator::{Operator, OperatorId};
use stormflow_core::types::Value;

use crate::expression::PhysicalExpr;

/// Stateless filter operator that evaluates a predicate expression on each row.
/// Rows where the predicate evaluates to `true` are forwarded; all others are dropped.
pub struct FilterOperator {
    id: OperatorId,
    predicate: PhysicalExpr,
}

impl FilterOperator {
    pub fn new(id: impl Into<OperatorId>, predicate: PhysicalExpr) -> Self {
        Self {
            id: id.into(),
            predicate,
        }
    }
}

impl Operator for FilterOperator {
    fn id(&self) -> &OperatorId {
        &self.id
    }

    fn process(&mut self, event: StreamEvent) -> Result<Vec<StreamEvent>> {
        match &event {
            StreamEvent::Data { row, .. } => {
                let result = self.predicate.evaluate(row)?;
                match result {
                    Value::Boolean(true) => Ok(vec![event]),
                    Value::Boolean(false) | Value::Null => Ok(vec![]),
                    _ => Err(StormFlowError::TypeError(
                        "filter predicate must evaluate to Boolean".into(),
                    )),
                }
            }
            // Pass through watermarks and checkpoints
            StreamEvent::Watermark(_) | StreamEvent::Checkpoint(_) => Ok(vec![event]),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expression::BinaryOpKind;
    use stormflow_core::event::Row;
    use stormflow_core::types::Value;

    fn make_data(values: Vec<Value>, ts: i64) -> StreamEvent {
        StreamEvent::data(Row::new(values), ts)
    }

    #[test]
    fn test_filter_passes_matching_row() {
        // col0 > 5
        let pred = PhysicalExpr::BinaryOp {
            op: BinaryOpKind::Gt,
            left: Box::new(PhysicalExpr::Column(0)),
            right: Box::new(PhysicalExpr::Literal(Value::Int(5))),
        };
        let mut op = FilterOperator::new("f1", pred);
        let event = make_data(vec![Value::Int(10)], 1000);
        let result = op.process(event).unwrap();
        assert_eq!(result.len(), 1);
    }

    #[test]
    fn test_filter_drops_non_matching_row() {
        let pred = PhysicalExpr::BinaryOp {
            op: BinaryOpKind::Gt,
            left: Box::new(PhysicalExpr::Column(0)),
            right: Box::new(PhysicalExpr::Literal(Value::Int(5))),
        };
        let mut op = FilterOperator::new("f1", pred);
        let event = make_data(vec![Value::Int(3)], 1000);
        let result = op.process(event).unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn test_filter_null_predicate_drops() {
        // col0 = NULL -> NULL (falsy)
        let pred = PhysicalExpr::BinaryOp {
            op: BinaryOpKind::Eq,
            left: Box::new(PhysicalExpr::Column(0)),
            right: Box::new(PhysicalExpr::Literal(Value::Null)),
        };
        let mut op = FilterOperator::new("f1", pred);
        let event = make_data(vec![Value::Int(1)], 1000);
        let result = op.process(event).unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn test_filter_passes_watermark() {
        let pred = PhysicalExpr::Literal(Value::Boolean(false));
        let mut op = FilterOperator::new("f1", pred);
        let event = StreamEvent::watermark(5000);
        let result = op.process(event).unwrap();
        assert_eq!(result.len(), 1);
        assert!(result[0].is_watermark());
    }

    #[test]
    fn test_filter_passes_checkpoint() {
        let pred = PhysicalExpr::Literal(Value::Boolean(false));
        let mut op = FilterOperator::new("f1", pred);
        let event = StreamEvent::checkpoint(1, 5000);
        let result = op.process(event).unwrap();
        assert_eq!(result.len(), 1);
        assert!(result[0].is_checkpoint());
    }

    #[test]
    fn test_filter_literal_true() {
        let pred = PhysicalExpr::Literal(Value::Boolean(true));
        let mut op = FilterOperator::new("f1", pred);
        let event = make_data(vec![Value::Int(1)], 1000);
        let result = op.process(event).unwrap();
        assert_eq!(result.len(), 1);
    }

    #[test]
    fn test_filter_literal_false() {
        let pred = PhysicalExpr::Literal(Value::Boolean(false));
        let mut op = FilterOperator::new("f1", pred);
        let event = make_data(vec![Value::Int(1)], 1000);
        let result = op.process(event).unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn test_filter_non_boolean_error() {
        let pred = PhysicalExpr::Literal(Value::Int(1));
        let mut op = FilterOperator::new("f1", pred);
        let event = make_data(vec![Value::Int(1)], 1000);
        assert!(op.process(event).is_err());
    }

    #[test]
    fn test_filter_complex_predicate() {
        // col0 > 5 AND col1 = 'hello'
        let pred = PhysicalExpr::BinaryOp {
            op: BinaryOpKind::And,
            left: Box::new(PhysicalExpr::BinaryOp {
                op: BinaryOpKind::Gt,
                left: Box::new(PhysicalExpr::Column(0)),
                right: Box::new(PhysicalExpr::Literal(Value::Int(5))),
            }),
            right: Box::new(PhysicalExpr::BinaryOp {
                op: BinaryOpKind::Eq,
                left: Box::new(PhysicalExpr::Column(1)),
                right: Box::new(PhysicalExpr::Literal(Value::String("hello".into()))),
            }),
        };
        let mut op = FilterOperator::new("f1", pred);
        let event = make_data(vec![Value::Int(10), Value::String("hello".into())], 1000);
        let result = op.process(event).unwrap();
        assert_eq!(result.len(), 1);
    }

    #[test]
    fn test_filter_preserves_timestamp() {
        let pred = PhysicalExpr::Literal(Value::Boolean(true));
        let mut op = FilterOperator::new("f1", pred);
        let event = make_data(vec![Value::Int(1)], 9999);
        let result = op.process(event).unwrap();
        if let StreamEvent::Data { timestamp, .. } = &result[0] {
            assert_eq!(*timestamp, 9999);
        } else {
            panic!("expected Data event");
        }
    }

    #[test]
    fn test_filter_id() {
        let op = FilterOperator::new("my_filter", PhysicalExpr::Literal(Value::Boolean(true)));
        assert_eq!(op.id(), "my_filter");
    }
}
