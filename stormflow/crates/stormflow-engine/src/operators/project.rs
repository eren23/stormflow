use stormflow_core::error::Result;
use stormflow_core::event::{Row, StreamEvent};
use stormflow_core::operator::{Operator, OperatorId};

use crate::expression::PhysicalExpr;

/// Projection operator that evaluates a list of expressions to produce a new Row.
pub struct ProjectOperator {
    id: OperatorId,
    exprs: Vec<PhysicalExpr>,
}

impl ProjectOperator {
    pub fn new(id: impl Into<OperatorId>, exprs: Vec<PhysicalExpr>) -> Self {
        Self {
            id: id.into(),
            exprs,
        }
    }
}

impl Operator for ProjectOperator {
    fn id(&self) -> &OperatorId {
        &self.id
    }

    fn process(&mut self, event: StreamEvent) -> Result<Vec<StreamEvent>> {
        match event {
            StreamEvent::Data { row, timestamp } => {
                let values = self
                    .exprs
                    .iter()
                    .map(|e| e.evaluate(&row))
                    .collect::<Result<Vec<_>>>()?;
                Ok(vec![StreamEvent::data(Row::new(values), timestamp)])
            }
            StreamEvent::Watermark(_) | StreamEvent::Checkpoint(_) => Ok(vec![event]),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expression::{BinaryOpKind, PhysicalExpr};
    use stormflow_core::types::Value;

    fn make_data(values: Vec<Value>, ts: i64) -> StreamEvent {
        StreamEvent::data(Row::new(values), ts)
    }

    #[test]
    fn test_project_select_columns() {
        let exprs = vec![PhysicalExpr::Column(1), PhysicalExpr::Column(0)];
        let mut op = ProjectOperator::new("p1", exprs);
        let event = make_data(vec![Value::Int(1), Value::String("a".into())], 100);
        let result = op.process(event).unwrap();
        assert_eq!(result.len(), 1);
        if let StreamEvent::Data { row, .. } = &result[0] {
            assert_eq!(row.get(0).unwrap().clone(), Value::String("a".into()));
            assert_eq!(row.get(1).unwrap().clone(), Value::Int(1));
        }
    }

    #[test]
    fn test_project_computed_column() {
        // col0 * 2
        let exprs = vec![PhysicalExpr::BinaryOp {
            op: BinaryOpKind::Mul,
            left: Box::new(PhysicalExpr::Column(0)),
            right: Box::new(PhysicalExpr::Literal(Value::Int(2))),
        }];
        let mut op = ProjectOperator::new("p1", exprs);
        let event = make_data(vec![Value::Int(5)], 100);
        let result = op.process(event).unwrap();
        if let StreamEvent::Data { row, .. } = &result[0] {
            assert_eq!(row.get(0).unwrap().clone(), Value::Int(10));
        }
    }

    #[test]
    fn test_project_literal_only() {
        let exprs = vec![PhysicalExpr::Literal(Value::String("constant".into()))];
        let mut op = ProjectOperator::new("p1", exprs);
        let event = make_data(vec![Value::Int(1)], 100);
        let result = op.process(event).unwrap();
        if let StreamEvent::Data { row, .. } = &result[0] {
            assert_eq!(
                row.get(0).unwrap().clone(),
                Value::String("constant".into())
            );
        }
    }

    #[test]
    fn test_project_preserves_timestamp() {
        let exprs = vec![PhysicalExpr::Column(0)];
        let mut op = ProjectOperator::new("p1", exprs);
        let event = make_data(vec![Value::Int(1)], 42);
        let result = op.process(event).unwrap();
        if let StreamEvent::Data { timestamp, .. } = &result[0] {
            assert_eq!(*timestamp, 42);
        }
    }

    #[test]
    fn test_project_passes_watermark() {
        let exprs = vec![PhysicalExpr::Column(0)];
        let mut op = ProjectOperator::new("p1", exprs);
        let event = StreamEvent::watermark(5000);
        let result = op.process(event).unwrap();
        assert_eq!(result.len(), 1);
        assert!(result[0].is_watermark());
    }

    #[test]
    fn test_project_passes_checkpoint() {
        let exprs = vec![PhysicalExpr::Column(0)];
        let mut op = ProjectOperator::new("p1", exprs);
        let event = StreamEvent::checkpoint(1, 5000);
        let result = op.process(event).unwrap();
        assert_eq!(result.len(), 1);
        assert!(result[0].is_checkpoint());
    }

    #[test]
    fn test_project_empty_exprs() {
        let exprs: Vec<PhysicalExpr> = vec![];
        let mut op = ProjectOperator::new("p1", exprs);
        let event = make_data(vec![Value::Int(1)], 100);
        let result = op.process(event).unwrap();
        if let StreamEvent::Data { row, .. } = &result[0] {
            assert_eq!(row.len(), 0);
        }
    }

    #[test]
    fn test_project_multiple_computed() {
        let exprs = vec![
            PhysicalExpr::BinaryOp {
                op: BinaryOpKind::Add,
                left: Box::new(PhysicalExpr::Column(0)),
                right: Box::new(PhysicalExpr::Literal(Value::Int(1))),
            },
            PhysicalExpr::BinaryOp {
                op: BinaryOpKind::Sub,
                left: Box::new(PhysicalExpr::Column(0)),
                right: Box::new(PhysicalExpr::Literal(Value::Int(1))),
            },
        ];
        let mut op = ProjectOperator::new("p1", exprs);
        let event = make_data(vec![Value::Int(10)], 100);
        let result = op.process(event).unwrap();
        if let StreamEvent::Data { row, .. } = &result[0] {
            assert_eq!(row.get(0).unwrap().clone(), Value::Int(11));
            assert_eq!(row.get(1).unwrap().clone(), Value::Int(9));
        }
    }

    #[test]
    fn test_project_null_column() {
        let exprs = vec![PhysicalExpr::Column(0)];
        let mut op = ProjectOperator::new("p1", exprs);
        let event = make_data(vec![Value::Null], 100);
        let result = op.process(event).unwrap();
        if let StreamEvent::Data { row, .. } = &result[0] {
            assert!(row.get(0).unwrap().is_null());
        }
    }

    #[test]
    fn test_project_id() {
        let op = ProjectOperator::new("my_project", vec![]);
        assert_eq!(op.id(), "my_project");
    }
}
