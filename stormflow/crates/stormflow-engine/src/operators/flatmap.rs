use stormflow_core::error::Result;
use stormflow_core::event::{Row, StreamEvent};
use stormflow_core::operator::{Operator, OperatorId};

/// A user-supplied function that takes a row and produces zero or more output rows.
pub type FlatMapFn = Box<dyn Fn(&Row) -> Result<Vec<Row>> + Send + Sync>;

/// FlatMap operator: for each input row, invokes a user-defined function that
/// can produce zero or more output rows.
pub struct FlatMapOperator {
    id: OperatorId,
    func: FlatMapFn,
}

impl FlatMapOperator {
    pub fn new(id: impl Into<OperatorId>, func: FlatMapFn) -> Self {
        Self {
            id: id.into(),
            func,
        }
    }
}

impl Operator for FlatMapOperator {
    fn id(&self) -> &OperatorId {
        &self.id
    }

    fn process(&mut self, event: StreamEvent) -> Result<Vec<StreamEvent>> {
        match event {
            StreamEvent::Data { row, timestamp } => {
                let rows = (self.func)(&row)?;
                Ok(rows
                    .into_iter()
                    .map(|r| StreamEvent::data(r, timestamp))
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

    fn make_data(values: Vec<Value>, ts: i64) -> StreamEvent {
        StreamEvent::data(Row::new(values), ts)
    }

    #[test]
    fn test_flatmap_one_to_many() {
        let func: FlatMapFn = Box::new(|row| {
            let val = row.get(0).unwrap().clone();
            Ok(vec![
                Row::new(vec![val.clone(), Value::String("a".into())]),
                Row::new(vec![val, Value::String("b".into())]),
            ])
        });
        let mut op = FlatMapOperator::new("fm1", func);
        let event = make_data(vec![Value::Int(1)], 100);
        let result = op.process(event).unwrap();
        assert_eq!(result.len(), 2);
    }

    #[test]
    fn test_flatmap_one_to_zero() {
        let func: FlatMapFn = Box::new(|_row| Ok(vec![]));
        let mut op = FlatMapOperator::new("fm1", func);
        let event = make_data(vec![Value::Int(1)], 100);
        let result = op.process(event).unwrap();
        assert!(result.is_empty());
    }

    #[test]
    fn test_flatmap_one_to_one() {
        let func: FlatMapFn = Box::new(|row| Ok(vec![Row::new(row.values().to_vec())]));
        let mut op = FlatMapOperator::new("fm1", func);
        let event = make_data(vec![Value::Int(42)], 100);
        let result = op.process(event).unwrap();
        assert_eq!(result.len(), 1);
        if let StreamEvent::Data { row, .. } = &result[0] {
            assert_eq!(row.get(0).unwrap().clone(), Value::Int(42));
        }
    }

    #[test]
    fn test_flatmap_preserves_timestamp() {
        let func: FlatMapFn = Box::new(|row| Ok(vec![Row::new(row.values().to_vec())]));
        let mut op = FlatMapOperator::new("fm1", func);
        let event = make_data(vec![Value::Int(1)], 9999);
        let result = op.process(event).unwrap();
        if let StreamEvent::Data { timestamp, .. } = &result[0] {
            assert_eq!(*timestamp, 9999);
        }
    }

    #[test]
    fn test_flatmap_passes_watermark() {
        let func: FlatMapFn = Box::new(|_| Ok(vec![]));
        let mut op = FlatMapOperator::new("fm1", func);
        let event = StreamEvent::watermark(5000);
        let result = op.process(event).unwrap();
        assert_eq!(result.len(), 1);
        assert!(result[0].is_watermark());
    }

    #[test]
    fn test_flatmap_passes_checkpoint() {
        let func: FlatMapFn = Box::new(|_| Ok(vec![]));
        let mut op = FlatMapOperator::new("fm1", func);
        let event = StreamEvent::checkpoint(1, 5000);
        let result = op.process(event).unwrap();
        assert_eq!(result.len(), 1);
        assert!(result[0].is_checkpoint());
    }

    #[test]
    fn test_flatmap_error_propagation() {
        let func: FlatMapFn = Box::new(|_| {
            Err(stormflow_core::error::StormFlowError::InternalError(
                "boom".into(),
            ))
        });
        let mut op = FlatMapOperator::new("fm1", func);
        let event = make_data(vec![Value::Int(1)], 100);
        assert!(op.process(event).is_err());
    }

    #[test]
    fn test_flatmap_expand_string() {
        // Split a string into individual characters
        let func: FlatMapFn = Box::new(|row| {
            if let Some(Value::String(s)) = row.get(0) {
                Ok(s.chars()
                    .map(|c| Row::new(vec![Value::String(c.to_string())]))
                    .collect())
            } else {
                Ok(vec![])
            }
        });
        let mut op = FlatMapOperator::new("fm1", func);
        let event = make_data(vec![Value::String("abc".into())], 100);
        let result = op.process(event).unwrap();
        assert_eq!(result.len(), 3);
    }

    #[test]
    fn test_flatmap_multiple_timestamps_same() {
        let func: FlatMapFn = Box::new(|_| {
            Ok(vec![
                Row::new(vec![Value::Int(1)]),
                Row::new(vec![Value::Int(2)]),
                Row::new(vec![Value::Int(3)]),
            ])
        });
        let mut op = FlatMapOperator::new("fm1", func);
        let event = make_data(vec![Value::Int(0)], 42);
        let result = op.process(event).unwrap();
        for ev in &result {
            if let StreamEvent::Data { timestamp, .. } = ev {
                assert_eq!(*timestamp, 42);
            }
        }
    }

    #[test]
    fn test_flatmap_id() {
        let func: FlatMapFn = Box::new(|_| Ok(vec![]));
        let op = FlatMapOperator::new("my_flatmap", func);
        assert_eq!(op.id(), "my_flatmap");
    }
}
