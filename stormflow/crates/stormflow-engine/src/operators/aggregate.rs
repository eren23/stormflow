use std::collections::HashMap;

use stormflow_core::error::Result;
use stormflow_core::event::{Row, StreamEvent};
use stormflow_core::operator::{Operator, OperatorId};
use stormflow_core::types::Value;
use stormflow_core::window::{AccumulatorState, AggregateFunction, Trigger, TriggerResult, WindowAssigner, WindowId};

use crate::expression::PhysicalExpr;
use crate::operators::EmitStrategy;

/// Per-window accumulator state for a single group key.
struct WindowAccumulator {
    accumulators: Vec<Box<dyn AccumulatorState>>,
    trigger: Box<dyn Trigger>,
}

/// Aggregate operator that performs windowed, keyed aggregation.
///
/// For each input row:
/// 1. Extract the group key using `key_exprs`
/// 2. Extract the value to aggregate using `value_expr`
/// 3. Assign the event to windows via `WindowAssigner`
/// 4. Update accumulators per (key, window)
/// 5. Emit results based on trigger + EmitStrategy
pub struct AggregateOperator {
    id: OperatorId,
    key_exprs: Vec<PhysicalExpr>,
    value_expr: PhysicalExpr,
    agg_fns: Vec<Box<dyn AggregateFunction>>,
    window_assigner: Box<dyn WindowAssigner>,
    emit_strategy: EmitStrategy,
    // (serialized_key, window_id) -> accumulator
    state: HashMap<(String, WindowId), WindowAccumulator>,
}

impl AggregateOperator {
    pub fn new(
        id: impl Into<OperatorId>,
        key_exprs: Vec<PhysicalExpr>,
        value_expr: PhysicalExpr,
        agg_fns: Vec<Box<dyn AggregateFunction>>,
        window_assigner: Box<dyn WindowAssigner>,
        emit_strategy: EmitStrategy,
    ) -> Self {
        Self {
            id: id.into(),
            key_exprs,
            value_expr,
            agg_fns,
            window_assigner,
            emit_strategy,
            state: HashMap::new(),
        }
    }

    fn extract_key(&self, row: &Row) -> Result<String> {
        let key_vals: Vec<Value> = self
            .key_exprs
            .iter()
            .map(|e| e.evaluate(row))
            .collect::<Result<_>>()?;
        Ok(key_vals
            .iter()
            .map(|v| format!("{}", v))
            .collect::<Vec<_>>()
            .join("|"))
    }
}

fn build_result_row(
    agg_fns: &[Box<dyn AggregateFunction>],
    key: &str,
    window_id: &WindowId,
    acc: &WindowAccumulator,
) -> Row {
    let mut values = vec![
        Value::String(key.to_string()),
        Value::String(window_id.clone()),
    ];
    for (i, agg_fn) in agg_fns.iter().enumerate() {
        values.push(agg_fn.get_result(acc.accumulators[i].as_ref()));
    }
    Row::new(values)
}

impl Operator for AggregateOperator {
    fn id(&self) -> &OperatorId {
        &self.id
    }

    fn process(&mut self, event: StreamEvent) -> Result<Vec<StreamEvent>> {
        match event {
            StreamEvent::Data { row, timestamp } => {
                let key = self.extract_key(&row)?;
                let value = self.value_expr.evaluate(&row)?;
                let window_ids = self.window_assigner.assign_windows(timestamp);

                let mut output = Vec::new();

                for window_id in window_ids {
                    let compound_key = (key.clone(), window_id.clone());

                    // Ensure accumulator exists
                    if !self.state.contains_key(&compound_key) {
                        let accumulators = self
                            .agg_fns
                            .iter()
                            .map(|f| f.create_accumulator())
                            .collect();
                        let trigger = self.window_assigner.default_trigger();
                        self.state.insert(
                            compound_key.clone(),
                            WindowAccumulator {
                                accumulators,
                                trigger,
                            },
                        );
                    }

                    let acc = self.state.get_mut(&compound_key).unwrap();

                    for (i, agg_fn) in self.agg_fns.iter().enumerate() {
                        agg_fn.add(acc.accumulators[i].as_mut(), &value);
                    }

                    let trigger_result = acc.trigger.on_element(timestamp);

                    match self.emit_strategy {
                        EmitStrategy::OnEveryElement => {
                            let result_row =
                                build_result_row(&self.agg_fns, &key, &compound_key.1, acc);
                            output.push(StreamEvent::data(result_row, timestamp));
                        }
                        EmitStrategy::OnWindowClose => {
                            if trigger_result == TriggerResult::Fire
                                || trigger_result == TriggerResult::FireAndPurge
                            {
                                let result_row =
                                    build_result_row(&self.agg_fns, &key, &compound_key.1, acc);
                                output.push(StreamEvent::data(result_row, timestamp));
                            }
                            if trigger_result == TriggerResult::FireAndPurge
                                || trigger_result == TriggerResult::Purge
                            {
                                for acc_state in &mut acc.accumulators {
                                    acc_state.reset();
                                }
                            }
                        }
                    }
                }

                Ok(output)
            }

            StreamEvent::Watermark(ref wm) => {
                let mut output = Vec::new();

                // Check all windows for trigger firing on watermark
                let keys: Vec<(String, WindowId)> = self.state.keys().cloned().collect();
                for compound_key in &keys {
                    let acc = self.state.get_mut(compound_key).unwrap();
                    let trigger_result = acc.trigger.on_event_time(wm.timestamp);

                    if trigger_result == TriggerResult::Fire
                        || trigger_result == TriggerResult::FireAndPurge
                    {
                        let result_row = build_result_row(
                            &self.agg_fns,
                            &compound_key.0,
                            &compound_key.1,
                            acc,
                        );
                        output.push(StreamEvent::data(result_row, wm.timestamp));
                    }
                    if trigger_result == TriggerResult::FireAndPurge
                        || trigger_result == TriggerResult::Purge
                    {
                        for acc_state in &mut acc.accumulators {
                            acc_state.reset();
                        }
                    }
                }

                // Forward the watermark
                output.push(event);
                Ok(output)
            }

            StreamEvent::Checkpoint(_) => Ok(vec![event]),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregate_fn::{
        AvgAggregate, CountAggregate, MaxAggregate, MinAggregate, SumAggregate,
    };
    use stormflow_core::types::Value;
    use stormflow_window::tumbling::TumblingWindowAssigner;

    fn make_data(values: Vec<Value>, ts: i64) -> StreamEvent {
        StreamEvent::data(Row::new(values), ts)
    }

    fn simple_agg_op(emit: EmitStrategy) -> AggregateOperator {
        AggregateOperator::new(
            "agg1",
            vec![PhysicalExpr::Column(0)], // key = col0
            PhysicalExpr::Column(1),       // value = col1
            vec![Box::new(CountAggregate)],
            Box::new(TumblingWindowAssigner::new(1000)),
            emit,
        )
    }

    #[test]
    fn test_aggregate_emit_on_every_element() {
        let mut op = simple_agg_op(EmitStrategy::OnEveryElement);
        let e1 = make_data(vec![Value::String("k1".into()), Value::Int(10)], 100);
        let r1 = op.process(e1).unwrap();
        assert_eq!(r1.len(), 1);
        if let StreamEvent::Data { row, .. } = &r1[0] {
            assert_eq!(row.get(2).unwrap().clone(), Value::BigInt(1));
        }
    }

    #[test]
    fn test_aggregate_accumulates() {
        let mut op = simple_agg_op(EmitStrategy::OnEveryElement);
        let e1 = make_data(vec![Value::String("k1".into()), Value::Int(10)], 100);
        let e2 = make_data(vec![Value::String("k1".into()), Value::Int(20)], 200);
        op.process(e1).unwrap();
        let r2 = op.process(e2).unwrap();
        if let StreamEvent::Data { row, .. } = &r2[0] {
            assert_eq!(row.get(2).unwrap().clone(), Value::BigInt(2));
        }
    }

    #[test]
    fn test_aggregate_separate_keys() {
        let mut op = simple_agg_op(EmitStrategy::OnEveryElement);
        let e1 = make_data(vec![Value::String("k1".into()), Value::Int(10)], 100);
        let e2 = make_data(vec![Value::String("k2".into()), Value::Int(20)], 200);
        op.process(e1).unwrap();
        let r2 = op.process(e2).unwrap();
        if let StreamEvent::Data { row, .. } = &r2[0] {
            assert_eq!(row.get(2).unwrap().clone(), Value::BigInt(1));
        }
    }

    #[test]
    fn test_aggregate_separate_windows() {
        let mut op = simple_agg_op(EmitStrategy::OnEveryElement);
        let e1 = make_data(vec![Value::String("k1".into()), Value::Int(10)], 100);
        let e2 = make_data(vec![Value::String("k1".into()), Value::Int(20)], 1100);
        op.process(e1).unwrap();
        let r2 = op.process(e2).unwrap();
        if let StreamEvent::Data { row, .. } = &r2[0] {
            assert_eq!(row.get(2).unwrap().clone(), Value::BigInt(1));
        }
    }

    #[test]
    fn test_aggregate_on_window_close_no_emit_before_fire() {
        let mut op = simple_agg_op(EmitStrategy::OnWindowClose);
        let e1 = make_data(vec![Value::String("k1".into()), Value::Int(10)], 100);
        let r1 = op.process(e1).unwrap();
        assert!(r1.is_empty());
    }

    #[test]
    fn test_aggregate_watermark_triggers_fire() {
        let mut op = simple_agg_op(EmitStrategy::OnWindowClose);
        let e1 = make_data(vec![Value::String("k1".into()), Value::Int(10)], 100);
        let e2 = make_data(vec![Value::String("k1".into()), Value::Int(20)], 200);
        op.process(e1).unwrap();
        op.process(e2).unwrap();

        let wm = StreamEvent::watermark(1000);
        let result = op.process(wm).unwrap();
        let data_events: Vec<_> = result.iter().filter(|e| e.is_data()).collect();
        assert!(!data_events.is_empty());
    }

    #[test]
    fn test_aggregate_checkpoint_passthrough() {
        let mut op = simple_agg_op(EmitStrategy::OnWindowClose);
        let event = StreamEvent::checkpoint(1, 5000);
        let result = op.process(event).unwrap();
        assert_eq!(result.len(), 1);
        assert!(result[0].is_checkpoint());
    }

    #[test]
    fn test_aggregate_sum() {
        let mut op = AggregateOperator::new(
            "agg_sum",
            vec![PhysicalExpr::Column(0)],
            PhysicalExpr::Column(1),
            vec![Box::new(SumAggregate)],
            Box::new(TumblingWindowAssigner::new(1000)),
            EmitStrategy::OnEveryElement,
        );
        let e1 = make_data(vec![Value::String("k1".into()), Value::Int(10)], 100);
        let e2 = make_data(vec![Value::String("k1".into()), Value::Int(20)], 200);
        op.process(e1).unwrap();
        let r2 = op.process(e2).unwrap();
        if let StreamEvent::Data { row, .. } = &r2[0] {
            match row.get(2).unwrap() {
                Value::Double(v) => assert!((*v - 30.0).abs() < 1e-9),
                other => panic!("expected Double, got {:?}", other),
            }
        }
    }

    #[test]
    fn test_aggregate_avg() {
        let mut op = AggregateOperator::new(
            "agg_avg",
            vec![PhysicalExpr::Column(0)],
            PhysicalExpr::Column(1),
            vec![Box::new(AvgAggregate)],
            Box::new(TumblingWindowAssigner::new(1000)),
            EmitStrategy::OnEveryElement,
        );
        let e1 = make_data(vec![Value::String("k1".into()), Value::Int(10)], 100);
        let e2 = make_data(vec![Value::String("k1".into()), Value::Int(30)], 200);
        op.process(e1).unwrap();
        let r2 = op.process(e2).unwrap();
        if let StreamEvent::Data { row, .. } = &r2[0] {
            match row.get(2).unwrap() {
                Value::Double(v) => assert!((*v - 20.0).abs() < 1e-9),
                other => panic!("expected Double, got {:?}", other),
            }
        }
    }

    #[test]
    fn test_aggregate_min() {
        let mut op = AggregateOperator::new(
            "agg_min",
            vec![PhysicalExpr::Column(0)],
            PhysicalExpr::Column(1),
            vec![Box::new(MinAggregate)],
            Box::new(TumblingWindowAssigner::new(1000)),
            EmitStrategy::OnEveryElement,
        );
        let e1 = make_data(vec![Value::String("k1".into()), Value::Int(30)], 100);
        let e2 = make_data(vec![Value::String("k1".into()), Value::Int(10)], 200);
        op.process(e1).unwrap();
        let r2 = op.process(e2).unwrap();
        if let StreamEvent::Data { row, .. } = &r2[0] {
            match row.get(2).unwrap() {
                Value::Double(v) => assert!((*v - 10.0).abs() < 1e-9),
                other => panic!("expected Double, got {:?}", other),
            }
        }
    }

    #[test]
    fn test_aggregate_max() {
        let mut op = AggregateOperator::new(
            "agg_max",
            vec![PhysicalExpr::Column(0)],
            PhysicalExpr::Column(1),
            vec![Box::new(MaxAggregate)],
            Box::new(TumblingWindowAssigner::new(1000)),
            EmitStrategy::OnEveryElement,
        );
        let e1 = make_data(vec![Value::String("k1".into()), Value::Int(10)], 100);
        let e2 = make_data(vec![Value::String("k1".into()), Value::Int(30)], 200);
        op.process(e1).unwrap();
        let r2 = op.process(e2).unwrap();
        if let StreamEvent::Data { row, .. } = &r2[0] {
            match row.get(2).unwrap() {
                Value::Double(v) => assert!((*v - 30.0).abs() < 1e-9),
                other => panic!("expected Double, got {:?}", other),
            }
        }
    }

    #[test]
    fn test_aggregate_multiple_agg_fns() {
        let mut op = AggregateOperator::new(
            "agg_multi",
            vec![PhysicalExpr::Column(0)],
            PhysicalExpr::Column(1),
            vec![Box::new(CountAggregate), Box::new(SumAggregate)],
            Box::new(TumblingWindowAssigner::new(1000)),
            EmitStrategy::OnEveryElement,
        );
        let e1 = make_data(vec![Value::String("k1".into()), Value::Int(10)], 100);
        let e2 = make_data(vec![Value::String("k1".into()), Value::Int(20)], 200);
        op.process(e1).unwrap();
        let r2 = op.process(e2).unwrap();
        if let StreamEvent::Data { row, .. } = &r2[0] {
            assert_eq!(row.get(2).unwrap().clone(), Value::BigInt(2));
            match row.get(3).unwrap() {
                Value::Double(v) => assert!((*v - 30.0).abs() < 1e-9),
                other => panic!("expected Double, got {:?}", other),
            }
        }
    }

    #[test]
    fn test_aggregate_watermark_passthrough() {
        let mut op = simple_agg_op(EmitStrategy::OnWindowClose);
        let wm = StreamEvent::watermark(5000);
        let result = op.process(wm).unwrap();
        assert!(result.iter().any(|e| e.is_watermark()));
    }

    #[test]
    fn test_aggregate_id() {
        let op = simple_agg_op(EmitStrategy::OnWindowClose);
        assert_eq!(op.id(), "agg1");
    }
}
