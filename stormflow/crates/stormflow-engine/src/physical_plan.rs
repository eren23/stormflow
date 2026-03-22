use std::collections::HashMap;

use stormflow_core::error::{Result, StormFlowError};
use stormflow_core::sink::Sink;
use stormflow_core::source::Source;
use stormflow_core::types::Value;
use stormflow_core::Schema;
use stormflow_dsl::ast::{BinaryOperator, LiteralValue, UnaryOperator};
use stormflow_dsl::logical_plan::{LogicalPlan, PlanExpr};

use crate::dag::ExecutionDag;
use crate::expression::{BinaryOpKind, PhysicalExpr, UnaryOpKind};
use crate::operators::filter::FilterOperator;
use crate::operators::project::ProjectOperator;

/// Factory function that produces a boxed Source given a source name.
pub type SourceFactory = Box<dyn Fn(&str) -> Result<Box<dyn Source>>>;

/// Factory function that produces a boxed Sink given a sink name.
pub type SinkFactory = Box<dyn Fn(&str) -> Result<Box<dyn Sink>>>;

/// Converts a `LogicalPlan` tree into an `ExecutionDag` by instantiating
/// concrete operators, sources, and sinks.
pub struct PhysicalPlanBuilder {
    sources: HashMap<String, SourceFactory>,
    sinks: HashMap<String, SinkFactory>,
    operator_counter: usize,
}

impl PhysicalPlanBuilder {
    pub fn new() -> Self {
        Self {
            sources: HashMap::new(),
            sinks: HashMap::new(),
            operator_counter: 0,
        }
    }

    pub fn register_source(&mut self, name: impl Into<String>, factory: SourceFactory) {
        self.sources.insert(name.into(), factory);
    }

    pub fn register_sink(&mut self, name: impl Into<String>, factory: SinkFactory) {
        self.sinks.insert(name.into(), factory);
    }

    fn next_op_id(&mut self, prefix: &str) -> String {
        self.operator_counter += 1;
        format!("{}_{}", prefix, self.operator_counter)
    }

    /// Build an `ExecutionDag` from a logical plan.
    pub fn build(&mut self, plan: &LogicalPlan) -> Result<ExecutionDag> {
        let mut dag = ExecutionDag::new();
        self.build_recursive(plan, &mut dag)?;
        dag.validate()
            .map_err(|e| StormFlowError::InternalError(e))?;
        Ok(dag)
    }

    fn build_recursive(&mut self, plan: &LogicalPlan, dag: &mut ExecutionDag) -> Result<usize> {
        match plan {
            LogicalPlan::Scan { source, .. } => {
                let factory = self.sources.get(source).ok_or_else(|| {
                    StormFlowError::CatalogError(format!("Source '{}' not registered", source))
                })?;
                let src = factory(source)?;
                Ok(dag.add_source(format!("source_{}", source), src))
            }

            LogicalPlan::Filter { predicate, input } => {
                let input_id = self.build_recursive(input, dag)?;
                let schema = input.schema();
                let phys_expr = compile_plan_expr(predicate, &schema)?;
                let op_id = self.next_op_id("filter");
                let op = FilterOperator::new(op_id.clone(), phys_expr);
                let node_id = dag.add_operator(op_id, Box::new(op));
                dag.add_edge(input_id, node_id);
                Ok(node_id)
            }

            LogicalPlan::Project { exprs, input } => {
                let input_id = self.build_recursive(input, dag)?;
                let schema = input.schema();
                let phys_exprs: Vec<PhysicalExpr> = exprs
                    .iter()
                    .map(|(e, _)| compile_plan_expr(e, &schema))
                    .collect::<Result<_>>()?;
                let op_id = self.next_op_id("project");
                let op = ProjectOperator::new(op_id.clone(), phys_exprs);
                let node_id = dag.add_operator(op_id, Box::new(op));
                dag.add_edge(input_id, node_id);
                Ok(node_id)
            }

            LogicalPlan::Sink { name, input } => {
                let input_id = self.build_recursive(input, dag)?;
                let factory = self.sinks.get(name).ok_or_else(|| {
                    StormFlowError::CatalogError(format!("Sink '{}' not registered", name))
                })?;
                let sink = factory(name)?;
                let node_id = dag.add_sink(format!("sink_{}", name), sink);
                dag.add_edge(input_id, node_id);
                Ok(node_id)
            }

            LogicalPlan::Union { left, right } => {
                let left_id = self.build_recursive(left, dag)?;
                let right_id = self.build_recursive(right, dag)?;
                let op_id = self.next_op_id("union");
                let op = crate::operators::union_op::UnionOperator::new(op_id.clone());
                let node_id = dag.add_operator(op_id, Box::new(op));
                dag.add_edge(left_id, node_id);
                dag.add_edge(right_id, node_id);
                Ok(node_id)
            }

            _ => Err(StormFlowError::InternalError(format!(
                "Unsupported logical plan node for physical planning: {:?}",
                std::mem::discriminant(plan)
            ))),
        }
    }
}

impl Default for PhysicalPlanBuilder {
    fn default() -> Self {
        Self::new()
    }
}

/// Compile a logical `PlanExpr` into a physical `PhysicalExpr`.
pub fn compile_plan_expr(expr: &PlanExpr, schema: &Schema) -> Result<PhysicalExpr> {
    match expr {
        PlanExpr::Column { name, .. } => {
            let idx = schema.index_of(name).ok_or_else(|| {
                StormFlowError::TypeError(format!("Column '{}' not found in schema", name))
            })?;
            Ok(PhysicalExpr::Column(idx))
        }

        PlanExpr::Literal { value, .. } => Ok(PhysicalExpr::Literal(literal_to_value(value))),

        PlanExpr::BinaryOp {
            left, op, right, ..
        } => {
            let l = compile_plan_expr(left, schema)?;
            let r = compile_plan_expr(right, schema)?;
            let kind = compile_binary_op(op)?;
            Ok(PhysicalExpr::BinaryOp {
                op: kind,
                left: Box::new(l),
                right: Box::new(r),
            })
        }

        PlanExpr::UnaryOp { op, operand, .. } => {
            let inner = compile_plan_expr(operand, schema)?;
            let kind = match op {
                UnaryOperator::Not => UnaryOpKind::Not,
                UnaryOperator::Minus => UnaryOpKind::Negate,
            };
            Ok(PhysicalExpr::UnaryOp {
                op: kind,
                expr: Box::new(inner),
            })
        }

        PlanExpr::FunctionCall { name, args, .. } => {
            let phys_args: Vec<PhysicalExpr> = args
                .iter()
                .map(|a| compile_plan_expr(a, schema))
                .collect::<Result<_>>()?;
            Ok(PhysicalExpr::FunctionCall {
                name: name.clone(),
                args: phys_args,
            })
        }

        PlanExpr::Cast { expr, target } => {
            let inner = compile_plan_expr(expr, schema)?;
            Ok(PhysicalExpr::Cast {
                expr: Box::new(inner),
                target: target.clone(),
            })
        }

        PlanExpr::IsNull { expr, negated } => {
            let inner = compile_plan_expr(expr, schema)?;
            Ok(PhysicalExpr::IsNull {
                expr: Box::new(inner),
                negated: *negated,
            })
        }

        PlanExpr::Wildcard => Err(StormFlowError::InternalError(
            "Wildcard should have been expanded before physical planning".into(),
        )),

        _ => Err(StormFlowError::InternalError(format!(
            "Unsupported plan expression for physical compilation: {:?}",
            std::mem::discriminant(expr)
        ))),
    }
}

fn compile_binary_op(op: &BinaryOperator) -> Result<BinaryOpKind> {
    match op {
        BinaryOperator::Add => Ok(BinaryOpKind::Add),
        BinaryOperator::Sub => Ok(BinaryOpKind::Sub),
        BinaryOperator::Mul => Ok(BinaryOpKind::Mul),
        BinaryOperator::Div => Ok(BinaryOpKind::Div),
        BinaryOperator::Mod => Ok(BinaryOpKind::Mod),
        BinaryOperator::Eq => Ok(BinaryOpKind::Eq),
        BinaryOperator::Neq => Ok(BinaryOpKind::Ne),
        BinaryOperator::Lt => Ok(BinaryOpKind::Lt),
        BinaryOperator::Gt => Ok(BinaryOpKind::Gt),
        BinaryOperator::LtEq => Ok(BinaryOpKind::Le),
        BinaryOperator::GtEq => Ok(BinaryOpKind::Ge),
        BinaryOperator::And => Ok(BinaryOpKind::And),
        BinaryOperator::Or => Ok(BinaryOpKind::Or),
        BinaryOperator::Concat => Err(StormFlowError::InternalError(
            "Concat operator not yet supported in physical plan".into(),
        )),
    }
}

fn literal_to_value(lit: &LiteralValue) -> Value {
    match lit {
        LiteralValue::Int(n) => Value::Int(*n as i32),
        LiteralValue::Float(f) => Value::Double(*f),
        LiteralValue::String(s) => Value::String(s.clone()),
        LiteralValue::Bool(b) => Value::Boolean(*b),
        LiteralValue::Null => Value::Null,
        LiteralValue::Duration(s) => Value::String(s.clone()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use stormflow_core::event::StreamEvent;
    use stormflow_core::DataType;
    use stormflow_dsl::ast::LiteralValue;
    use stormflow_dsl::logical_plan::LogicalPlan;

    // -- Stub Source/Sink for testing ----------------------------------------

    struct StubSource {
        events: Vec<StreamEvent>,
        pos: usize,
    }
    impl StubSource {
        fn new(events: Vec<StreamEvent>) -> Self {
            Self { events, pos: 0 }
        }
    }
    impl stormflow_core::source::Source for StubSource {
        fn open(&mut self) -> Result<()> {
            Ok(())
        }
        fn next(&mut self) -> Result<Option<StreamEvent>> {
            if self.pos < self.events.len() {
                let e = self.events[self.pos].clone();
                self.pos += 1;
                Ok(Some(e))
            } else {
                Ok(None)
            }
        }
        fn close(&mut self) -> Result<()> {
            Ok(())
        }
    }

    struct StubSink {
        collected: Vec<StreamEvent>,
    }
    impl StubSink {
        fn new() -> Self {
            Self {
                collected: Vec::new(),
            }
        }
    }
    impl stormflow_core::sink::Sink for StubSink {
        fn open(&mut self) -> Result<()> {
            Ok(())
        }
        fn write(&mut self, event: StreamEvent) -> Result<()> {
            self.collected.push(event);
            Ok(())
        }
        fn close(&mut self) -> Result<()> {
            Ok(())
        }
    }

    fn stub_source_factory() -> SourceFactory {
        Box::new(|_name: &str| Ok(Box::new(StubSource::new(vec![])) as Box<dyn stormflow_core::source::Source>))
    }

    fn stub_sink_factory() -> SinkFactory {
        Box::new(|_name: &str| Ok(Box::new(StubSink::new()) as Box<dyn stormflow_core::sink::Sink>))
    }

    // -- Tests ---------------------------------------------------------------

    #[test]
    fn test_build_scan_only() {
        let mut builder = PhysicalPlanBuilder::new();
        builder.register_source("input", stub_source_factory());

        let plan = LogicalPlan::Scan {
            source: "input".into(),
            schema: Schema::new(vec![("x".into(), DataType::Int)]),
        };
        let dag = builder.build(&plan).unwrap();
        assert_eq!(dag.node_count(), 1);
        assert_eq!(dag.source_indices.len(), 1);
    }

    #[test]
    fn test_build_scan_filter_sink() {
        let mut builder = PhysicalPlanBuilder::new();
        builder.register_source("input", stub_source_factory());
        builder.register_sink("output", stub_sink_factory());

        let scan = LogicalPlan::Scan {
            source: "input".into(),
            schema: Schema::new(vec![("x".into(), DataType::Int)]),
        };
        let filter = LogicalPlan::Filter {
            predicate: PlanExpr::BinaryOp {
                left: Box::new(PlanExpr::Column {
                    name: "x".into(),
                    data_type: DataType::Int,
                }),
                op: BinaryOperator::Gt,
                right: Box::new(PlanExpr::Literal {
                    value: LiteralValue::Int(5),
                    data_type: DataType::Int,
                }),
                data_type: DataType::Boolean,
            },
            input: Box::new(scan),
        };
        let sink = LogicalPlan::Sink {
            name: "output".into(),
            input: Box::new(filter),
        };

        let dag = builder.build(&sink).unwrap();
        // source + filter + sink = 3 nodes, 2 edges
        assert_eq!(dag.node_count(), 3);
        assert_eq!(dag.edge_count(), 2);
    }

    #[test]
    fn test_build_project() {
        let mut builder = PhysicalPlanBuilder::new();
        builder.register_source("input", stub_source_factory());

        let scan = LogicalPlan::Scan {
            source: "input".into(),
            schema: Schema::new(vec![
                ("x".into(), DataType::Int),
                ("y".into(), DataType::String),
            ]),
        };
        let project = LogicalPlan::Project {
            exprs: vec![(
                PlanExpr::Column {
                    name: "x".into(),
                    data_type: DataType::Int,
                },
                "x".into(),
            )],
            input: Box::new(scan),
        };

        let dag = builder.build(&project).unwrap();
        assert_eq!(dag.node_count(), 2); // source + project
        assert_eq!(dag.edge_count(), 1);
    }

    #[test]
    fn test_build_union() {
        let mut builder = PhysicalPlanBuilder::new();
        builder.register_source("left", stub_source_factory());
        builder.register_source("right", stub_source_factory());

        let left = LogicalPlan::Scan {
            source: "left".into(),
            schema: Schema::new(vec![("x".into(), DataType::Int)]),
        };
        let right = LogicalPlan::Scan {
            source: "right".into(),
            schema: Schema::new(vec![("x".into(), DataType::Int)]),
        };
        let union = LogicalPlan::Union {
            left: Box::new(left),
            right: Box::new(right),
        };

        let dag = builder.build(&union).unwrap();
        // 2 sources + 1 union = 3 nodes, 2 edges
        assert_eq!(dag.node_count(), 3);
        assert_eq!(dag.edge_count(), 2);
    }

    #[test]
    fn test_build_missing_source_errors() {
        let mut builder = PhysicalPlanBuilder::new();
        let plan = LogicalPlan::Scan {
            source: "nonexistent".into(),
            schema: Schema::new(vec![]),
        };
        assert!(builder.build(&plan).is_err());
    }

    #[test]
    fn test_build_missing_sink_errors() {
        let mut builder = PhysicalPlanBuilder::new();
        builder.register_source("input", stub_source_factory());

        let scan = LogicalPlan::Scan {
            source: "input".into(),
            schema: Schema::new(vec![("x".into(), DataType::Int)]),
        };
        let sink = LogicalPlan::Sink {
            name: "nonexistent".into(),
            input: Box::new(scan),
        };
        assert!(builder.build(&sink).is_err());
    }

    #[test]
    fn test_compile_column_expr() {
        let schema = Schema::new(vec![
            ("a".into(), DataType::Int),
            ("b".into(), DataType::String),
        ]);
        let expr = PlanExpr::Column {
            name: "b".into(),
            data_type: DataType::String,
        };
        let phys = compile_plan_expr(&expr, &schema).unwrap();
        assert!(matches!(phys, PhysicalExpr::Column(1)));
    }

    #[test]
    fn test_compile_literal_expr() {
        let schema = Schema::new(vec![]);
        let expr = PlanExpr::Literal {
            value: LiteralValue::Int(42),
            data_type: DataType::Int,
        };
        let phys = compile_plan_expr(&expr, &schema).unwrap();
        assert!(matches!(phys, PhysicalExpr::Literal(Value::Int(42))));
    }

    #[test]
    fn test_compile_binary_op_expr() {
        let schema = Schema::new(vec![("x".into(), DataType::Int)]);
        let expr = PlanExpr::BinaryOp {
            left: Box::new(PlanExpr::Column {
                name: "x".into(),
                data_type: DataType::Int,
            }),
            op: BinaryOperator::Add,
            right: Box::new(PlanExpr::Literal {
                value: LiteralValue::Int(1),
                data_type: DataType::Int,
            }),
            data_type: DataType::Int,
        };
        let phys = compile_plan_expr(&expr, &schema).unwrap();
        assert!(matches!(phys, PhysicalExpr::BinaryOp { .. }));
    }

    #[test]
    fn test_compile_unknown_column_errors() {
        let schema = Schema::new(vec![("a".into(), DataType::Int)]);
        let expr = PlanExpr::Column {
            name: "z".into(),
            data_type: DataType::Int,
        };
        assert!(compile_plan_expr(&expr, &schema).is_err());
    }
}
