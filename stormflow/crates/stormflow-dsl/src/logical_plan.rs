//! Logical plan representation for StormFlow queries.

use stormflow_core::{DataType, Schema};

use crate::ast::{BinaryOperator, JoinType, LiteralValue, UnaryOperator};

/// A node in the logical query plan tree.
#[derive(Debug, Clone)]
pub enum LogicalPlan {
    /// Read all rows from a named source (stream or view).
    Scan {
        source: String,
        schema: Schema,
    },
    /// Filter rows by a predicate.
    Filter {
        predicate: PlanExpr,
        input: Box<LogicalPlan>,
    },
    /// Select / compute a list of expressions.
    Project {
        exprs: Vec<(PlanExpr, String)>,
        input: Box<LogicalPlan>,
    },
    /// Group-by aggregation.
    Aggregate {
        group_by: Vec<PlanExpr>,
        aggregates: Vec<AggregateExpr>,
        input: Box<LogicalPlan>,
    },
    /// Join two inputs.
    Join {
        left: Box<LogicalPlan>,
        right: Box<LogicalPlan>,
        join_type: JoinType,
        on: PlanExpr,
    },
    /// Union of two inputs with compatible schemas.
    Union {
        left: Box<LogicalPlan>,
        right: Box<LogicalPlan>,
    },
    /// Write output to a named sink.
    Sink {
        name: String,
        input: Box<LogicalPlan>,
    },
}

/// An aggregate function call in the plan.
#[derive(Debug, Clone, PartialEq)]
pub struct AggregateExpr {
    pub func: String,
    pub arg: Box<PlanExpr>,
    pub distinct: bool,
    pub alias: String,
    pub return_type: DataType,
}

/// An expression within a logical plan (resolved, typed).
#[derive(Debug, Clone, PartialEq)]
pub enum PlanExpr {
    Column {
        name: String,
        data_type: DataType,
    },
    Literal {
        value: LiteralValue,
        data_type: DataType,
    },
    BinaryOp {
        left: Box<PlanExpr>,
        op: BinaryOperator,
        right: Box<PlanExpr>,
        data_type: DataType,
    },
    UnaryOp {
        op: UnaryOperator,
        operand: Box<PlanExpr>,
        data_type: DataType,
    },
    FunctionCall {
        name: String,
        args: Vec<PlanExpr>,
        data_type: DataType,
    },
    Cast {
        expr: Box<PlanExpr>,
        target: DataType,
    },
    IsNull {
        expr: Box<PlanExpr>,
        negated: bool,
    },
    Between {
        expr: Box<PlanExpr>,
        low: Box<PlanExpr>,
        high: Box<PlanExpr>,
        negated: bool,
    },
    Like {
        expr: Box<PlanExpr>,
        pattern: Box<PlanExpr>,
        negated: bool,
    },
    InList {
        expr: Box<PlanExpr>,
        list: Vec<PlanExpr>,
        negated: bool,
    },
    Aggregate(Box<AggregateExpr>),
    /// Wildcard — only valid transiently; the planner expands it.
    Wildcard,
}

impl PlanExpr {
    /// Return the DataType produced by this expression.
    pub fn data_type(&self) -> DataType {
        match self {
            PlanExpr::Column { data_type, .. } => data_type.clone(),
            PlanExpr::Literal { data_type, .. } => data_type.clone(),
            PlanExpr::BinaryOp { data_type, .. } => data_type.clone(),
            PlanExpr::UnaryOp { data_type, .. } => data_type.clone(),
            PlanExpr::FunctionCall { data_type, .. } => data_type.clone(),
            PlanExpr::Cast { target, .. } => target.clone(),
            PlanExpr::IsNull { .. } => DataType::Boolean,
            PlanExpr::Between { .. } => DataType::Boolean,
            PlanExpr::Like { .. } => DataType::Boolean,
            PlanExpr::InList { .. } => DataType::Boolean,
            PlanExpr::Aggregate(agg) => agg.as_ref().return_type.clone(),
            PlanExpr::Wildcard => DataType::Null,
        }
    }

    /// Collect all column names referenced by this expression.
    pub fn referenced_columns(&self) -> Vec<String> {
        let mut cols = Vec::new();
        self.collect_columns(&mut cols);
        cols
    }

    fn collect_columns(&self, out: &mut Vec<String>) {
        match self {
            PlanExpr::Column { name, .. } => out.push(name.clone()),
            PlanExpr::BinaryOp { left, right, .. } => {
                left.collect_columns(out);
                right.collect_columns(out);
            }
            PlanExpr::UnaryOp { operand, .. } => operand.collect_columns(out),
            PlanExpr::FunctionCall { args, .. } => {
                for a in args {
                    a.collect_columns(out);
                }
            }
            PlanExpr::Cast { expr, .. } => expr.collect_columns(out),
            PlanExpr::IsNull { expr, .. } => expr.collect_columns(out),
            PlanExpr::Between { expr, low, high, .. } => {
                expr.collect_columns(out);
                low.collect_columns(out);
                high.collect_columns(out);
            }
            PlanExpr::Like { expr, pattern, .. } => {
                expr.collect_columns(out);
                pattern.collect_columns(out);
            }
            PlanExpr::InList { expr, list, .. } => {
                expr.collect_columns(out);
                for l in list {
                    l.collect_columns(out);
                }
            }
            PlanExpr::Aggregate(agg) => agg.arg.as_ref().collect_columns(out),
            PlanExpr::Literal { .. } | PlanExpr::Wildcard => {}
        }
    }
}

impl LogicalPlan {
    /// Return the output schema of this plan node.
    pub fn schema(&self) -> Schema {
        match self {
            LogicalPlan::Scan { schema, .. } => schema.clone(),
            LogicalPlan::Filter { input, .. } => input.schema(),
            LogicalPlan::Project { exprs, .. } => Schema::new(
                exprs
                    .iter()
                    .map(|(e, alias)| (alias.clone(), e.data_type()))
                    .collect(),
            ),
            LogicalPlan::Aggregate {
                group_by,
                aggregates,
                ..
            } => {
                let mut fields: Vec<(String, DataType)> = group_by
                    .iter()
                    .map(|e| {
                        let name = match e {
                            PlanExpr::Column { name, .. } => name.clone(),
                            _ => format!("{:?}", e),
                        };
                        (name, e.data_type())
                    })
                    .collect();
                for agg in aggregates {
                    fields.push((agg.alias.clone(), agg.return_type.clone()));
                }
                Schema::new(fields)
            }
            LogicalPlan::Join {
                left,
                right,
                ..
            } => left.schema().merge(&right.schema()),
            LogicalPlan::Union { left, .. } => left.schema(),
            LogicalPlan::Sink { input, .. } => input.schema(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn int_col(name: &str) -> PlanExpr {
        PlanExpr::Column {
            name: name.to_string(),
            data_type: DataType::Int,
        }
    }

    #[test]
    fn test_plan_expr_data_type() {
        assert_eq!(int_col("x").data_type(), DataType::Int);
        assert_eq!(
            PlanExpr::Literal {
                value: LiteralValue::Bool(true),
                data_type: DataType::Boolean
            }
            .data_type(),
            DataType::Boolean
        );
    }

    #[test]
    fn test_referenced_columns() {
        let expr = PlanExpr::BinaryOp {
            left: Box::new(int_col("a")),
            op: BinaryOperator::Add,
            right: Box::new(int_col("b")),
            data_type: DataType::Int,
        };
        let cols = expr.referenced_columns();
        assert_eq!(cols, vec!["a".to_string(), "b".to_string()]);
    }

    #[test]
    fn test_scan_schema() {
        let plan = LogicalPlan::Scan {
            source: "t".into(),
            schema: Schema::new(vec![("x".into(), DataType::Int)]),
        };
        assert_eq!(plan.schema().len(), 1);
    }

    #[test]
    fn test_filter_preserves_schema() {
        let scan = LogicalPlan::Scan {
            source: "t".into(),
            schema: Schema::new(vec![("x".into(), DataType::Int)]),
        };
        let filter = LogicalPlan::Filter {
            predicate: PlanExpr::Literal {
                value: LiteralValue::Bool(true),
                data_type: DataType::Boolean,
            },
            input: Box::new(scan),
        };
        assert_eq!(filter.schema().len(), 1);
    }

    #[test]
    fn test_project_schema() {
        let scan = LogicalPlan::Scan {
            source: "t".into(),
            schema: Schema::new(vec![
                ("x".into(), DataType::Int),
                ("y".into(), DataType::String),
            ]),
        };
        let proj = LogicalPlan::Project {
            exprs: vec![(int_col("x"), "x".into())],
            input: Box::new(scan),
        };
        assert_eq!(proj.schema().len(), 1);
        assert_eq!(proj.schema().field(0).unwrap().0, "x");
    }

    #[test]
    fn test_join_schema_merges() {
        let left = LogicalPlan::Scan {
            source: "a".into(),
            schema: Schema::new(vec![("x".into(), DataType::Int)]),
        };
        let right = LogicalPlan::Scan {
            source: "b".into(),
            schema: Schema::new(vec![("y".into(), DataType::String)]),
        };
        let join = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            join_type: JoinType::Inner,
            on: PlanExpr::Literal {
                value: LiteralValue::Bool(true),
                data_type: DataType::Boolean,
            },
        };
        assert_eq!(join.schema().len(), 2);
    }
}
