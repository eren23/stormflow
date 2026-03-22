//! Logical plan optimizer implementing four transformation rules:
//!
//! 1. **Predicate pushdown** – push Filter nodes below Project and into Join.
//! 2. **Constant folding** – evaluate constant expressions at plan time.
//! 3. **Redundant projection elimination** – remove projections that pass
//!    through all columns unchanged.
//! 4. **Filter merging** – combine consecutive Filter nodes with AND.

use stormflow_core::DataType;

use crate::ast::{BinaryOperator, LiteralValue, UnaryOperator};
use crate::logical_plan::*;

/// Optimizer applies a fixed set of rules to a [`LogicalPlan`].
pub struct Optimizer;

impl Optimizer {
    /// Run all optimization rules in order, returning the optimized plan.
    pub fn optimize(plan: LogicalPlan) -> LogicalPlan {
        let plan = Self::predicate_pushdown(plan);
        let plan = Self::constant_fold_plan(plan);
        let plan = Self::eliminate_redundant_projections(plan);
        Self::merge_filters(plan)
    }

    // -----------------------------------------------------------------------
    // Rule 1: Predicate Pushdown
    // -----------------------------------------------------------------------

    fn predicate_pushdown(plan: LogicalPlan) -> LogicalPlan {
        match plan {
            LogicalPlan::Filter {
                predicate,
                input,
            } => {
                let input = Self::predicate_pushdown(*input);
                match input {
                    // Push filter below Project
                    LogicalPlan::Project { exprs, input: proj_input } => {
                        let pushed = LogicalPlan::Filter {
                            predicate,
                            input: proj_input,
                        };
                        LogicalPlan::Project {
                            exprs,
                            input: Box::new(Self::predicate_pushdown(pushed)),
                        }
                    }
                    // Push filter into Join — push predicate that references
                    // only one side into that side.
                    LogicalPlan::Join {
                        left,
                        right,
                        join_type,
                        on,
                    } => {
                        let left_cols: Vec<String> = left
                            .schema()
                            .fields()
                            .iter()
                            .map(|(n, _)| n.clone())
                            .collect();
                        let right_cols: Vec<String> = right
                            .schema()
                            .fields()
                            .iter()
                            .map(|(n, _)| n.clone())
                            .collect();
                        let pred_cols = predicate.referenced_columns();

                        let all_left = pred_cols.iter().all(|c| left_cols.contains(c));
                        let all_right = pred_cols.iter().all(|c| right_cols.contains(c));

                        if all_left && !pred_cols.is_empty() {
                            LogicalPlan::Join {
                                left: Box::new(LogicalPlan::Filter {
                                    predicate,
                                    input: left,
                                }),
                                right,
                                join_type,
                                on,
                            }
                        } else if all_right && !pred_cols.is_empty() {
                            LogicalPlan::Join {
                                left,
                                right: Box::new(LogicalPlan::Filter {
                                    predicate,
                                    input: right,
                                }),
                                join_type,
                                on,
                            }
                        } else {
                            LogicalPlan::Filter {
                                predicate,
                                input: Box::new(LogicalPlan::Join {
                                    left,
                                    right,
                                    join_type,
                                    on,
                                }),
                            }
                        }
                    }
                    other => LogicalPlan::Filter {
                        predicate,
                        input: Box::new(other),
                    },
                }
            }
            // Recurse into all plan nodes
            LogicalPlan::Project { exprs, input } => LogicalPlan::Project {
                exprs,
                input: Box::new(Self::predicate_pushdown(*input)),
            },
            LogicalPlan::Aggregate {
                group_by,
                aggregates,
                input,
            } => LogicalPlan::Aggregate {
                group_by,
                aggregates,
                input: Box::new(Self::predicate_pushdown(*input)),
            },
            LogicalPlan::Join {
                left,
                right,
                join_type,
                on,
            } => LogicalPlan::Join {
                left: Box::new(Self::predicate_pushdown(*left)),
                right: Box::new(Self::predicate_pushdown(*right)),
                join_type,
                on,
            },
            LogicalPlan::Union { left, right } => LogicalPlan::Union {
                left: Box::new(Self::predicate_pushdown(*left)),
                right: Box::new(Self::predicate_pushdown(*right)),
            },
            LogicalPlan::Sink { name, input } => LogicalPlan::Sink {
                name,
                input: Box::new(Self::predicate_pushdown(*input)),
            },
            other => other,
        }
    }

    // -----------------------------------------------------------------------
    // Rule 2: Constant Folding
    // -----------------------------------------------------------------------

    fn constant_fold_plan(plan: LogicalPlan) -> LogicalPlan {
        match plan {
            LogicalPlan::Filter { predicate, input } => {
                let folded = Self::constant_fold_expr(predicate);
                let input = Box::new(Self::constant_fold_plan(*input));
                // If predicate folded to TRUE, eliminate the filter
                if let PlanExpr::Literal {
                    value: LiteralValue::Bool(true),
                    ..
                } = &folded
                {
                    return *input;
                }
                LogicalPlan::Filter {
                    predicate: folded,
                    input,
                }
            }
            LogicalPlan::Project { exprs, input } => LogicalPlan::Project {
                exprs: exprs
                    .into_iter()
                    .map(|(e, alias)| (Self::constant_fold_expr(e), alias))
                    .collect(),
                input: Box::new(Self::constant_fold_plan(*input)),
            },
            LogicalPlan::Aggregate {
                group_by,
                aggregates,
                input,
            } => LogicalPlan::Aggregate {
                group_by: group_by
                    .into_iter()
                    .map(Self::constant_fold_expr)
                    .collect(),
                aggregates,
                input: Box::new(Self::constant_fold_plan(*input)),
            },
            LogicalPlan::Join {
                left,
                right,
                join_type,
                on,
            } => LogicalPlan::Join {
                left: Box::new(Self::constant_fold_plan(*left)),
                right: Box::new(Self::constant_fold_plan(*right)),
                join_type,
                on: Self::constant_fold_expr(on),
            },
            LogicalPlan::Union { left, right } => LogicalPlan::Union {
                left: Box::new(Self::constant_fold_plan(*left)),
                right: Box::new(Self::constant_fold_plan(*right)),
            },
            LogicalPlan::Sink { name, input } => LogicalPlan::Sink {
                name,
                input: Box::new(Self::constant_fold_plan(*input)),
            },
            other => other,
        }
    }

    fn constant_fold_expr(expr: PlanExpr) -> PlanExpr {
        match expr {
            PlanExpr::BinaryOp {
                left,
                op,
                right,
                data_type,
            } => {
                let l = Self::constant_fold_expr(*left);
                let r = Self::constant_fold_expr(*right);

                // Try to evaluate if both sides are literals
                if let (
                    PlanExpr::Literal {
                        value: ref lv, ..
                    },
                    PlanExpr::Literal {
                        value: ref rv, ..
                    },
                ) = (&l, &r)
                {
                    if let Some(result) = eval_binary_literals(lv, &op, rv) {
                        let dt = literal_data_type(&result);
                        return PlanExpr::Literal {
                            value: result,
                            data_type: dt,
                        };
                    }
                }

                PlanExpr::BinaryOp {
                    left: Box::new(l),
                    op,
                    right: Box::new(r),
                    data_type,
                }
            }
            PlanExpr::UnaryOp {
                op,
                operand,
                data_type,
            } => {
                let inner = Self::constant_fold_expr(*operand);
                if let PlanExpr::Literal {
                    value: ref v, ..
                } = &inner
                {
                    if let Some(result) = eval_unary_literal(&op, v) {
                        let dt = literal_data_type(&result);
                        return PlanExpr::Literal {
                            value: result,
                            data_type: dt,
                        };
                    }
                }
                PlanExpr::UnaryOp {
                    op,
                    operand: Box::new(inner),
                    data_type,
                }
            }
            PlanExpr::Cast { expr, target } => PlanExpr::Cast {
                expr: Box::new(Self::constant_fold_expr(*expr)),
                target,
            },
            PlanExpr::IsNull { expr, negated } => PlanExpr::IsNull {
                expr: Box::new(Self::constant_fold_expr(*expr)),
                negated,
            },
            PlanExpr::Between {
                expr,
                low,
                high,
                negated,
            } => PlanExpr::Between {
                expr: Box::new(Self::constant_fold_expr(*expr)),
                low: Box::new(Self::constant_fold_expr(*low)),
                high: Box::new(Self::constant_fold_expr(*high)),
                negated,
            },
            PlanExpr::Like {
                expr,
                pattern,
                negated,
            } => PlanExpr::Like {
                expr: Box::new(Self::constant_fold_expr(*expr)),
                pattern: Box::new(Self::constant_fold_expr(*pattern)),
                negated,
            },
            PlanExpr::InList {
                expr,
                list,
                negated,
            } => PlanExpr::InList {
                expr: Box::new(Self::constant_fold_expr(*expr)),
                list: list.into_iter().map(Self::constant_fold_expr).collect(),
                negated,
            },
            other => other,
        }
    }

    // -----------------------------------------------------------------------
    // Rule 3: Redundant Projection Elimination
    // -----------------------------------------------------------------------

    fn eliminate_redundant_projections(plan: LogicalPlan) -> LogicalPlan {
        match plan {
            LogicalPlan::Project { exprs, input } => {
                let input = Box::new(Self::eliminate_redundant_projections(*input));
                let input_schema = input.schema();
                let input_fields = input_schema.fields();

                // A projection is redundant if it has the same number of columns
                // as the input and each one is a bare column reference with the same name.
                let is_redundant = exprs.len() == input_fields.len()
                    && exprs.iter().zip(input_fields.iter()).all(
                        |((expr, alias), (field_name, _))| {
                            alias == field_name
                                && matches!(
                                    expr,
                                    PlanExpr::Column { name, .. } if name == field_name
                                )
                        },
                    );

                if is_redundant {
                    *input
                } else {
                    LogicalPlan::Project { exprs, input }
                }
            }
            LogicalPlan::Filter { predicate, input } => LogicalPlan::Filter {
                predicate,
                input: Box::new(Self::eliminate_redundant_projections(*input)),
            },
            LogicalPlan::Aggregate {
                group_by,
                aggregates,
                input,
            } => LogicalPlan::Aggregate {
                group_by,
                aggregates,
                input: Box::new(Self::eliminate_redundant_projections(*input)),
            },
            LogicalPlan::Join {
                left,
                right,
                join_type,
                on,
            } => LogicalPlan::Join {
                left: Box::new(Self::eliminate_redundant_projections(*left)),
                right: Box::new(Self::eliminate_redundant_projections(*right)),
                join_type,
                on,
            },
            LogicalPlan::Union { left, right } => LogicalPlan::Union {
                left: Box::new(Self::eliminate_redundant_projections(*left)),
                right: Box::new(Self::eliminate_redundant_projections(*right)),
            },
            LogicalPlan::Sink { name, input } => LogicalPlan::Sink {
                name,
                input: Box::new(Self::eliminate_redundant_projections(*input)),
            },
            other => other,
        }
    }

    // -----------------------------------------------------------------------
    // Rule 4: Filter Merging
    // -----------------------------------------------------------------------

    fn merge_filters(plan: LogicalPlan) -> LogicalPlan {
        match plan {
            LogicalPlan::Filter {
                predicate: outer_pred,
                input,
            } => {
                let input = Self::merge_filters(*input);
                match input {
                    LogicalPlan::Filter {
                        predicate: inner_pred,
                        input: inner_input,
                    } => {
                        // Merge: Filter(A, Filter(B, X)) -> Filter(A AND B, X)
                        let merged = PlanExpr::BinaryOp {
                            left: Box::new(outer_pred),
                            op: BinaryOperator::And,
                            right: Box::new(inner_pred),
                            data_type: DataType::Boolean,
                        };
                        LogicalPlan::Filter {
                            predicate: merged,
                            input: inner_input,
                        }
                    }
                    other => LogicalPlan::Filter {
                        predicate: outer_pred,
                        input: Box::new(other),
                    },
                }
            }
            LogicalPlan::Project { exprs, input } => LogicalPlan::Project {
                exprs,
                input: Box::new(Self::merge_filters(*input)),
            },
            LogicalPlan::Aggregate {
                group_by,
                aggregates,
                input,
            } => LogicalPlan::Aggregate {
                group_by,
                aggregates,
                input: Box::new(Self::merge_filters(*input)),
            },
            LogicalPlan::Join {
                left,
                right,
                join_type,
                on,
            } => LogicalPlan::Join {
                left: Box::new(Self::merge_filters(*left)),
                right: Box::new(Self::merge_filters(*right)),
                join_type,
                on,
            },
            LogicalPlan::Union { left, right } => LogicalPlan::Union {
                left: Box::new(Self::merge_filters(*left)),
                right: Box::new(Self::merge_filters(*right)),
            },
            LogicalPlan::Sink { name, input } => LogicalPlan::Sink {
                name,
                input: Box::new(Self::merge_filters(*input)),
            },
            other => other,
        }
    }
}

// ---------------------------------------------------------------------------
// Constant-folding helpers
// ---------------------------------------------------------------------------

fn eval_binary_literals(
    left: &LiteralValue,
    op: &BinaryOperator,
    right: &LiteralValue,
) -> Option<LiteralValue> {
    match op {
        BinaryOperator::Add => eval_arith(left, right, |a, b| a + b, |a, b| a + b),
        BinaryOperator::Sub => eval_arith(left, right, |a, b| a - b, |a, b| a - b),
        BinaryOperator::Mul => eval_arith(left, right, |a, b| a * b, |a, b| a * b),
        BinaryOperator::Div => {
            // Avoid division by zero
            match right {
                LiteralValue::Int(0) => None,
                LiteralValue::Float(f) if *f == 0.0 => None,
                _ => eval_arith(left, right, |a, b| a / b, |a, b| a / b),
            }
        }
        BinaryOperator::Mod => match (left, right) {
            (LiteralValue::Int(a), LiteralValue::Int(b)) if *b != 0 => {
                Some(LiteralValue::Int(a % b))
            }
            _ => None,
        },
        BinaryOperator::Eq => eval_comparison(left, right, |ord| {
            ord == std::cmp::Ordering::Equal
        }),
        BinaryOperator::Neq => eval_comparison(left, right, |ord| {
            ord != std::cmp::Ordering::Equal
        }),
        BinaryOperator::Lt => eval_comparison(left, right, |ord| {
            ord == std::cmp::Ordering::Less
        }),
        BinaryOperator::Gt => eval_comparison(left, right, |ord| {
            ord == std::cmp::Ordering::Greater
        }),
        BinaryOperator::LtEq => eval_comparison(left, right, |ord| {
            ord == std::cmp::Ordering::Less || ord == std::cmp::Ordering::Equal
        }),
        BinaryOperator::GtEq => eval_comparison(left, right, |ord| {
            ord == std::cmp::Ordering::Greater || ord == std::cmp::Ordering::Equal
        }),
        BinaryOperator::And => match (left, right) {
            (LiteralValue::Bool(a), LiteralValue::Bool(b)) => {
                Some(LiteralValue::Bool(*a && *b))
            }
            _ => None,
        },
        BinaryOperator::Or => match (left, right) {
            (LiteralValue::Bool(a), LiteralValue::Bool(b)) => {
                Some(LiteralValue::Bool(*a || *b))
            }
            _ => None,
        },
        BinaryOperator::Concat => match (left, right) {
            (LiteralValue::String(a), LiteralValue::String(b)) => {
                Some(LiteralValue::String(format!("{}{}", a, b)))
            }
            _ => None,
        },
    }
}

fn eval_arith(
    left: &LiteralValue,
    right: &LiteralValue,
    int_op: fn(i64, i64) -> i64,
    float_op: fn(f64, f64) -> f64,
) -> Option<LiteralValue> {
    match (left, right) {
        (LiteralValue::Int(a), LiteralValue::Int(b)) => Some(LiteralValue::Int(int_op(*a, *b))),
        (LiteralValue::Float(a), LiteralValue::Float(b)) => {
            Some(LiteralValue::Float(float_op(*a, *b)))
        }
        (LiteralValue::Int(a), LiteralValue::Float(b)) => {
            Some(LiteralValue::Float(float_op(*a as f64, *b)))
        }
        (LiteralValue::Float(a), LiteralValue::Int(b)) => {
            Some(LiteralValue::Float(float_op(*a, *b as f64)))
        }
        _ => None,
    }
}

fn eval_comparison<F>(left: &LiteralValue, right: &LiteralValue, pred: F) -> Option<LiteralValue>
where
    F: FnOnce(std::cmp::Ordering) -> bool,
{
    let ordering = match (left, right) {
        (LiteralValue::Int(a), LiteralValue::Int(b)) => a.partial_cmp(b),
        (LiteralValue::Float(a), LiteralValue::Float(b)) => a.partial_cmp(b),
        (LiteralValue::Int(a), LiteralValue::Float(b)) => (*a as f64).partial_cmp(b),
        (LiteralValue::Float(a), LiteralValue::Int(b)) => a.partial_cmp(&(*b as f64)),
        (LiteralValue::String(a), LiteralValue::String(b)) => Some(a.cmp(b)),
        (LiteralValue::Bool(a), LiteralValue::Bool(b)) => a.partial_cmp(b),
        _ => None,
    };
    ordering.map(|ord| LiteralValue::Bool(pred(ord)))
}

fn eval_unary_literal(op: &UnaryOperator, val: &LiteralValue) -> Option<LiteralValue> {
    match op {
        UnaryOperator::Not => match val {
            LiteralValue::Bool(b) => Some(LiteralValue::Bool(!b)),
            _ => None,
        },
        UnaryOperator::Minus => match val {
            LiteralValue::Int(i) => Some(LiteralValue::Int(-i)),
            LiteralValue::Float(f) => Some(LiteralValue::Float(-f)),
            _ => None,
        },
    }
}

fn literal_data_type(val: &LiteralValue) -> DataType {
    match val {
        LiteralValue::Int(_) => DataType::Int,
        LiteralValue::Float(_) => DataType::Double,
        LiteralValue::String(_) => DataType::String,
        LiteralValue::Bool(_) => DataType::Boolean,
        LiteralValue::Null => DataType::Null,
        LiteralValue::Duration(_) => DataType::String,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use stormflow_core::Schema;

    fn int_col(name: &str) -> PlanExpr {
        PlanExpr::Column {
            name: name.to_string(),
            data_type: DataType::Int,
        }
    }

    fn int_lit(v: i64) -> PlanExpr {
        PlanExpr::Literal {
            value: LiteralValue::Int(v),
            data_type: DataType::Int,
        }
    }

    fn bool_lit(v: bool) -> PlanExpr {
        PlanExpr::Literal {
            value: LiteralValue::Bool(v),
            data_type: DataType::Boolean,
        }
    }

    fn scan(name: &str, fields: Vec<(&str, DataType)>) -> LogicalPlan {
        LogicalPlan::Scan {
            source: name.to_string(),
            schema: Schema::new(
                fields
                    .into_iter()
                    .map(|(n, dt)| (n.to_string(), dt))
                    .collect(),
            ),
        }
    }

    // --- Predicate Pushdown tests ---

    #[test]
    fn test_pushdown_filter_below_project() {
        let plan = LogicalPlan::Filter {
            predicate: PlanExpr::BinaryOp {
                left: Box::new(int_col("x")),
                op: BinaryOperator::Gt,
                right: Box::new(int_lit(5)),
                data_type: DataType::Boolean,
            },
            input: Box::new(LogicalPlan::Project {
                exprs: vec![(int_col("x"), "x".into())],
                input: Box::new(scan("t", vec![("x", DataType::Int)])),
            }),
        };
        let optimized = Optimizer::predicate_pushdown(plan);
        // Filter should be pushed below Project
        match optimized {
            LogicalPlan::Project { input, .. } => {
                assert!(matches!(input.as_ref(), LogicalPlan::Filter { .. }));
            }
            other => panic!("expected Project, got {:?}", other),
        }
    }

    #[test]
    fn test_pushdown_filter_into_join_left() {
        let left = scan("a", vec![("x", DataType::Int)]);
        let right = scan("b", vec![("y", DataType::Int)]);
        let plan = LogicalPlan::Filter {
            predicate: PlanExpr::BinaryOp {
                left: Box::new(int_col("x")),
                op: BinaryOperator::Gt,
                right: Box::new(int_lit(5)),
                data_type: DataType::Boolean,
            },
            input: Box::new(LogicalPlan::Join {
                left: Box::new(left),
                right: Box::new(right),
                join_type: crate::ast::JoinType::Inner,
                on: bool_lit(true),
            }),
        };
        let optimized = Optimizer::predicate_pushdown(plan);
        // Filter should be pushed into left side of Join
        match optimized {
            LogicalPlan::Join { left, .. } => {
                assert!(matches!(left.as_ref(), LogicalPlan::Filter { .. }));
            }
            other => panic!("expected Join with Filter on left, got {:?}", other),
        }
    }

    #[test]
    fn test_pushdown_filter_into_join_right() {
        let left = scan("a", vec![("x", DataType::Int)]);
        let right = scan("b", vec![("y", DataType::Int)]);
        let plan = LogicalPlan::Filter {
            predicate: PlanExpr::BinaryOp {
                left: Box::new(int_col("y")),
                op: BinaryOperator::Gt,
                right: Box::new(int_lit(5)),
                data_type: DataType::Boolean,
            },
            input: Box::new(LogicalPlan::Join {
                left: Box::new(left),
                right: Box::new(right),
                join_type: crate::ast::JoinType::Inner,
                on: bool_lit(true),
            }),
        };
        let optimized = Optimizer::predicate_pushdown(plan);
        match optimized {
            LogicalPlan::Join { right, .. } => {
                assert!(matches!(right.as_ref(), LogicalPlan::Filter { .. }));
            }
            other => panic!("expected Join with Filter on right, got {:?}", other),
        }
    }

    #[test]
    fn test_pushdown_cross_join_predicate_stays() {
        let left = scan("a", vec![("x", DataType::Int)]);
        let right = scan("b", vec![("y", DataType::Int)]);
        // Predicate references both sides
        let plan = LogicalPlan::Filter {
            predicate: PlanExpr::BinaryOp {
                left: Box::new(int_col("x")),
                op: BinaryOperator::Eq,
                right: Box::new(int_col("y")),
                data_type: DataType::Boolean,
            },
            input: Box::new(LogicalPlan::Join {
                left: Box::new(left),
                right: Box::new(right),
                join_type: crate::ast::JoinType::Inner,
                on: bool_lit(true),
            }),
        };
        let optimized = Optimizer::predicate_pushdown(plan);
        // Predicate should stay above Join
        assert!(matches!(optimized, LogicalPlan::Filter { .. }));
    }

    // --- Constant Folding tests ---

    #[test]
    fn test_fold_int_addition() {
        let expr = PlanExpr::BinaryOp {
            left: Box::new(int_lit(3)),
            op: BinaryOperator::Add,
            right: Box::new(int_lit(4)),
            data_type: DataType::Int,
        };
        let folded = Optimizer::constant_fold_expr(expr);
        assert_eq!(
            folded,
            PlanExpr::Literal {
                value: LiteralValue::Int(7),
                data_type: DataType::Int
            }
        );
    }

    #[test]
    fn test_fold_comparison() {
        let expr = PlanExpr::BinaryOp {
            left: Box::new(int_lit(3)),
            op: BinaryOperator::Lt,
            right: Box::new(int_lit(5)),
            data_type: DataType::Boolean,
        };
        let folded = Optimizer::constant_fold_expr(expr);
        assert_eq!(
            folded,
            PlanExpr::Literal {
                value: LiteralValue::Bool(true),
                data_type: DataType::Boolean
            }
        );
    }

    #[test]
    fn test_fold_boolean_and() {
        let expr = PlanExpr::BinaryOp {
            left: Box::new(bool_lit(true)),
            op: BinaryOperator::And,
            right: Box::new(bool_lit(false)),
            data_type: DataType::Boolean,
        };
        let folded = Optimizer::constant_fold_expr(expr);
        assert_eq!(
            folded,
            PlanExpr::Literal {
                value: LiteralValue::Bool(false),
                data_type: DataType::Boolean
            }
        );
    }

    #[test]
    fn test_fold_not() {
        let expr = PlanExpr::UnaryOp {
            op: UnaryOperator::Not,
            operand: Box::new(bool_lit(true)),
            data_type: DataType::Boolean,
        };
        let folded = Optimizer::constant_fold_expr(expr);
        assert_eq!(
            folded,
            PlanExpr::Literal {
                value: LiteralValue::Bool(false),
                data_type: DataType::Boolean
            }
        );
    }

    #[test]
    fn test_fold_negate() {
        let expr = PlanExpr::UnaryOp {
            op: UnaryOperator::Minus,
            operand: Box::new(int_lit(5)),
            data_type: DataType::Int,
        };
        let folded = Optimizer::constant_fold_expr(expr);
        assert_eq!(
            folded,
            PlanExpr::Literal {
                value: LiteralValue::Int(-5),
                data_type: DataType::Int
            }
        );
    }

    #[test]
    fn test_fold_eliminates_true_filter() {
        let plan = LogicalPlan::Filter {
            predicate: PlanExpr::BinaryOp {
                left: Box::new(bool_lit(true)),
                op: BinaryOperator::And,
                right: Box::new(bool_lit(true)),
                data_type: DataType::Boolean,
            },
            input: Box::new(scan("t", vec![("x", DataType::Int)])),
        };
        let optimized = Optimizer::constant_fold_plan(plan);
        // Filter should be eliminated since predicate folded to true
        assert!(matches!(optimized, LogicalPlan::Scan { .. }));
    }

    #[test]
    fn test_fold_nested_arithmetic() {
        // (2 + 3) * 4 -> 20
        let expr = PlanExpr::BinaryOp {
            left: Box::new(PlanExpr::BinaryOp {
                left: Box::new(int_lit(2)),
                op: BinaryOperator::Add,
                right: Box::new(int_lit(3)),
                data_type: DataType::Int,
            }),
            op: BinaryOperator::Mul,
            right: Box::new(int_lit(4)),
            data_type: DataType::Int,
        };
        let folded = Optimizer::constant_fold_expr(expr);
        assert_eq!(
            folded,
            PlanExpr::Literal {
                value: LiteralValue::Int(20),
                data_type: DataType::Int
            }
        );
    }

    // --- Redundant Projection Elimination tests ---

    #[test]
    fn test_eliminate_identity_projection() {
        let plan = LogicalPlan::Project {
            exprs: vec![
                (
                    PlanExpr::Column {
                        name: "x".into(),
                        data_type: DataType::Int,
                    },
                    "x".into(),
                ),
                (
                    PlanExpr::Column {
                        name: "y".into(),
                        data_type: DataType::String,
                    },
                    "y".into(),
                ),
            ],
            input: Box::new(scan(
                "t",
                vec![("x", DataType::Int), ("y", DataType::String)],
            )),
        };
        let optimized = Optimizer::eliminate_redundant_projections(plan);
        assert!(matches!(optimized, LogicalPlan::Scan { .. }));
    }

    #[test]
    fn test_keep_non_redundant_projection() {
        let plan = LogicalPlan::Project {
            exprs: vec![(int_col("x"), "x".into())],
            input: Box::new(scan(
                "t",
                vec![("x", DataType::Int), ("y", DataType::String)],
            )),
        };
        let optimized = Optimizer::eliminate_redundant_projections(plan);
        // Projection is not redundant (fewer columns)
        assert!(matches!(optimized, LogicalPlan::Project { .. }));
    }

    #[test]
    fn test_keep_renaming_projection() {
        let plan = LogicalPlan::Project {
            exprs: vec![(int_col("x"), "renamed_x".into())],
            input: Box::new(scan("t", vec![("x", DataType::Int)])),
        };
        let optimized = Optimizer::eliminate_redundant_projections(plan);
        // Alias differs from column name, not redundant
        assert!(matches!(optimized, LogicalPlan::Project { .. }));
    }

    // --- Filter Merging tests ---

    #[test]
    fn test_merge_two_filters() {
        let plan = LogicalPlan::Filter {
            predicate: PlanExpr::BinaryOp {
                left: Box::new(int_col("x")),
                op: BinaryOperator::Gt,
                right: Box::new(int_lit(5)),
                data_type: DataType::Boolean,
            },
            input: Box::new(LogicalPlan::Filter {
                predicate: PlanExpr::BinaryOp {
                    left: Box::new(int_col("x")),
                    op: BinaryOperator::Lt,
                    right: Box::new(int_lit(100)),
                    data_type: DataType::Boolean,
                },
                input: Box::new(scan("t", vec![("x", DataType::Int)])),
            }),
        };
        let optimized = Optimizer::merge_filters(plan);
        // Should be a single Filter with AND predicate
        match optimized {
            LogicalPlan::Filter {
                predicate,
                input,
            } => {
                assert!(matches!(
                    predicate,
                    PlanExpr::BinaryOp {
                        op: BinaryOperator::And,
                        ..
                    }
                ));
                assert!(matches!(input.as_ref(), LogicalPlan::Scan { .. }));
            }
            other => panic!("expected Filter, got {:?}", other),
        }
    }

    #[test]
    fn test_merge_three_filters() {
        let plan = LogicalPlan::Filter {
            predicate: int_col("a"),
            input: Box::new(LogicalPlan::Filter {
                predicate: int_col("b"),
                input: Box::new(LogicalPlan::Filter {
                    predicate: int_col("c"),
                    input: Box::new(scan("t", vec![("x", DataType::Int)])),
                }),
            }),
        };
        let optimized = Optimizer::merge_filters(plan);
        // Should be a single Filter (two rounds of merging)
        match &optimized {
            LogicalPlan::Filter { input, .. } => {
                assert!(matches!(input.as_ref(), LogicalPlan::Scan { .. }));
            }
            other => panic!("expected single Filter, got {:?}", other),
        }
    }

    // --- Full optimize pipeline test ---

    #[test]
    fn test_full_optimize_pipeline() {
        // Filter(x > 5, Project([x], Filter(TRUE AND TRUE, Scan)))
        let plan = LogicalPlan::Filter {
            predicate: PlanExpr::BinaryOp {
                left: Box::new(int_col("x")),
                op: BinaryOperator::Gt,
                right: Box::new(PlanExpr::BinaryOp {
                    left: Box::new(int_lit(2)),
                    op: BinaryOperator::Add,
                    right: Box::new(int_lit(3)),
                    data_type: DataType::Int,
                }),
                data_type: DataType::Boolean,
            },
            input: Box::new(LogicalPlan::Project {
                exprs: vec![(int_col("x"), "x".into())],
                input: Box::new(LogicalPlan::Filter {
                    predicate: PlanExpr::BinaryOp {
                        left: Box::new(bool_lit(true)),
                        op: BinaryOperator::And,
                        right: Box::new(bool_lit(true)),
                        data_type: DataType::Boolean,
                    },
                    input: Box::new(scan("t", vec![("x", DataType::Int)])),
                }),
            }),
        };
        let optimized = Optimizer::optimize(plan);
        // After optimization:
        // - Constant folding: TRUE AND TRUE -> TRUE, filter eliminated; 2+3 -> 5
        // - Predicate pushdown: filter x > 5 pushed below project
        // - The inner filter should be gone (folded to true)
        // Verify no TRUE filters remain and structure is reasonable
        fn count_filters(p: &LogicalPlan) -> usize {
            match p {
                LogicalPlan::Filter { input, .. } => 1 + count_filters(input),
                LogicalPlan::Project { input, .. } => count_filters(input),
                LogicalPlan::Aggregate { input, .. } => count_filters(input),
                LogicalPlan::Join { left, right, .. } => {
                    count_filters(left) + count_filters(right)
                }
                LogicalPlan::Union { left, right } => {
                    count_filters(left) + count_filters(right)
                }
                LogicalPlan::Sink { input, .. } => count_filters(input),
                LogicalPlan::Scan { .. } => 0,
            }
        }
        // Should have exactly 1 meaningful filter (x > 5), the TRUE filter eliminated
        assert_eq!(count_filters(&optimized), 1);
    }
}
