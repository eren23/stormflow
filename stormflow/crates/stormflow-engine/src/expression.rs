use stormflow_core::error::{Result, StormFlowError};
use stormflow_core::event::Row;
use stormflow_core::types::{DataType, Value};

// ---------------------------------------------------------------------------
// BinaryOp / UnaryOp enums
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub enum BinaryOpKind {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    And,
    Or,
}

#[derive(Debug, Clone)]
pub enum UnaryOpKind {
    Not,
    Negate,
}

// ---------------------------------------------------------------------------
// PhysicalExpr
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub enum PhysicalExpr {
    /// Reference a column by positional index.
    Column(usize),

    /// A constant value.
    Literal(Value),

    /// Binary operation on two sub-expressions.
    BinaryOp {
        op: BinaryOpKind,
        left: Box<PhysicalExpr>,
        right: Box<PhysicalExpr>,
    },

    /// Unary operation on a sub-expression.
    UnaryOp {
        op: UnaryOpKind,
        expr: Box<PhysicalExpr>,
    },

    /// Cast a sub-expression to a target type.
    Cast {
        expr: Box<PhysicalExpr>,
        target: DataType,
    },

    /// SQL CASE WHEN … THEN … ELSE … END
    Case {
        /// (condition, result) pairs evaluated in order.
        when_then: Vec<(PhysicalExpr, PhysicalExpr)>,
        /// Fallback if no condition matches; produces NULL if absent.
        else_expr: Option<Box<PhysicalExpr>>,
    },

    /// IS NULL / IS NOT NULL
    IsNull {
        expr: Box<PhysicalExpr>,
        negated: bool,
    },

    /// Generic scalar function call.
    FunctionCall {
        name: String,
        args: Vec<PhysicalExpr>,
    },
}

// ---------------------------------------------------------------------------
// evaluate
// ---------------------------------------------------------------------------

impl PhysicalExpr {
    pub fn evaluate(&self, row: &Row) -> Result<Value> {
        match self {
            // -- Column -----------------------------------------------------------
            PhysicalExpr::Column(idx) => row.get(*idx).cloned().ok_or_else(|| {
                StormFlowError::TypeError(format!(
                    "column index {} out of bounds (row len {})",
                    idx,
                    row.len()
                ))
            }),

            // -- Literal ----------------------------------------------------------
            PhysicalExpr::Literal(v) => Ok(v.clone()),

            // -- BinaryOp ---------------------------------------------------------
            PhysicalExpr::BinaryOp { op, left, right } => {
                let lv = left.evaluate(row)?;
                let rv = right.evaluate(row)?;
                eval_binary_op(op, &lv, &rv)
            }

            // -- UnaryOp ----------------------------------------------------------
            PhysicalExpr::UnaryOp { op, expr } => {
                let v = expr.evaluate(row)?;
                eval_unary_op(op, &v)
            }

            // -- Cast -------------------------------------------------------------
            PhysicalExpr::Cast { expr, target } => {
                let v = expr.evaluate(row)?;
                cast_value(&v, target)
            }

            // -- Case -------------------------------------------------------------
            PhysicalExpr::Case {
                when_then,
                else_expr,
            } => {
                for (cond, then) in when_then {
                    let cv = cond.evaluate(row)?;
                    if matches!(cv, Value::Boolean(true)) {
                        return then.evaluate(row);
                    }
                }
                match else_expr {
                    Some(e) => e.evaluate(row),
                    None => Ok(Value::Null),
                }
            }

            // -- IsNull -----------------------------------------------------------
            PhysicalExpr::IsNull { expr, negated } => {
                let v = expr.evaluate(row)?;
                let is_null = v.is_null();
                Ok(Value::Boolean(if *negated { !is_null } else { is_null }))
            }

            // -- FunctionCall -----------------------------------------------------
            PhysicalExpr::FunctionCall { name, args } => {
                let vals: Vec<Value> =
                    args.iter().map(|a| a.evaluate(row)).collect::<Result<_>>()?;
                eval_scalar_function(name, &vals)
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn eval_binary_op(op: &BinaryOpKind, left: &Value, right: &Value) -> Result<Value> {
    match op {
        BinaryOpKind::Add => left.add(right),
        BinaryOpKind::Sub => left.sub(right),
        BinaryOpKind::Mul => left.mul(right),
        BinaryOpKind::Div => left.div(right),
        BinaryOpKind::Mod => left.modulo(right),
        BinaryOpKind::Eq => Ok(left.eq_value(right)),
        BinaryOpKind::Ne => Ok(left.ne_value(right)),
        BinaryOpKind::Lt => Ok(left.lt_value(right)),
        BinaryOpKind::Le => Ok(left.le_value(right)),
        BinaryOpKind::Gt => Ok(left.gt_value(right)),
        BinaryOpKind::Ge => Ok(left.ge_value(right)),
        BinaryOpKind::And => Ok(left.and(right)),
        BinaryOpKind::Or => Ok(left.or(right)),
    }
}

fn eval_unary_op(op: &UnaryOpKind, v: &Value) -> Result<Value> {
    match op {
        UnaryOpKind::Not => Ok(v.not()),
        UnaryOpKind::Negate => {
            if v.is_null() {
                return Ok(Value::Null);
            }
            match v {
                Value::Int(n) => Ok(Value::Int(-n)),
                Value::BigInt(n) => Ok(Value::BigInt(-n)),
                Value::Float(n) => Ok(Value::Float(-n)),
                Value::Double(n) => Ok(Value::Double(-n)),
                _ => Err(StormFlowError::TypeError(format!(
                    "cannot negate {}",
                    v.data_type()
                ))),
            }
        }
    }
}

fn cast_value(v: &Value, target: &DataType) -> Result<Value> {
    if v.is_null() {
        return Ok(Value::Null);
    }
    match target {
        DataType::Int => match v {
            Value::Int(_) => Ok(v.clone()),
            Value::BigInt(n) => Ok(Value::Int(*n as i32)),
            Value::Float(n) => Ok(Value::Int(*n as i32)),
            Value::Double(n) => Ok(Value::Int(*n as i32)),
            Value::Boolean(b) => Ok(Value::Int(if *b { 1 } else { 0 })),
            Value::String(s) => s
                .parse::<i32>()
                .map(Value::Int)
                .map_err(|_| StormFlowError::TypeError(format!("cannot cast '{}' to Int", s))),
            Value::Timestamp(t) => Ok(Value::Int(*t as i32)),
            Value::Null => unreachable!(),
        },
        DataType::BigInt => match v {
            Value::Int(n) => Ok(Value::BigInt(*n as i64)),
            Value::BigInt(_) => Ok(v.clone()),
            Value::Float(n) => Ok(Value::BigInt(*n as i64)),
            Value::Double(n) => Ok(Value::BigInt(*n as i64)),
            Value::Boolean(b) => Ok(Value::BigInt(if *b { 1 } else { 0 })),
            Value::String(s) => s
                .parse::<i64>()
                .map(Value::BigInt)
                .map_err(|_| StormFlowError::TypeError(format!("cannot cast '{}' to BigInt", s))),
            Value::Timestamp(t) => Ok(Value::BigInt(*t)),
            Value::Null => unreachable!(),
        },
        DataType::Float => match v {
            Value::Int(n) => Ok(Value::Float(*n as f32)),
            Value::BigInt(n) => Ok(Value::Float(*n as f32)),
            Value::Float(_) => Ok(v.clone()),
            Value::Double(n) => Ok(Value::Float(*n as f32)),
            Value::String(s) => s
                .parse::<f32>()
                .map(Value::Float)
                .map_err(|_| StormFlowError::TypeError(format!("cannot cast '{}' to Float", s))),
            _ => Err(StormFlowError::TypeError(format!(
                "cannot cast {} to Float",
                v.data_type()
            ))),
        },
        DataType::Double => match v {
            Value::Int(n) => Ok(Value::Double(*n as f64)),
            Value::BigInt(n) => Ok(Value::Double(*n as f64)),
            Value::Float(n) => Ok(Value::Double(*n as f64)),
            Value::Double(_) => Ok(v.clone()),
            Value::String(s) => s
                .parse::<f64>()
                .map(Value::Double)
                .map_err(|_| StormFlowError::TypeError(format!("cannot cast '{}' to Double", s))),
            _ => Err(StormFlowError::TypeError(format!(
                "cannot cast {} to Double",
                v.data_type()
            ))),
        },
        DataType::String => Ok(Value::String(format!("{}", v))),
        DataType::Boolean => match v {
            Value::Boolean(_) => Ok(v.clone()),
            Value::Int(n) => Ok(Value::Boolean(*n != 0)),
            Value::BigInt(n) => Ok(Value::Boolean(*n != 0)),
            Value::String(s) => match s.to_lowercase().as_str() {
                "true" | "1" | "yes" => Ok(Value::Boolean(true)),
                "false" | "0" | "no" => Ok(Value::Boolean(false)),
                _ => Err(StormFlowError::TypeError(format!(
                    "cannot cast '{}' to Boolean",
                    s
                ))),
            },
            _ => Err(StormFlowError::TypeError(format!(
                "cannot cast {} to Boolean",
                v.data_type()
            ))),
        },
        DataType::Timestamp => match v {
            Value::Timestamp(_) => Ok(v.clone()),
            Value::Int(n) => Ok(Value::Timestamp(*n as i64)),
            Value::BigInt(n) => Ok(Value::Timestamp(*n)),
            _ => Err(StormFlowError::TypeError(format!(
                "cannot cast {} to Timestamp",
                v.data_type()
            ))),
        },
        DataType::Null => Ok(Value::Null),
    }
}

fn eval_scalar_function(name: &str, args: &[Value]) -> Result<Value> {
    match name {
        "upper" => {
            if args.len() != 1 {
                return Err(StormFlowError::TypeError(
                    "upper() takes exactly 1 argument".into(),
                ));
            }
            match &args[0] {
                Value::String(s) => Ok(Value::String(s.to_uppercase())),
                Value::Null => Ok(Value::Null),
                _ => Err(StormFlowError::TypeError(
                    "upper() requires a String argument".into(),
                )),
            }
        }
        "lower" => {
            if args.len() != 1 {
                return Err(StormFlowError::TypeError(
                    "lower() takes exactly 1 argument".into(),
                ));
            }
            match &args[0] {
                Value::String(s) => Ok(Value::String(s.to_lowercase())),
                Value::Null => Ok(Value::Null),
                _ => Err(StormFlowError::TypeError(
                    "lower() requires a String argument".into(),
                )),
            }
        }
        "length" | "len" => {
            if args.len() != 1 {
                return Err(StormFlowError::TypeError(
                    "length() takes exactly 1 argument".into(),
                ));
            }
            match &args[0] {
                Value::String(s) => Ok(Value::Int(s.len() as i32)),
                Value::Null => Ok(Value::Null),
                _ => Err(StormFlowError::TypeError(
                    "length() requires a String argument".into(),
                )),
            }
        }
        "abs" => {
            if args.len() != 1 {
                return Err(StormFlowError::TypeError(
                    "abs() takes exactly 1 argument".into(),
                ));
            }
            match &args[0] {
                Value::Int(n) => Ok(Value::Int(n.abs())),
                Value::BigInt(n) => Ok(Value::BigInt(n.abs())),
                Value::Float(n) => Ok(Value::Float(n.abs())),
                Value::Double(n) => Ok(Value::Double(n.abs())),
                Value::Null => Ok(Value::Null),
                _ => Err(StormFlowError::TypeError(
                    "abs() requires a numeric argument".into(),
                )),
            }
        }
        "coalesce" => {
            for arg in args {
                if !arg.is_null() {
                    return Ok(arg.clone());
                }
            }
            Ok(Value::Null)
        }
        "concat" => {
            let mut result = String::new();
            for arg in args {
                if arg.is_null() {
                    return Ok(Value::Null);
                }
                result.push_str(&format!("{}", arg));
            }
            Ok(Value::String(result))
        }
        _ => Err(StormFlowError::TypeError(format!(
            "unknown function '{}'",
            name
        ))),
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn test_row() -> Row {
        Row::new(vec![
            Value::Int(10),
            Value::String("hello".into()),
            Value::Double(3.14),
            Value::Null,
            Value::Boolean(true),
        ])
    }

    // -- Column ---------------------------------------------------------------

    #[test]
    fn test_column_valid() {
        let expr = PhysicalExpr::Column(0);
        let result = expr.evaluate(&test_row()).unwrap();
        assert_eq!(result, Value::Int(10));
    }

    #[test]
    fn test_column_out_of_bounds() {
        let expr = PhysicalExpr::Column(99);
        assert!(expr.evaluate(&test_row()).is_err());
    }

    #[test]
    fn test_column_string() {
        let expr = PhysicalExpr::Column(1);
        let result = expr.evaluate(&test_row()).unwrap();
        assert_eq!(result, Value::String("hello".into()));
    }

    // -- Literal --------------------------------------------------------------

    #[test]
    fn test_literal_int() {
        let expr = PhysicalExpr::Literal(Value::Int(42));
        assert_eq!(expr.evaluate(&test_row()).unwrap(), Value::Int(42));
    }

    #[test]
    fn test_literal_null() {
        let expr = PhysicalExpr::Literal(Value::Null);
        assert!(expr.evaluate(&test_row()).unwrap().is_null());
    }

    // -- BinaryOp -------------------------------------------------------------

    #[test]
    fn test_binary_add() {
        let expr = PhysicalExpr::BinaryOp {
            op: BinaryOpKind::Add,
            left: Box::new(PhysicalExpr::Column(0)),
            right: Box::new(PhysicalExpr::Literal(Value::Int(5))),
        };
        assert_eq!(expr.evaluate(&test_row()).unwrap(), Value::Int(15));
    }

    #[test]
    fn test_binary_sub() {
        let expr = PhysicalExpr::BinaryOp {
            op: BinaryOpKind::Sub,
            left: Box::new(PhysicalExpr::Column(0)),
            right: Box::new(PhysicalExpr::Literal(Value::Int(3))),
        };
        assert_eq!(expr.evaluate(&test_row()).unwrap(), Value::Int(7));
    }

    #[test]
    fn test_binary_mul() {
        let expr = PhysicalExpr::BinaryOp {
            op: BinaryOpKind::Mul,
            left: Box::new(PhysicalExpr::Literal(Value::Int(3))),
            right: Box::new(PhysicalExpr::Literal(Value::Int(4))),
        };
        assert_eq!(expr.evaluate(&test_row()).unwrap(), Value::Int(12));
    }

    #[test]
    fn test_binary_eq_true() {
        let expr = PhysicalExpr::BinaryOp {
            op: BinaryOpKind::Eq,
            left: Box::new(PhysicalExpr::Column(0)),
            right: Box::new(PhysicalExpr::Literal(Value::Int(10))),
        };
        assert_eq!(
            expr.evaluate(&test_row()).unwrap(),
            Value::Boolean(true)
        );
    }

    #[test]
    fn test_binary_eq_false() {
        let expr = PhysicalExpr::BinaryOp {
            op: BinaryOpKind::Eq,
            left: Box::new(PhysicalExpr::Column(0)),
            right: Box::new(PhysicalExpr::Literal(Value::Int(99))),
        };
        assert_eq!(
            expr.evaluate(&test_row()).unwrap(),
            Value::Boolean(false)
        );
    }

    #[test]
    fn test_binary_lt() {
        let expr = PhysicalExpr::BinaryOp {
            op: BinaryOpKind::Lt,
            left: Box::new(PhysicalExpr::Literal(Value::Int(1))),
            right: Box::new(PhysicalExpr::Literal(Value::Int(2))),
        };
        assert_eq!(
            expr.evaluate(&test_row()).unwrap(),
            Value::Boolean(true)
        );
    }

    #[test]
    fn test_binary_and() {
        let expr = PhysicalExpr::BinaryOp {
            op: BinaryOpKind::And,
            left: Box::new(PhysicalExpr::Literal(Value::Boolean(true))),
            right: Box::new(PhysicalExpr::Column(4)),
        };
        assert_eq!(
            expr.evaluate(&test_row()).unwrap(),
            Value::Boolean(true)
        );
    }

    #[test]
    fn test_binary_null_propagation() {
        let expr = PhysicalExpr::BinaryOp {
            op: BinaryOpKind::Add,
            left: Box::new(PhysicalExpr::Column(3)), // NULL
            right: Box::new(PhysicalExpr::Literal(Value::Int(5))),
        };
        assert!(expr.evaluate(&test_row()).unwrap().is_null());
    }

    // -- UnaryOp --------------------------------------------------------------

    #[test]
    fn test_unary_not() {
        let expr = PhysicalExpr::UnaryOp {
            op: UnaryOpKind::Not,
            expr: Box::new(PhysicalExpr::Literal(Value::Boolean(true))),
        };
        assert_eq!(
            expr.evaluate(&test_row()).unwrap(),
            Value::Boolean(false)
        );
    }

    #[test]
    fn test_unary_negate() {
        let expr = PhysicalExpr::UnaryOp {
            op: UnaryOpKind::Negate,
            expr: Box::new(PhysicalExpr::Literal(Value::Int(42))),
        };
        assert_eq!(expr.evaluate(&test_row()).unwrap(), Value::Int(-42));
    }

    #[test]
    fn test_unary_negate_null() {
        let expr = PhysicalExpr::UnaryOp {
            op: UnaryOpKind::Negate,
            expr: Box::new(PhysicalExpr::Literal(Value::Null)),
        };
        assert!(expr.evaluate(&test_row()).unwrap().is_null());
    }

    // -- Cast -----------------------------------------------------------------

    #[test]
    fn test_cast_int_to_double() {
        let expr = PhysicalExpr::Cast {
            expr: Box::new(PhysicalExpr::Literal(Value::Int(5))),
            target: DataType::Double,
        };
        match expr.evaluate(&test_row()).unwrap() {
            Value::Double(v) => assert!((v - 5.0).abs() < 1e-9),
            other => panic!("expected Double, got {:?}", other),
        }
    }

    #[test]
    fn test_cast_string_to_int() {
        let expr = PhysicalExpr::Cast {
            expr: Box::new(PhysicalExpr::Literal(Value::String("123".into()))),
            target: DataType::Int,
        };
        assert_eq!(expr.evaluate(&test_row()).unwrap(), Value::Int(123));
    }

    #[test]
    fn test_cast_null_passthrough() {
        let expr = PhysicalExpr::Cast {
            expr: Box::new(PhysicalExpr::Literal(Value::Null)),
            target: DataType::Int,
        };
        assert!(expr.evaluate(&test_row()).unwrap().is_null());
    }

    // -- Case -----------------------------------------------------------------

    #[test]
    fn test_case_first_match() {
        let expr = PhysicalExpr::Case {
            when_then: vec![
                (
                    PhysicalExpr::Literal(Value::Boolean(false)),
                    PhysicalExpr::Literal(Value::Int(1)),
                ),
                (
                    PhysicalExpr::Literal(Value::Boolean(true)),
                    PhysicalExpr::Literal(Value::Int(2)),
                ),
            ],
            else_expr: Some(Box::new(PhysicalExpr::Literal(Value::Int(3)))),
        };
        assert_eq!(expr.evaluate(&test_row()).unwrap(), Value::Int(2));
    }

    #[test]
    fn test_case_else_branch() {
        let expr = PhysicalExpr::Case {
            when_then: vec![(
                PhysicalExpr::Literal(Value::Boolean(false)),
                PhysicalExpr::Literal(Value::Int(1)),
            )],
            else_expr: Some(Box::new(PhysicalExpr::Literal(Value::Int(99)))),
        };
        assert_eq!(expr.evaluate(&test_row()).unwrap(), Value::Int(99));
    }

    #[test]
    fn test_case_no_match_no_else() {
        let expr = PhysicalExpr::Case {
            when_then: vec![(
                PhysicalExpr::Literal(Value::Boolean(false)),
                PhysicalExpr::Literal(Value::Int(1)),
            )],
            else_expr: None,
        };
        assert!(expr.evaluate(&test_row()).unwrap().is_null());
    }

    // -- IsNull ---------------------------------------------------------------

    #[test]
    fn test_is_null_true() {
        let expr = PhysicalExpr::IsNull {
            expr: Box::new(PhysicalExpr::Column(3)),
            negated: false,
        };
        assert_eq!(
            expr.evaluate(&test_row()).unwrap(),
            Value::Boolean(true)
        );
    }

    #[test]
    fn test_is_null_false() {
        let expr = PhysicalExpr::IsNull {
            expr: Box::new(PhysicalExpr::Column(0)),
            negated: false,
        };
        assert_eq!(
            expr.evaluate(&test_row()).unwrap(),
            Value::Boolean(false)
        );
    }

    #[test]
    fn test_is_not_null() {
        let expr = PhysicalExpr::IsNull {
            expr: Box::new(PhysicalExpr::Column(0)),
            negated: true,
        };
        assert_eq!(
            expr.evaluate(&test_row()).unwrap(),
            Value::Boolean(true)
        );
    }

    // -- FunctionCall ---------------------------------------------------------

    #[test]
    fn test_func_upper() {
        let expr = PhysicalExpr::FunctionCall {
            name: "upper".into(),
            args: vec![PhysicalExpr::Literal(Value::String("hello".into()))],
        };
        assert_eq!(
            expr.evaluate(&test_row()).unwrap(),
            Value::String("HELLO".into())
        );
    }

    #[test]
    fn test_func_lower() {
        let expr = PhysicalExpr::FunctionCall {
            name: "lower".into(),
            args: vec![PhysicalExpr::Literal(Value::String("WORLD".into()))],
        };
        assert_eq!(
            expr.evaluate(&test_row()).unwrap(),
            Value::String("world".into())
        );
    }

    #[test]
    fn test_func_length() {
        let expr = PhysicalExpr::FunctionCall {
            name: "length".into(),
            args: vec![PhysicalExpr::Literal(Value::String("abc".into()))],
        };
        assert_eq!(expr.evaluate(&test_row()).unwrap(), Value::Int(3));
    }

    #[test]
    fn test_func_abs() {
        let expr = PhysicalExpr::FunctionCall {
            name: "abs".into(),
            args: vec![PhysicalExpr::Literal(Value::Int(-7))],
        };
        assert_eq!(expr.evaluate(&test_row()).unwrap(), Value::Int(7));
    }

    #[test]
    fn test_func_coalesce() {
        let expr = PhysicalExpr::FunctionCall {
            name: "coalesce".into(),
            args: vec![
                PhysicalExpr::Literal(Value::Null),
                PhysicalExpr::Literal(Value::Null),
                PhysicalExpr::Literal(Value::Int(42)),
            ],
        };
        assert_eq!(expr.evaluate(&test_row()).unwrap(), Value::Int(42));
    }

    #[test]
    fn test_func_concat() {
        let expr = PhysicalExpr::FunctionCall {
            name: "concat".into(),
            args: vec![
                PhysicalExpr::Literal(Value::String("a".into())),
                PhysicalExpr::Literal(Value::String("b".into())),
            ],
        };
        assert_eq!(
            expr.evaluate(&test_row()).unwrap(),
            Value::String("'a''b'".into())
        );
    }

    #[test]
    fn test_func_unknown() {
        let expr = PhysicalExpr::FunctionCall {
            name: "nonexistent".into(),
            args: vec![],
        };
        assert!(expr.evaluate(&test_row()).is_err());
    }

    #[test]
    fn test_func_coalesce_all_null() {
        let expr = PhysicalExpr::FunctionCall {
            name: "coalesce".into(),
            args: vec![
                PhysicalExpr::Literal(Value::Null),
                PhysicalExpr::Literal(Value::Null),
            ],
        };
        assert!(expr.evaluate(&test_row()).unwrap().is_null());
    }

    // -- Nested expressions ---------------------------------------------------

    #[test]
    fn test_nested_binary_ops() {
        // (col0 + 5) * 2
        let expr = PhysicalExpr::BinaryOp {
            op: BinaryOpKind::Mul,
            left: Box::new(PhysicalExpr::BinaryOp {
                op: BinaryOpKind::Add,
                left: Box::new(PhysicalExpr::Column(0)),
                right: Box::new(PhysicalExpr::Literal(Value::Int(5))),
            }),
            right: Box::new(PhysicalExpr::Literal(Value::Int(2))),
        };
        assert_eq!(expr.evaluate(&test_row()).unwrap(), Value::Int(30));
    }

    #[test]
    fn test_cast_bool_to_int() {
        let expr = PhysicalExpr::Cast {
            expr: Box::new(PhysicalExpr::Literal(Value::Boolean(true))),
            target: DataType::Int,
        };
        assert_eq!(expr.evaluate(&test_row()).unwrap(), Value::Int(1));
    }

    #[test]
    fn test_binary_ge() {
        let expr = PhysicalExpr::BinaryOp {
            op: BinaryOpKind::Ge,
            left: Box::new(PhysicalExpr::Literal(Value::Int(5))),
            right: Box::new(PhysicalExpr::Literal(Value::Int(5))),
        };
        assert_eq!(
            expr.evaluate(&test_row()).unwrap(),
            Value::Boolean(true)
        );
    }

    #[test]
    fn test_binary_ne() {
        let expr = PhysicalExpr::BinaryOp {
            op: BinaryOpKind::Ne,
            left: Box::new(PhysicalExpr::Literal(Value::Int(1))),
            right: Box::new(PhysicalExpr::Literal(Value::Int(2))),
        };
        assert_eq!(
            expr.evaluate(&test_row()).unwrap(),
            Value::Boolean(true)
        );
    }

    #[test]
    fn test_binary_or() {
        let expr = PhysicalExpr::BinaryOp {
            op: BinaryOpKind::Or,
            left: Box::new(PhysicalExpr::Literal(Value::Boolean(false))),
            right: Box::new(PhysicalExpr::Literal(Value::Boolean(true))),
        };
        assert_eq!(
            expr.evaluate(&test_row()).unwrap(),
            Value::Boolean(true)
        );
    }

    #[test]
    fn test_binary_mod() {
        let expr = PhysicalExpr::BinaryOp {
            op: BinaryOpKind::Mod,
            left: Box::new(PhysicalExpr::Literal(Value::Int(10))),
            right: Box::new(PhysicalExpr::Literal(Value::Int(3))),
        };
        assert_eq!(expr.evaluate(&test_row()).unwrap(), Value::Int(1));
    }

    #[test]
    fn test_unary_negate_double() {
        let expr = PhysicalExpr::UnaryOp {
            op: UnaryOpKind::Negate,
            expr: Box::new(PhysicalExpr::Literal(Value::Double(1.5))),
        };
        match expr.evaluate(&test_row()).unwrap() {
            Value::Double(v) => assert!((v + 1.5).abs() < 1e-9),
            other => panic!("expected Double, got {:?}", other),
        }
    }

    #[test]
    fn test_cast_to_string() {
        let expr = PhysicalExpr::Cast {
            expr: Box::new(PhysicalExpr::Literal(Value::Int(42))),
            target: DataType::String,
        };
        assert_eq!(
            expr.evaluate(&test_row()).unwrap(),
            Value::String("42".into())
        );
    }

    #[test]
    fn test_func_abs_null() {
        let expr = PhysicalExpr::FunctionCall {
            name: "abs".into(),
            args: vec![PhysicalExpr::Literal(Value::Null)],
        };
        assert!(expr.evaluate(&test_row()).unwrap().is_null());
    }

    #[test]
    fn test_func_concat_with_null() {
        let expr = PhysicalExpr::FunctionCall {
            name: "concat".into(),
            args: vec![
                PhysicalExpr::Literal(Value::String("a".into())),
                PhysicalExpr::Literal(Value::Null),
            ],
        };
        assert!(expr.evaluate(&test_row()).unwrap().is_null());
    }
}
