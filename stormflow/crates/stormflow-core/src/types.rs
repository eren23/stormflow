use serde::{Deserialize, Serialize};
use std::fmt;

use crate::error::{Result, StormFlowError};

// ---------------------------------------------------------------------------
// DataType
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DataType {
    Int,
    BigInt,
    Float,
    Double,
    String,
    Boolean,
    Timestamp,
    Null,
}

impl fmt::Display for DataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DataType::Int => write!(f, "Int"),
            DataType::BigInt => write!(f, "BigInt"),
            DataType::Float => write!(f, "Float"),
            DataType::Double => write!(f, "Double"),
            DataType::String => write!(f, "String"),
            DataType::Boolean => write!(f, "Boolean"),
            DataType::Timestamp => write!(f, "Timestamp"),
            DataType::Null => write!(f, "Null"),
        }
    }
}

// ---------------------------------------------------------------------------
// Value
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Value {
    Int(i32),
    BigInt(i64),
    Float(f32),
    Double(f64),
    String(String),
    Boolean(bool),
    Timestamp(i64),
    Null,
}

// ---------------------------------------------------------------------------
// Display
// ---------------------------------------------------------------------------

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Value::Int(v) => write!(f, "{}", v),
            Value::BigInt(v) => write!(f, "{}", v),
            Value::Float(v) => write!(f, "{}", v),
            Value::Double(v) => write!(f, "{}", v),
            Value::String(s) => write!(f, "'{}'", s),
            Value::Boolean(b) => write!(f, "{}", b),
            Value::Timestamp(v) => write!(f, "{}", v),
            Value::Null => write!(f, "NULL"),
        }
    }
}

// ---------------------------------------------------------------------------
// PartialEq  (SQL semantics: NULL != NULL)
// ---------------------------------------------------------------------------

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Value::Null, _) | (_, Value::Null) => false,
            (Value::Int(a), Value::Int(b)) => a == b,
            (Value::BigInt(a), Value::BigInt(b)) => a == b,
            (Value::Float(a), Value::Float(b)) => a == b,
            (Value::Double(a), Value::Double(b)) => a == b,
            (Value::String(a), Value::String(b)) => a == b,
            (Value::Boolean(a), Value::Boolean(b)) => a == b,
            (Value::Timestamp(a), Value::Timestamp(b)) => a == b,
            // Cross-numeric coercion
            (a, b) => match coerce_numeric(a, b) {
                Some((fa, fb)) => fa == fb,
                None => false,
            },
        }
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Coerce two numeric Values to `(f64, f64)`.  Returns `None` when either
/// operand is non-numeric (Null is handled separately by callers).
fn coerce_numeric(a: &Value, b: &Value) -> Option<(f64, f64)> {
    Some((a.to_f64()?, b.to_f64()?))
}

/// Determine the widest numeric type for the result of an arithmetic op.
///
/// Promotion ladder: Int -> BigInt -> Float -> Double.
fn arithmetic_result_type(a: &DataType, b: &DataType) -> DataType {
    use DataType::*;

    fn rank(dt: &DataType) -> u8 {
        match dt {
            Int => 0,
            BigInt => 1,
            Float => 2,
            Double => 3,
            _ => 255,
        }
    }

    if rank(a) == 255 || rank(b) == 255 {
        // Should not happen when called correctly, fall back to Double.
        return Double;
    }

    if rank(a) >= rank(b) {
        a.clone()
    } else {
        b.clone()
    }
}

/// Build a `Value` of the given `DataType` from an `f64` raw result.
fn value_from_f64(raw: f64, dt: &DataType) -> Value {
    match dt {
        DataType::Int => Value::Int(raw as i32),
        DataType::BigInt => Value::BigInt(raw as i64),
        DataType::Float => Value::Float(raw as f32),
        DataType::Double => Value::Double(raw),
        _ => Value::Double(raw),
    }
}

// ---------------------------------------------------------------------------
// Value — methods
// ---------------------------------------------------------------------------

impl Value {
    // -- Introspection -----------------------------------------------------

    pub fn data_type(&self) -> DataType {
        match self {
            Value::Int(_) => DataType::Int,
            Value::BigInt(_) => DataType::BigInt,
            Value::Float(_) => DataType::Float,
            Value::Double(_) => DataType::Double,
            Value::String(_) => DataType::String,
            Value::Boolean(_) => DataType::Boolean,
            Value::Timestamp(_) => DataType::Timestamp,
            Value::Null => DataType::Null,
        }
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    /// Convert this value to `f64` if it is numeric, otherwise `None`.
    pub fn to_f64(&self) -> Option<f64> {
        match self {
            Value::Int(v) => Some(*v as f64),
            Value::BigInt(v) => Some(*v as f64),
            Value::Float(v) => Some(*v as f64),
            Value::Double(v) => Some(*v),
            _ => None,
        }
    }

    // -- Arithmetic --------------------------------------------------------

    pub fn add(&self, other: &Value) -> Result<Value> {
        self.arithmetic(other, '+')
    }

    pub fn sub(&self, other: &Value) -> Result<Value> {
        self.arithmetic(other, '-')
    }

    pub fn mul(&self, other: &Value) -> Result<Value> {
        self.arithmetic(other, '*')
    }

    pub fn div(&self, other: &Value) -> Result<Value> {
        self.arithmetic(other, '/')
    }

    pub fn modulo(&self, other: &Value) -> Result<Value> {
        self.arithmetic(other, '%')
    }

    fn arithmetic(&self, other: &Value, op: char) -> Result<Value> {
        // NULL propagation
        if self.is_null() || other.is_null() {
            return Ok(Value::Null);
        }

        // Only numeric types are valid for arithmetic
        let a_f = self.to_f64().ok_or_else(|| {
            StormFlowError::TypeError(format!(
                "cannot apply arithmetic to {}",
                self.data_type()
            ))
        })?;
        let b_f = other.to_f64().ok_or_else(|| {
            StormFlowError::TypeError(format!(
                "cannot apply arithmetic to {}",
                other.data_type()
            ))
        })?;

        // Check division / modulo by zero
        if (op == '/' || op == '%') && b_f == 0.0 {
            return Err(StormFlowError::TypeError("division by zero".into()));
        }

        let result_type = arithmetic_result_type(&self.data_type(), &other.data_type());

        // Perform the operation respecting integer semantics when the result
        // type is Int or BigInt.
        let result = match (&result_type, op) {
            // Integer path — preserve exact integer arithmetic
            (DataType::Int, '+') => {
                Value::Int(self.as_i32().unwrap() + other.as_i32().unwrap())
            }
            (DataType::Int, '-') => {
                Value::Int(self.as_i32().unwrap() - other.as_i32().unwrap())
            }
            (DataType::Int, '*') => {
                Value::Int(self.as_i32().unwrap() * other.as_i32().unwrap())
            }
            (DataType::Int, '/') => {
                Value::Int(self.as_i32().unwrap() / other.as_i32().unwrap())
            }
            (DataType::Int, '%') => {
                Value::Int(self.as_i32().unwrap() % other.as_i32().unwrap())
            }
            // BigInt path
            (DataType::BigInt, '+') => {
                Value::BigInt(self.as_i64().unwrap() + other.as_i64().unwrap())
            }
            (DataType::BigInt, '-') => {
                Value::BigInt(self.as_i64().unwrap() - other.as_i64().unwrap())
            }
            (DataType::BigInt, '*') => {
                Value::BigInt(self.as_i64().unwrap() * other.as_i64().unwrap())
            }
            (DataType::BigInt, '/') => {
                Value::BigInt(self.as_i64().unwrap() / other.as_i64().unwrap())
            }
            (DataType::BigInt, '%') => {
                Value::BigInt(self.as_i64().unwrap() % other.as_i64().unwrap())
            }
            // Floating-point path
            _ => {
                let raw = match op {
                    '+' => a_f + b_f,
                    '-' => a_f - b_f,
                    '*' => a_f * b_f,
                    '/' => a_f / b_f,
                    '%' => a_f % b_f,
                    _ => unreachable!(),
                };
                value_from_f64(raw, &result_type)
            }
        };

        Ok(result)
    }

    // -- Private coercion helpers ------------------------------------------

    fn as_i32(&self) -> Option<i32> {
        match self {
            Value::Int(v) => Some(*v),
            _ => None,
        }
    }

    fn as_i64(&self) -> Option<i64> {
        match self {
            Value::Int(v) => Some(*v as i64),
            Value::BigInt(v) => Some(*v),
            _ => None,
        }
    }

    // -- Comparison (SQL tri-value) ----------------------------------------

    pub fn eq_value(&self, other: &Value) -> Value {
        self.compare(other, |ord| ord == std::cmp::Ordering::Equal)
    }

    pub fn ne_value(&self, other: &Value) -> Value {
        self.compare(other, |ord| ord != std::cmp::Ordering::Equal)
    }

    pub fn lt_value(&self, other: &Value) -> Value {
        self.compare(other, |ord| ord == std::cmp::Ordering::Less)
    }

    pub fn le_value(&self, other: &Value) -> Value {
        self.compare(other, |ord| {
            ord == std::cmp::Ordering::Less || ord == std::cmp::Ordering::Equal
        })
    }

    pub fn gt_value(&self, other: &Value) -> Value {
        self.compare(other, |ord| ord == std::cmp::Ordering::Greater)
    }

    pub fn ge_value(&self, other: &Value) -> Value {
        self.compare(other, |ord| {
            ord == std::cmp::Ordering::Greater || ord == std::cmp::Ordering::Equal
        })
    }

    /// Core comparison helper.  Returns `Value::Null` when either operand is
    /// NULL or the types are incompatible; otherwise `Value::Boolean(pred(ordering))`.
    fn compare<F>(&self, other: &Value, pred: F) -> Value
    where
        F: FnOnce(std::cmp::Ordering) -> bool,
    {
        use std::cmp::Ordering;

        if self.is_null() || other.is_null() {
            return Value::Null;
        }

        let ordering: Option<Ordering> = match (self, other) {
            // Same-type fast paths
            (Value::Int(a), Value::Int(b)) => a.partial_cmp(b),
            (Value::BigInt(a), Value::BigInt(b)) => a.partial_cmp(b),
            (Value::Float(a), Value::Float(b)) => a.partial_cmp(b),
            (Value::Double(a), Value::Double(b)) => a.partial_cmp(b),
            (Value::String(a), Value::String(b)) => Some(a.cmp(b)),
            (Value::Boolean(a), Value::Boolean(b)) => a.partial_cmp(b),
            (Value::Timestamp(a), Value::Timestamp(b)) => a.partial_cmp(b),
            // Cross-numeric coercion
            (a, b) => match coerce_numeric(a, b) {
                Some((fa, fb)) => fa.partial_cmp(&fb),
                None => None,
            },
        };

        match ordering {
            Some(ord) => Value::Boolean(pred(ord)),
            None => Value::Null,
        }
    }

    // -- Logical (SQL tri-value) -------------------------------------------

    pub fn and(&self, other: &Value) -> Value {
        match (self, other) {
            (Value::Boolean(a), Value::Boolean(b)) => Value::Boolean(*a && *b),
            // NULL AND false = false
            (Value::Null, Value::Boolean(false)) | (Value::Boolean(false), Value::Null) => {
                Value::Boolean(false)
            }
            // NULL AND true = NULL, NULL AND NULL = NULL
            (Value::Null, Value::Boolean(true))
            | (Value::Boolean(true), Value::Null)
            | (Value::Null, Value::Null) => Value::Null,
            // Non-boolean operands
            _ => Value::Null,
        }
    }

    pub fn or(&self, other: &Value) -> Value {
        match (self, other) {
            (Value::Boolean(a), Value::Boolean(b)) => Value::Boolean(*a || *b),
            // NULL OR true = true
            (Value::Null, Value::Boolean(true)) | (Value::Boolean(true), Value::Null) => {
                Value::Boolean(true)
            }
            // NULL OR false = NULL, NULL OR NULL = NULL
            (Value::Null, Value::Boolean(false))
            | (Value::Boolean(false), Value::Null)
            | (Value::Null, Value::Null) => Value::Null,
            // Non-boolean operands
            _ => Value::Null,
        }
    }

    pub fn not(&self) -> Value {
        match self {
            Value::Boolean(b) => Value::Boolean(!b),
            Value::Null => Value::Null,
            _ => Value::Null,
        }
    }
}

// ---------------------------------------------------------------------------
// Schema
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Schema {
    fields: Vec<(String, DataType)>,
}

impl Schema {
    pub fn new(fields: Vec<(String, DataType)>) -> Self {
        Schema { fields }
    }

    pub fn len(&self) -> usize {
        self.fields.len()
    }

    pub fn is_empty(&self) -> bool {
        self.fields.is_empty()
    }

    pub fn index_of(&self, name: &str) -> Option<usize> {
        self.fields.iter().position(|(n, _)| n == name)
    }

    pub fn field(&self, index: usize) -> Option<&(String, DataType)> {
        self.fields.get(index)
    }

    pub fn field_by_name(&self, name: &str) -> Option<&(String, DataType)> {
        self.fields.iter().find(|(n, _)| n == name)
    }

    pub fn fields(&self) -> &[(String, DataType)] {
        &self.fields
    }

    /// Validate that a row of values matches this schema.
    ///
    /// Checks:
    /// 1. The number of values equals the number of fields.
    /// 2. Each value's `DataType` matches the field's type (Null is always valid).
    pub fn validate_row(&self, values: &[Value]) -> Result<()> {
        if values.len() != self.fields.len() {
            return Err(StormFlowError::TypeError(format!(
                "expected {} values, got {}",
                self.fields.len(),
                values.len()
            )));
        }

        for (i, (val, (name, expected_dt))) in
            values.iter().zip(self.fields.iter()).enumerate()
        {
            if val.is_null() {
                continue;
            }
            let actual_dt = val.data_type();
            if actual_dt != *expected_dt {
                return Err(StormFlowError::TypeError(format!(
                    "field '{}' (index {}) expected {}, got {}",
                    name, i, expected_dt, actual_dt
                )));
            }
        }

        Ok(())
    }

    /// Merge two schemas by concatenating their fields.
    pub fn merge(&self, other: &Schema) -> Schema {
        let mut fields = self.fields.clone();
        fields.extend(other.fields.iter().cloned());
        Schema { fields }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    // -----------------------------------------------------------------------
    // Arithmetic tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_add_int_int() {
        let r = Value::Int(2).add(&Value::Int(3)).unwrap();
        assert_eq!(r, Value::Int(5));
    }

    #[test]
    fn test_add_int_bigint() {
        let r = Value::Int(1).add(&Value::BigInt(2)).unwrap();
        assert_eq!(r, Value::BigInt(3));
    }

    #[test]
    fn test_add_float_double() {
        let r = Value::Float(1.0).add(&Value::Double(2.0)).unwrap();
        match r {
            Value::Double(v) => assert!((v - 3.0).abs() < 1e-9),
            other => panic!("expected Double, got {:?}", other),
        }
    }

    #[test]
    fn test_add_int_float() {
        let r = Value::Int(1).add(&Value::Float(2.5)).unwrap();
        match r {
            Value::Float(v) => assert!((v - 3.5).abs() < 1e-5),
            other => panic!("expected Float, got {:?}", other),
        }
    }

    #[test]
    fn test_add_null_propagation() {
        let r = Value::Null.add(&Value::Int(5)).unwrap();
        assert!(r.is_null());
    }

    #[test]
    fn test_sub_int_int() {
        let r = Value::Int(5).sub(&Value::Int(3)).unwrap();
        assert_eq!(r, Value::Int(2));
    }

    #[test]
    fn test_mul_int_int() {
        let r = Value::Int(3).mul(&Value::Int(4)).unwrap();
        assert_eq!(r, Value::Int(12));
    }

    #[test]
    fn test_div_int_int() {
        let r = Value::Int(10).div(&Value::Int(3)).unwrap();
        assert_eq!(r, Value::Int(3)); // integer division
    }

    #[test]
    fn test_div_by_zero() {
        let r = Value::Int(1).div(&Value::Int(0));
        assert!(r.is_err());
        match r.unwrap_err() {
            StormFlowError::TypeError(msg) => assert!(msg.contains("division by zero")),
            other => panic!("expected TypeError, got {:?}", other),
        }
    }

    #[test]
    fn test_modulo_int() {
        let r = Value::Int(10).modulo(&Value::Int(3)).unwrap();
        assert_eq!(r, Value::Int(1));
    }

    #[test]
    fn test_add_string_error() {
        let r = Value::String("a".into()).add(&Value::Int(1));
        assert!(r.is_err());
        match r.unwrap_err() {
            StormFlowError::TypeError(_) => {}
            other => panic!("expected TypeError, got {:?}", other),
        }
    }

    // -----------------------------------------------------------------------
    // Comparison tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_eq_value_same() {
        let r = Value::Int(1).eq_value(&Value::Int(1));
        assert_eq!(r, Value::Boolean(true));
    }

    #[test]
    fn test_eq_value_null() {
        let r = Value::Null.eq_value(&Value::Int(1));
        assert!(r.is_null());
    }

    #[test]
    fn test_ne_value() {
        let r = Value::Int(1).ne_value(&Value::Int(2));
        assert_eq!(r, Value::Boolean(true));
    }

    #[test]
    fn test_lt_value() {
        let r = Value::Int(1).lt_value(&Value::Int(2));
        assert_eq!(r, Value::Boolean(true));
    }

    #[test]
    fn test_gt_value_coerce() {
        let r = Value::Int(2).gt_value(&Value::BigInt(1));
        assert_eq!(r, Value::Boolean(true));
    }

    #[test]
    fn test_le_value() {
        let r = Value::Int(1).le_value(&Value::Int(1));
        assert_eq!(r, Value::Boolean(true));
    }

    #[test]
    fn test_ge_value() {
        let r = Value::Int(2).ge_value(&Value::Int(1));
        assert_eq!(r, Value::Boolean(true));
    }

    // -----------------------------------------------------------------------
    // Logical tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_and_true_true() {
        let r = Value::Boolean(true).and(&Value::Boolean(true));
        assert_eq!(r, Value::Boolean(true));
    }

    #[test]
    fn test_and_null_false() {
        let r = Value::Null.and(&Value::Boolean(false));
        assert_eq!(r, Value::Boolean(false));
    }

    #[test]
    fn test_or_null_true() {
        let r = Value::Null.or(&Value::Boolean(true));
        assert_eq!(r, Value::Boolean(true));
    }

    #[test]
    fn test_not_boolean() {
        let r = Value::Boolean(true).not();
        assert_eq!(r, Value::Boolean(false));
    }

    #[test]
    fn test_not_null() {
        let r = Value::Null.not();
        assert!(r.is_null());
    }

    // -----------------------------------------------------------------------
    // Schema tests
    // -----------------------------------------------------------------------

    fn sample_schema() -> Schema {
        Schema::new(vec![
            ("id".into(), DataType::Int),
            ("name".into(), DataType::String),
            ("score".into(), DataType::Double),
        ])
    }

    #[test]
    fn test_schema_len() {
        assert_eq!(sample_schema().len(), 3);
    }

    #[test]
    fn test_schema_index_of() {
        assert_eq!(sample_schema().index_of("name"), Some(1));
    }

    #[test]
    fn test_schema_index_of_missing() {
        assert_eq!(sample_schema().index_of("missing"), None);
    }

    #[test]
    fn test_schema_field() {
        let s = sample_schema();
        let f = s.field(0).unwrap();
        assert_eq!(f.0, "id");
        assert_eq!(f.1, DataType::Int);
    }

    #[test]
    fn test_schema_field_out_of_bounds() {
        assert!(sample_schema().field(10).is_none());
    }

    #[test]
    fn test_schema_validate_row_ok() {
        let s = sample_schema();
        let row = vec![
            Value::Int(1),
            Value::String("alice".into()),
            Value::Double(9.5),
        ];
        assert!(s.validate_row(&row).is_ok());
    }

    #[test]
    fn test_schema_validate_row_wrong_length() {
        let s = sample_schema();
        let row = vec![Value::Int(1)];
        assert!(s.validate_row(&row).is_err());
    }

    #[test]
    fn test_schema_validate_row_wrong_type() {
        let s = sample_schema();
        let row = vec![
            Value::String("not_an_int".into()),
            Value::String("alice".into()),
            Value::Double(9.5),
        ];
        assert!(s.validate_row(&row).is_err());
    }

    #[test]
    fn test_schema_validate_row_null_ok() {
        let s = sample_schema();
        let row = vec![
            Value::Null,
            Value::String("alice".into()),
            Value::Null,
        ];
        assert!(s.validate_row(&row).is_ok());
    }

    #[test]
    fn test_schema_merge() {
        let a = Schema::new(vec![("x".into(), DataType::Int)]);
        let b = Schema::new(vec![("y".into(), DataType::Boolean)]);
        let merged = a.merge(&b);
        assert_eq!(merged.len(), 2);
        assert_eq!(merged.field(0).unwrap().0, "x");
        assert_eq!(merged.field(1).unwrap().0, "y");
    }

    #[test]
    fn test_schema_is_empty() {
        let s = Schema::new(vec![]);
        assert!(s.is_empty());
        assert!(!sample_schema().is_empty());
    }

    #[test]
    fn test_schema_field_by_name() {
        let s = sample_schema();
        let f = s.field_by_name("score").unwrap();
        assert_eq!(f.1, DataType::Double);
    }
}
