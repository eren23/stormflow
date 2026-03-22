use serde_json;
use stormflow_core::{DataType, Row, Schema, StormFlowError, Value};
use stormflow_core::Result;

/// Serialization format for connector I/O.
#[derive(Debug, Clone)]
pub enum SerdeFormat {
    Json,
    Csv,
}

impl SerdeFormat {
    /// Parse a format name string into a SerdeFormat.
    pub fn from_name(name: &str) -> Result<Self> {
        match name.to_lowercase().as_str() {
            "json" => Ok(SerdeFormat::Json),
            "csv" => Ok(SerdeFormat::Csv),
            other => Err(StormFlowError::ConfigError(format!(
                "unknown format: '{}'",
                other
            ))),
        }
    }

    /// Deserialize a single text line into a Row according to the given schema.
    pub fn deserialize_row(&self, line: &str, schema: &Schema) -> Result<Row> {
        match self {
            SerdeFormat::Json => json_deserialize_row(line, schema),
            SerdeFormat::Csv => csv_deserialize_row(line, schema),
        }
    }

    /// Serialize a Row into a single text line according to the given schema.
    pub fn serialize_row(&self, row: &Row, schema: &Schema) -> Result<String> {
        match self {
            SerdeFormat::Json => json_serialize_row(row, schema),
            SerdeFormat::Csv => csv_serialize_row(row, schema),
        }
    }
}

// ---------------------------------------------------------------------------
// JSON
// ---------------------------------------------------------------------------

fn json_value_to_value(jv: &serde_json::Value, dt: &DataType) -> Result<Value> {
    match jv {
        serde_json::Value::Null => Ok(Value::Null),
        serde_json::Value::Number(n) => match dt {
            DataType::Int => Ok(Value::Int(
                n.as_i64()
                    .ok_or_else(|| StormFlowError::ParseError("expected integer".into()))?
                    as i32,
            )),
            DataType::BigInt => Ok(Value::BigInt(
                n.as_i64()
                    .ok_or_else(|| StormFlowError::ParseError("expected i64".into()))?,
            )),
            DataType::Float => Ok(Value::Float(
                n.as_f64()
                    .ok_or_else(|| StormFlowError::ParseError("expected float".into()))?
                    as f32,
            )),
            DataType::Double => Ok(Value::Double(
                n.as_f64()
                    .ok_or_else(|| StormFlowError::ParseError("expected f64".into()))?,
            )),
            DataType::Timestamp => Ok(Value::Timestamp(
                n.as_i64()
                    .ok_or_else(|| StormFlowError::ParseError("expected timestamp i64".into()))?,
            )),
            _ => Err(StormFlowError::ParseError(format!(
                "cannot convert JSON number to {}",
                dt
            ))),
        },
        serde_json::Value::String(s) => match dt {
            DataType::String => Ok(Value::String(s.clone())),
            DataType::Timestamp => s
                .parse::<i64>()
                .map(Value::Timestamp)
                .map_err(|e| StormFlowError::ParseError(format!("timestamp parse: {}", e))),
            _ => Err(StormFlowError::ParseError(format!(
                "cannot convert JSON string to {}",
                dt
            ))),
        },
        serde_json::Value::Bool(b) => match dt {
            DataType::Boolean => Ok(Value::Boolean(*b)),
            _ => Err(StormFlowError::ParseError(format!(
                "cannot convert JSON bool to {}",
                dt
            ))),
        },
        _ => Err(StormFlowError::ParseError(
            "unsupported JSON value type (array/object)".into(),
        )),
    }
}

fn json_deserialize_row(line: &str, schema: &Schema) -> Result<Row> {
    let parsed: serde_json::Value = serde_json::from_str(line.trim())
        .map_err(|e| StormFlowError::ParseError(format!("JSON parse error: {}", e)))?;

    let obj = parsed
        .as_object()
        .ok_or_else(|| StormFlowError::ParseError("expected JSON object".into()))?;

    let mut values = Vec::with_capacity(schema.len());
    for (name, dt) in schema.fields() {
        match obj.get(name) {
            Some(jv) => values.push(json_value_to_value(jv, dt)?),
            None => values.push(Value::Null), // lenient on missing nullable fields
        }
    }

    Ok(Row::new(values))
}

fn value_to_json(v: &Value) -> serde_json::Value {
    match v {
        Value::Int(n) => serde_json::Value::Number((*n).into()),
        Value::BigInt(n) => serde_json::Value::Number((*n).into()),
        Value::Float(n) => serde_json::json!(*n as f64),
        Value::Double(n) => serde_json::json!(*n),
        Value::String(s) => serde_json::Value::String(s.clone()),
        Value::Boolean(b) => serde_json::Value::Bool(*b),
        Value::Timestamp(n) => serde_json::Value::Number((*n).into()),
        Value::Null => serde_json::Value::Null,
    }
}

fn json_serialize_row(row: &Row, schema: &Schema) -> Result<String> {
    let mut map = serde_json::Map::new();
    for (i, (name, _)) in schema.fields().iter().enumerate() {
        if let Some(v) = row.get(i) {
            map.insert(name.clone(), value_to_json(v));
        }
    }
    serde_json::to_string(&serde_json::Value::Object(map))
        .map_err(|e| StormFlowError::ParseError(format!("JSON serialize error: {}", e)))
}

// ---------------------------------------------------------------------------
// CSV  (RFC 4180)
// ---------------------------------------------------------------------------

/// Parse a CSV line into fields, respecting RFC 4180 quoting rules.
fn parse_csv_fields(line: &str) -> Vec<String> {
    let mut fields = Vec::new();
    let mut current = String::new();
    let mut in_quotes = false;
    let mut chars = line.chars().peekable();

    while let Some(c) = chars.next() {
        if in_quotes {
            if c == '"' {
                if chars.peek() == Some(&'"') {
                    chars.next(); // consume escaped quote
                    current.push('"');
                } else {
                    in_quotes = false;
                }
            } else {
                current.push(c);
            }
        } else {
            match c {
                '"' => in_quotes = true,
                ',' => {
                    fields.push(std::mem::take(&mut current));
                }
                '\r' | '\n' => {} // strip line endings
                _ => current.push(c),
            }
        }
    }
    fields.push(current);
    fields
}

fn csv_field_to_value(field: &str, dt: &DataType) -> Result<Value> {
    if field.is_empty() {
        return Ok(Value::Null);
    }
    match dt {
        DataType::Int => field
            .parse::<i32>()
            .map(Value::Int)
            .map_err(|e| StormFlowError::ParseError(format!("CSV int: {}", e))),
        DataType::BigInt => field
            .parse::<i64>()
            .map(Value::BigInt)
            .map_err(|e| StormFlowError::ParseError(format!("CSV bigint: {}", e))),
        DataType::Float => field
            .parse::<f32>()
            .map(Value::Float)
            .map_err(|e| StormFlowError::ParseError(format!("CSV float: {}", e))),
        DataType::Double => field
            .parse::<f64>()
            .map(Value::Double)
            .map_err(|e| StormFlowError::ParseError(format!("CSV double: {}", e))),
        DataType::String => Ok(Value::String(field.to_string())),
        DataType::Boolean => match field {
            "true" | "TRUE" | "1" => Ok(Value::Boolean(true)),
            "false" | "FALSE" | "0" => Ok(Value::Boolean(false)),
            _ => Err(StormFlowError::ParseError(format!(
                "CSV bool: invalid '{}'",
                field
            ))),
        },
        DataType::Timestamp => field
            .parse::<i64>()
            .map(Value::Timestamp)
            .map_err(|e| StormFlowError::ParseError(format!("CSV timestamp: {}", e))),
        DataType::Null => Ok(Value::Null),
    }
}

fn csv_deserialize_row(line: &str, schema: &Schema) -> Result<Row> {
    let trimmed = line.trim_end_matches('\n').trim_end_matches('\r');
    let fields = parse_csv_fields(trimmed);

    let mut values = Vec::with_capacity(schema.len());
    for (i, (_, dt)) in schema.fields().iter().enumerate() {
        let field = fields.get(i).map(|s| s.as_str()).unwrap_or("");
        values.push(csv_field_to_value(field, dt)?);
    }
    Ok(Row::new(values))
}

/// Quote a CSV field value if it contains special characters (RFC 4180).
fn csv_quote_field(s: &str) -> String {
    if s.contains(',') || s.contains('"') || s.contains('\n') || s.contains('\r') {
        format!("\"{}\"", s.replace('"', "\"\""))
    } else {
        s.to_string()
    }
}

fn value_to_csv_string(v: &Value) -> String {
    match v {
        Value::Int(n) => n.to_string(),
        Value::BigInt(n) => n.to_string(),
        Value::Float(n) => n.to_string(),
        Value::Double(n) => n.to_string(),
        Value::String(s) => s.clone(),
        Value::Boolean(b) => b.to_string(),
        Value::Timestamp(n) => n.to_string(),
        Value::Null => String::new(),
    }
}

fn csv_serialize_row(row: &Row, _schema: &Schema) -> Result<String> {
    let fields: Vec<String> = row
        .values()
        .iter()
        .map(|v| {
            let raw = value_to_csv_string(v);
            csv_quote_field(&raw)
        })
        .collect();
    Ok(fields.join(","))
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn test_schema() -> Schema {
        Schema::new(vec![
            ("id".to_string(), DataType::Int),
            ("name".to_string(), DataType::String),
            ("score".to_string(), DataType::Double),
        ])
    }

    // -- JSON tests --

    #[test]
    fn test_json_deserialize_basic() {
        let schema = test_schema();
        let line = r#"{"id": 1, "name": "alice", "score": 9.5}"#;
        let row = SerdeFormat::Json.deserialize_row(line, &schema).unwrap();
        assert_eq!(row.len(), 3);
        assert!(matches!(row.get(0), Some(Value::Int(1))));
        assert!(matches!(row.get(1), Some(Value::String(s)) if s == "alice"));
    }

    #[test]
    fn test_json_serialize_basic() {
        let schema = test_schema();
        let row = Row::new(vec![
            Value::Int(42),
            Value::String("bob".into()),
            Value::Double(3.14),
        ]);
        let s = SerdeFormat::Json.serialize_row(&row, &schema).unwrap();
        assert!(s.contains("\"id\":42"));
        assert!(s.contains("\"name\":\"bob\""));
    }

    #[test]
    fn test_json_round_trip() {
        let schema = test_schema();
        let row = Row::new(vec![
            Value::Int(7),
            Value::String("charlie".into()),
            Value::Double(2.718),
        ]);
        let serialized = SerdeFormat::Json.serialize_row(&row, &schema).unwrap();
        let deserialized = SerdeFormat::Json
            .deserialize_row(&serialized, &schema)
            .unwrap();
        assert!(matches!(deserialized.get(0), Some(Value::Int(7))));
        assert!(
            matches!(deserialized.get(1), Some(Value::String(s)) if s == "charlie")
        );
    }

    #[test]
    fn test_json_missing_nullable_field() {
        let schema = test_schema();
        let line = r#"{"id": 1}"#; // missing name and score
        let row = SerdeFormat::Json.deserialize_row(line, &schema).unwrap();
        assert!(matches!(row.get(0), Some(Value::Int(1))));
        assert!(matches!(row.get(1), Some(Value::Null)));
        assert!(matches!(row.get(2), Some(Value::Null)));
    }

    #[test]
    fn test_json_null_values() {
        let schema = test_schema();
        let line = r#"{"id": null, "name": null, "score": null}"#;
        let row = SerdeFormat::Json.deserialize_row(line, &schema).unwrap();
        assert!(matches!(row.get(0), Some(Value::Null)));
        assert!(matches!(row.get(1), Some(Value::Null)));
        assert!(matches!(row.get(2), Some(Value::Null)));
    }

    #[test]
    fn test_json_all_types() {
        let schema = Schema::new(vec![
            ("a".into(), DataType::Int),
            ("b".into(), DataType::BigInt),
            ("c".into(), DataType::Float),
            ("d".into(), DataType::Double),
            ("e".into(), DataType::String),
            ("f".into(), DataType::Boolean),
            ("g".into(), DataType::Timestamp),
        ]);
        let line = r#"{"a":1,"b":999999999999,"c":1.5,"d":2.5,"e":"hi","f":true,"g":1700000000}"#;
        let row = SerdeFormat::Json.deserialize_row(line, &schema).unwrap();
        assert!(matches!(row.get(0), Some(Value::Int(1))));
        assert!(matches!(row.get(1), Some(Value::BigInt(999999999999))));
        assert!(matches!(row.get(4), Some(Value::String(s)) if s == "hi"));
        assert!(matches!(row.get(5), Some(Value::Boolean(true))));
        assert!(matches!(row.get(6), Some(Value::Timestamp(1700000000))));
    }

    // -- CSV tests --

    #[test]
    fn test_csv_deserialize_basic() {
        let schema = test_schema();
        let line = "1,alice,9.5";
        let row = SerdeFormat::Csv.deserialize_row(line, &schema).unwrap();
        assert!(matches!(row.get(0), Some(Value::Int(1))));
        assert!(matches!(row.get(1), Some(Value::String(s)) if s == "alice"));
    }

    #[test]
    fn test_csv_serialize_basic() {
        let schema = test_schema();
        let row = Row::new(vec![
            Value::Int(42),
            Value::String("bob".into()),
            Value::Double(3.14),
        ]);
        let s = SerdeFormat::Csv.serialize_row(&row, &schema).unwrap();
        assert_eq!(s, "42,bob,3.14");
    }

    #[test]
    fn test_csv_round_trip() {
        let schema = test_schema();
        let row = Row::new(vec![
            Value::Int(7),
            Value::String("charlie".into()),
            Value::Double(2.718),
        ]);
        let serialized = SerdeFormat::Csv.serialize_row(&row, &schema).unwrap();
        let deserialized = SerdeFormat::Csv
            .deserialize_row(&serialized, &schema)
            .unwrap();
        assert!(matches!(deserialized.get(0), Some(Value::Int(7))));
        assert!(
            matches!(deserialized.get(1), Some(Value::String(s)) if s == "charlie")
        );
    }

    #[test]
    fn test_csv_quoted_fields() {
        let schema = Schema::new(vec![
            ("a".into(), DataType::String),
            ("b".into(), DataType::String),
        ]);
        let line = r#""hello, world","say ""hi"""#;
        let row = SerdeFormat::Csv.deserialize_row(line, &schema).unwrap();
        assert!(matches!(row.get(0), Some(Value::String(s)) if s == "hello, world"));
        assert!(matches!(row.get(1), Some(Value::String(s)) if s == r#"say "hi""#));
    }

    #[test]
    fn test_csv_null_handling() {
        let schema = test_schema();
        let line = "1,,";
        let row = SerdeFormat::Csv.deserialize_row(line, &schema).unwrap();
        assert!(matches!(row.get(0), Some(Value::Int(1))));
        assert!(matches!(row.get(1), Some(Value::Null))); // empty string field -> Null
        assert!(matches!(row.get(2), Some(Value::Null)));
    }

    #[test]
    fn test_csv_embedded_comma_round_trip() {
        let schema = Schema::new(vec![
            ("a".into(), DataType::String),
            ("b".into(), DataType::Int),
        ]);
        let row = Row::new(vec![
            Value::String("hello, world".into()),
            Value::Int(42),
        ]);
        let serialized = SerdeFormat::Csv.serialize_row(&row, &schema).unwrap();
        assert!(serialized.contains('"')); // must be quoted
        let deserialized = SerdeFormat::Csv
            .deserialize_row(&serialized, &schema)
            .unwrap();
        assert!(
            matches!(deserialized.get(0), Some(Value::String(s)) if s == "hello, world")
        );
        assert!(matches!(deserialized.get(1), Some(Value::Int(42))));
    }

    #[test]
    fn test_format_from_name() {
        assert!(matches!(SerdeFormat::from_name("json"), Ok(SerdeFormat::Json)));
        assert!(matches!(SerdeFormat::from_name("CSV"), Ok(SerdeFormat::Csv)));
        assert!(SerdeFormat::from_name("xml").is_err());
    }
}
