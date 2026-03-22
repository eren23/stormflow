pub mod serde_format;
pub mod sources;
pub mod sinks;

use std::collections::HashMap;

use stormflow_core::{Result, Schema, Sink, Source, StormFlowError};

use serde_format::SerdeFormat;
use sources::{FileSource, HttpSource, StdinSource, TcpSource};
use sinks::{FileSink, HttpWebhookSink, StdoutSink, TcpSink};

/// Central registry that creates source and sink instances by name.
pub struct ConnectorRegistry;

impl ConnectorRegistry {
    /// Create a source by connector name.
    ///
    /// Supported names: `"file"`, `"stdin"`, `"tcp"`, `"http"`.
    ///
    /// Properties:
    /// - `path` (file): file path
    /// - `format`: `"json"` or `"csv"` (default `"json"`)
    /// - `addr` (tcp/http): bind address, e.g. `"127.0.0.1:9000"`
    /// - `event_time_col`: optional column name for event-time extraction
    pub fn create_source(
        name: &str,
        schema: Schema,
        properties: &HashMap<String, String>,
    ) -> Result<Box<dyn Source>> {
        let format = Self::get_format(properties)?;
        let event_time_col = properties.get("event_time_col").cloned();

        match name {
            "file" => {
                let path = Self::require_prop(properties, "path")?;
                let mut src = FileSource::new(path, format, schema);
                if let Some(col) = &event_time_col {
                    src = src.with_event_time_col(col);
                }
                Ok(Box::new(src))
            }
            "stdin" => {
                let mut src = StdinSource::new(format, schema);
                if let Some(col) = &event_time_col {
                    src = src.with_event_time_col(col);
                }
                Ok(Box::new(src))
            }
            "tcp" => {
                let addr = Self::require_prop(properties, "addr")?;
                let mut src = TcpSource::new(addr, format, schema);
                if let Some(col) = &event_time_col {
                    src = src.with_event_time_col(col);
                }
                Ok(Box::new(src))
            }
            "http" => {
                let addr = Self::require_prop(properties, "addr")?;
                let mut src = HttpSource::new(addr, format, schema);
                if let Some(col) = &event_time_col {
                    src = src.with_event_time_col(col);
                }
                Ok(Box::new(src))
            }
            other => Err(StormFlowError::ConfigError(format!(
                "unknown source connector: '{}'",
                other
            ))),
        }
    }

    /// Create a sink by connector name.
    ///
    /// Supported names: `"file"`, `"stdout"`, `"tcp"`, `"http"`.
    ///
    /// Properties:
    /// - `path` (file): file path
    /// - `format`: `"json"` or `"csv"` (default `"json"`)
    /// - `addr` (tcp): remote address, e.g. `"127.0.0.1:9000"`
    /// - `url` (http): webhook URL, e.g. `"http://localhost:8080/ingest"`
    /// - `batch_size` (http): records per POST (default `"100"`)
    pub fn create_sink(
        name: &str,
        schema: Schema,
        properties: &HashMap<String, String>,
    ) -> Result<Box<dyn Sink>> {
        let format = Self::get_format(properties)?;

        match name {
            "file" => {
                let path = Self::require_prop(properties, "path")?;
                Ok(Box::new(FileSink::new(path, format, schema)))
            }
            "stdout" => Ok(Box::new(StdoutSink::new(format, schema))),
            "tcp" => {
                let addr = Self::require_prop(properties, "addr")?;
                Ok(Box::new(TcpSink::new(addr, format, schema)))
            }
            "http" => {
                let url = Self::require_prop(properties, "url")?;
                let batch_size: usize = properties
                    .get("batch_size")
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(100);
                Ok(Box::new(HttpWebhookSink::new(
                    url, format, schema, batch_size,
                )?))
            }
            other => Err(StormFlowError::ConfigError(format!(
                "unknown sink connector: '{}'",
                other
            ))),
        }
    }

    fn get_format(properties: &HashMap<String, String>) -> Result<SerdeFormat> {
        match properties.get("format") {
            Some(f) => SerdeFormat::from_name(f),
            None => Ok(SerdeFormat::Json),
        }
    }

    fn require_prop(properties: &HashMap<String, String>, key: &str) -> Result<String> {
        properties
            .get(key)
            .cloned()
            .ok_or_else(|| StormFlowError::ConfigError(format!("missing required property: '{}'", key)))
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use stormflow_core::{DataType, Row, Schema, StreamEvent, Value};
    use std::collections::HashMap;
    use std::io::{Write, BufRead, BufReader};
    use std::net::{TcpListener, TcpStream};
    use std::thread;
    use std::time::Duration;

    fn test_schema() -> Schema {
        Schema::new(vec![
            ("id".to_string(), DataType::Int),
            ("name".to_string(), DataType::String),
            ("score".to_string(), DataType::Double),
        ])
    }

    fn props(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    // -----------------------------------------------------------------------
    // Serde round-trip tests (already 13 in serde_format.rs, adding more here)
    // -----------------------------------------------------------------------

    #[test]
    fn test_json_serialize_null_values() {
        let schema = test_schema();
        let row = Row::new(vec![Value::Null, Value::Null, Value::Null]);
        let s = SerdeFormat::Json.serialize_row(&row, &schema).unwrap();
        assert!(s.contains("null"));
    }

    #[test]
    fn test_csv_serialize_null_as_empty() {
        let schema = test_schema();
        let row = Row::new(vec![Value::Int(1), Value::Null, Value::Double(2.0)]);
        let s = SerdeFormat::Csv.serialize_row(&row, &schema).unwrap();
        assert_eq!(s, "1,,2");
    }

    // -----------------------------------------------------------------------
    // File source/sink tests (with tempfile)
    // -----------------------------------------------------------------------

    #[test]
    fn test_file_source_json() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.jsonl");
        std::fs::write(
            &path,
            r#"{"id":1,"name":"alice","score":9.5}
{"id":2,"name":"bob","score":8.0}
"#,
        )
        .unwrap();

        let mut src = FileSource::new(
            path.to_str().unwrap().to_string(),
            SerdeFormat::Json,
            test_schema(),
        );
        src.open().unwrap();

        let e1 = src.next().unwrap().unwrap();
        assert!(e1.is_data());
        if let StreamEvent::Data { row, .. } = e1 {
            assert!(matches!(row.get(0), Some(Value::Int(1))));
        }

        let e2 = src.next().unwrap().unwrap();
        assert!(e2.is_data());

        assert!(src.next().unwrap().is_none()); // EOF
        src.close().unwrap();
    }

    #[test]
    fn test_file_source_csv() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("data.csv");
        std::fs::write(&path, "1,alice,9.5\n2,bob,8.0\n").unwrap();

        let mut src = FileSource::new(
            path.to_str().unwrap().to_string(),
            SerdeFormat::Csv,
            test_schema(),
        );
        src.open().unwrap();

        let e1 = src.next().unwrap().unwrap();
        if let StreamEvent::Data { row, .. } = e1 {
            assert!(matches!(row.get(1), Some(Value::String(s)) if s == "alice"));
        }

        src.close().unwrap();
    }

    #[test]
    fn test_file_sink_json() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("output.jsonl");

        let mut sink = FileSink::new(
            path.to_str().unwrap().to_string(),
            SerdeFormat::Json,
            test_schema(),
        );
        sink.open().unwrap();
        sink.write(StreamEvent::data(
            Row::new(vec![
                Value::Int(1),
                Value::String("alice".into()),
                Value::Double(9.5),
            ]),
            1000,
        ))
        .unwrap();
        sink.close().unwrap();

        let contents = std::fs::read_to_string(&path).unwrap();
        assert!(contents.contains("\"id\":1"));
        assert!(contents.contains("\"name\":\"alice\""));
    }

    #[test]
    fn test_file_source_sink_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("round_trip.jsonl");
        let schema = test_schema();

        // Write
        let mut sink = FileSink::new(
            path.to_str().unwrap().to_string(),
            SerdeFormat::Json,
            schema.clone(),
        );
        sink.open().unwrap();
        for i in 0..5 {
            sink.write(StreamEvent::data(
                Row::new(vec![
                    Value::Int(i),
                    Value::String(format!("user_{}", i)),
                    Value::Double(i as f64 * 1.1),
                ]),
                1000 + i as i64,
            ))
            .unwrap();
        }
        sink.close().unwrap();

        // Read back
        let mut src = FileSource::new(
            path.to_str().unwrap().to_string(),
            SerdeFormat::Json,
            schema,
        );
        src.open().unwrap();
        let mut count = 0;
        while let Some(_) = src.next().unwrap() {
            count += 1;
        }
        assert_eq!(count, 5);
        src.close().unwrap();
    }

    #[test]
    fn test_file_source_byte_offset() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("offset.jsonl");
        std::fs::write(
            &path,
            r#"{"id":1,"name":"a","score":1.0}
{"id":2,"name":"b","score":2.0}
"#,
        )
        .unwrap();

        let mut src = FileSource::new(
            path.to_str().unwrap().to_string(),
            SerdeFormat::Json,
            test_schema(),
        );
        src.open().unwrap();
        assert_eq!(src.byte_offset(), 0);

        src.next().unwrap().unwrap();
        let offset1 = src.byte_offset();
        assert!(offset1 > 0);

        src.next().unwrap().unwrap();
        let offset2 = src.byte_offset();
        assert!(offset2 > offset1);

        src.close().unwrap();
    }

    #[test]
    fn test_file_source_event_time_col() {
        let schema = Schema::new(vec![
            ("ts".to_string(), DataType::Timestamp),
            ("val".to_string(), DataType::Int),
        ]);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ts.jsonl");
        std::fs::write(&path, r#"{"ts":1700000000,"val":42}"#).unwrap();

        let mut src = FileSource::new(
            path.to_str().unwrap().to_string(),
            SerdeFormat::Json,
            schema,
        )
        .with_event_time_col("ts");
        src.open().unwrap();

        if let Some(StreamEvent::Data { timestamp, .. }) = src.next().unwrap() {
            assert_eq!(timestamp, 1700000000);
        } else {
            panic!("expected data event");
        }
        src.close().unwrap();
    }

    #[test]
    fn test_file_sink_commit_offset() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("commit.jsonl");

        let mut sink = FileSink::new(
            path.to_str().unwrap().to_string(),
            SerdeFormat::Json,
            test_schema(),
        );
        sink.open().unwrap();
        assert_eq!(sink.committed_offset(), 0);

        sink.write(StreamEvent::data(
            Row::new(vec![Value::Int(1), Value::String("a".into()), Value::Double(1.0)]),
            1000,
        ))
        .unwrap();

        assert!(sink.write_offset() > 0);
        assert_eq!(sink.committed_offset(), 0);

        sink.commit().unwrap();
        assert_eq!(sink.committed_offset(), sink.write_offset());

        sink.close().unwrap();
    }

    // -----------------------------------------------------------------------
    // TCP tests (localhost)
    // -----------------------------------------------------------------------

    #[test]
    fn test_tcp_source_basic() {
        let schema = test_schema();
        let mut src = TcpSource::new("127.0.0.1:0".to_string(), SerdeFormat::Json, schema);
        src.open().unwrap();

        // Get the actual bound port
        let addr = src.local_addr().unwrap();

        // Send data from a client thread
        let handle = thread::spawn(move || {
            thread::sleep(Duration::from_millis(50));
            let mut stream = TcpStream::connect(addr).unwrap();
            writeln!(stream, r#"{{"id":1,"name":"alice","score":9.5}}"#).unwrap();
            stream.flush().unwrap();
        });

        // Read with retries (non-blocking source)
        let mut event = None;
        for _ in 0..50 {
            if let Some(e) = src.next().unwrap() {
                event = Some(e);
                break;
            }
            thread::sleep(Duration::from_millis(20));
        }
        assert!(event.is_some());
        if let Some(StreamEvent::Data { row, .. }) = event {
            assert!(matches!(row.get(0), Some(Value::Int(1))));
        }

        handle.join().unwrap();
        src.close().unwrap();
    }

    #[test]
    fn test_tcp_sink_basic() {
        // Start a listener to receive data
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let recv_handle = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let reader = BufReader::new(stream);
            let lines: Vec<String> = reader.lines().take(2).map(|l| l.unwrap()).collect();
            lines
        });

        let schema = test_schema();
        let mut sink = TcpSink::new(addr.to_string(), SerdeFormat::Json, schema);
        sink.open().unwrap();

        sink.write(StreamEvent::data(
            Row::new(vec![Value::Int(1), Value::String("a".into()), Value::Double(1.0)]),
            1000,
        ))
        .unwrap();
        sink.write(StreamEvent::data(
            Row::new(vec![Value::Int(2), Value::String("b".into()), Value::Double(2.0)]),
            2000,
        ))
        .unwrap();
        sink.close().unwrap();

        let lines = recv_handle.join().unwrap();
        assert_eq!(lines.len(), 2);
        assert!(lines[0].contains("\"id\":1"));
        assert!(lines[1].contains("\"id\":2"));
    }

    #[test]
    fn test_tcp_round_trip() {
        let schema = test_schema();

        // Source listens
        let mut src = TcpSource::new("127.0.0.1:0".to_string(), SerdeFormat::Json, schema.clone());
        src.open().unwrap();
        let src_addr = src.local_addr().unwrap();

        // Sink connects and writes
        let send_handle = thread::spawn(move || {
            thread::sleep(Duration::from_millis(50));
            let mut sink = TcpSink::new(src_addr.to_string(), SerdeFormat::Json, schema);
            sink.open().unwrap();
            sink.write(StreamEvent::data(
                Row::new(vec![Value::Int(99), Value::String("test".into()), Value::Double(3.14)]),
                5000,
            ))
            .unwrap();
            sink.close().unwrap();
        });

        let mut event = None;
        for _ in 0..50 {
            if let Some(e) = src.next().unwrap() {
                event = Some(e);
                break;
            }
            thread::sleep(Duration::from_millis(20));
        }

        assert!(event.is_some());
        if let Some(StreamEvent::Data { row, .. }) = event {
            assert!(matches!(row.get(0), Some(Value::Int(99))));
            assert!(matches!(row.get(1), Some(Value::String(s)) if s == "test"));
        }

        send_handle.join().unwrap();
        src.close().unwrap();
    }

    #[test]
    fn test_tcp_source_multiple_lines() {
        let schema = test_schema();
        let mut src = TcpSource::new("127.0.0.1:0".to_string(), SerdeFormat::Csv, schema);
        src.open().unwrap();
        let addr = src.local_addr().unwrap();

        let handle = thread::spawn(move || {
            thread::sleep(Duration::from_millis(50));
            let mut stream = TcpStream::connect(addr).unwrap();
            writeln!(stream, "1,alice,9.5").unwrap();
            writeln!(stream, "2,bob,8.0").unwrap();
            stream.flush().unwrap();
        });

        let mut count = 0;
        for _ in 0..100 {
            if let Some(_) = src.next().unwrap() {
                count += 1;
                if count >= 2 {
                    break;
                }
            }
            thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(count, 2);

        handle.join().unwrap();
        src.close().unwrap();
    }

    #[test]
    fn test_tcp_sink_csv_format() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let recv_handle = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let reader = BufReader::new(stream);
            reader.lines().next().unwrap().unwrap()
        });

        let schema = test_schema();
        let mut sink = TcpSink::new(addr.to_string(), SerdeFormat::Csv, schema);
        sink.open().unwrap();
        sink.write(StreamEvent::data(
            Row::new(vec![Value::Int(42), Value::String("hello".into()), Value::Double(1.5)]),
            1000,
        ))
        .unwrap();
        sink.close().unwrap();

        let line = recv_handle.join().unwrap();
        assert_eq!(line, "42,hello,1.5");
    }

    // -----------------------------------------------------------------------
    // Connector registry tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_registry_create_file_source() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("reg.jsonl");
        std::fs::write(&path, r#"{"id":1,"name":"x","score":0.0}"#).unwrap();

        let p = props(&[("path", path.to_str().unwrap()), ("format", "json")]);
        let mut src = ConnectorRegistry::create_source("file", test_schema(), &p).unwrap();
        src.open().unwrap();
        assert!(src.next().unwrap().is_some());
        src.close().unwrap();
    }

    #[test]
    fn test_registry_create_file_sink() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("reg_out.jsonl");

        let p = props(&[("path", path.to_str().unwrap()), ("format", "json")]);
        let mut sink = ConnectorRegistry::create_sink("file", test_schema(), &p).unwrap();
        sink.open().unwrap();
        sink.write(StreamEvent::data(
            Row::new(vec![Value::Int(1), Value::String("a".into()), Value::Double(0.0)]),
            0,
        ))
        .unwrap();
        sink.close().unwrap();
        assert!(std::fs::read_to_string(&path).unwrap().contains("\"id\":1"));
    }

    #[test]
    fn test_registry_create_stdout_sink() {
        let p = props(&[("format", "json")]);
        let sink = ConnectorRegistry::create_sink("stdout", test_schema(), &p);
        assert!(sink.is_ok());
    }

    #[test]
    fn test_registry_create_stdin_source() {
        let p = props(&[("format", "json")]);
        let src = ConnectorRegistry::create_source("stdin", test_schema(), &p);
        assert!(src.is_ok());
    }

    #[test]
    fn test_registry_unknown_source() {
        let p = props(&[]);
        let result = ConnectorRegistry::create_source("kafka", test_schema(), &p);
        assert!(result.is_err());
    }

    #[test]
    fn test_registry_unknown_sink() {
        let p = props(&[]);
        let result = ConnectorRegistry::create_sink("redis", test_schema(), &p);
        assert!(result.is_err());
    }

    #[test]
    fn test_registry_missing_required_prop() {
        let p = props(&[("format", "json")]);
        // file source without path
        let result = ConnectorRegistry::create_source("file", test_schema(), &p);
        assert!(result.is_err());
    }

    #[test]
    fn test_registry_default_format() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("default_fmt.jsonl");
        std::fs::write(&path, r#"{"id":1,"name":"x","score":0.0}"#).unwrap();

        // No format specified — should default to JSON
        let p = props(&[("path", path.to_str().unwrap())]);
        let mut src = ConnectorRegistry::create_source("file", test_schema(), &p).unwrap();
        src.open().unwrap();
        assert!(src.next().unwrap().is_some());
        src.close().unwrap();
    }

    // -----------------------------------------------------------------------
    // Edge-case tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_empty_row() {
        let schema = Schema::new(vec![]);
        let row = Row::new(vec![]);
        let json = SerdeFormat::Json.serialize_row(&row, &schema).unwrap();
        assert_eq!(json, "{}");
        let csv = SerdeFormat::Csv.serialize_row(&row, &schema).unwrap();
        assert_eq!(csv, "");
    }

    #[test]
    fn test_special_characters_csv() {
        let schema = Schema::new(vec![
            ("a".into(), DataType::String),
            ("b".into(), DataType::String),
        ]);
        let row = Row::new(vec![
            Value::String("hello, world".into()),
            Value::String("she said \"hi\"".into()),
        ]);
        let serialized = SerdeFormat::Csv.serialize_row(&row, &schema).unwrap();
        let deserialized = SerdeFormat::Csv
            .deserialize_row(&serialized, &schema)
            .unwrap();
        assert!(matches!(deserialized.get(0), Some(Value::String(s)) if s == "hello, world"));
        assert!(matches!(deserialized.get(1), Some(Value::String(s)) if s == "she said \"hi\""));
    }

    #[test]
    fn test_unicode_json() {
        let schema = Schema::new(vec![("text".into(), DataType::String)]);
        let row = Row::new(vec![Value::String("héllo wörld 日本語".into())]);
        let s = SerdeFormat::Json.serialize_row(&row, &schema).unwrap();
        let parsed = SerdeFormat::Json.deserialize_row(&s, &schema).unwrap();
        assert!(matches!(parsed.get(0), Some(Value::String(s)) if s == "héllo wörld 日本語"));
    }

    #[test]
    fn test_large_values() {
        let schema = Schema::new(vec![
            ("big".into(), DataType::BigInt),
            ("dbl".into(), DataType::Double),
        ]);
        let row = Row::new(vec![
            Value::BigInt(i64::MAX),
            Value::Double(f64::MAX),
        ]);
        let s = SerdeFormat::Json.serialize_row(&row, &schema).unwrap();
        let parsed = SerdeFormat::Json.deserialize_row(&s, &schema).unwrap();
        assert!(matches!(parsed.get(0), Some(Value::BigInt(v)) if *v == i64::MAX));
    }

    #[test]
    fn test_null_only_row() {
        let schema = test_schema();
        let row = Row::new(vec![Value::Null, Value::Null, Value::Null]);

        // JSON round-trip
        let json_s = SerdeFormat::Json.serialize_row(&row, &schema).unwrap();
        let json_parsed = SerdeFormat::Json.deserialize_row(&json_s, &schema).unwrap();
        for i in 0..3 {
            assert!(matches!(json_parsed.get(i), Some(Value::Null)));
        }

        // CSV round-trip
        let csv_s = SerdeFormat::Csv.serialize_row(&row, &schema).unwrap();
        let csv_parsed = SerdeFormat::Csv.deserialize_row(&csv_s, &schema).unwrap();
        for i in 0..3 {
            assert!(matches!(csv_parsed.get(i), Some(Value::Null)));
        }
    }

    #[test]
    fn test_file_source_skip_blank_lines() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("blanks.jsonl");
        std::fs::write(
            &path,
            "\n\n{\"id\":1,\"name\":\"x\",\"score\":0.0}\n\n{\"id\":2,\"name\":\"y\",\"score\":1.0}\n\n",
        )
        .unwrap();

        let mut src = FileSource::new(
            path.to_str().unwrap().to_string(),
            SerdeFormat::Json,
            test_schema(),
        );
        src.open().unwrap();

        let e1 = src.next().unwrap().unwrap();
        assert!(e1.is_data());
        let e2 = src.next().unwrap().unwrap();
        assert!(e2.is_data());
        assert!(src.next().unwrap().is_none());
        src.close().unwrap();
    }

    #[test]
    fn test_sink_ignores_non_data_events() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("non_data.jsonl");

        let mut sink = FileSink::new(
            path.to_str().unwrap().to_string(),
            SerdeFormat::Json,
            test_schema(),
        );
        sink.open().unwrap();

        // Write watermark and checkpoint — should be silently ignored
        sink.write(StreamEvent::watermark(1000)).unwrap();
        sink.write(StreamEvent::checkpoint(1, 2000)).unwrap();
        sink.close().unwrap();

        let contents = std::fs::read_to_string(&path).unwrap();
        assert!(contents.is_empty());
    }

    #[test]
    fn test_csv_boolean_values() {
        let schema = Schema::new(vec![
            ("flag".into(), DataType::Boolean),
            ("name".into(), DataType::String),
        ]);
        let line = "true,hello";
        let row = SerdeFormat::Csv.deserialize_row(line, &schema).unwrap();
        assert!(matches!(row.get(0), Some(Value::Boolean(true))));

        let serialized = SerdeFormat::Csv.serialize_row(&row, &schema).unwrap();
        assert_eq!(serialized, "true,hello");
    }
}
