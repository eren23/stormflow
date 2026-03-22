# Swarm Goal

StormFlow — Distributed Stream Processing Engine in Rust

Build a complete stream processing engine for continuous SQL-like queries
over unbounded event streams. **StormFlow** provides a SQL-like DSL for
defining streaming pipelines, a DAG-based execution engine with
backpressure, windowed aggregation (tumbling, sliding, session),
exactly-once semantics via Chandy-Lamport checkpointing, pluggable I/O
connectors, and both library and server modes. Implemented as a Rust
workspace with seven crates, targeting ~18,000 lines with comprehensive
unit and integration tests.

---

## 0) Project Overview

StormFlow is a stream processing engine that lets users write SQL-like
continuous queries over event streams. Events flow through a DAG of
operators (filter, project, aggregate, join, window) with backpressure,
event-time processing, watermarks, and exactly-once checkpoint/recovery.

### Sample Query
```sql
-- Create an input stream of click events
CREATE STREAM clicks (
    user_id     STRING NOT NULL,
    page_url    STRING NOT NULL,
    referrer    STRING,
    event_time  TIMESTAMP NOT NULL,
    session_id  STRING NOT NULL
) WITH (
    connector = 'tcp',
    host = '0.0.0.0',
    port = '9001',
    format = 'json'
);

-- 5-minute tumbling window: page views per URL
CREATE VIEW page_counts AS
SELECT
    page_url,
    COUNT(*) AS view_count,
    COUNT(DISTINCT user_id) AS unique_users,
    MIN(event_time) AS window_start,
    MAX(event_time) AS window_end
FROM clicks
WINDOW TUMBLE(event_time, 5m)
GROUP BY page_url
HAVING COUNT(*) > 10
EMIT CHANGES
INTO page_analytics;

-- Session window: user session durations
CREATE VIEW user_sessions AS
SELECT
    user_id,
    session_id,
    COUNT(*) AS click_count,
    MIN(event_time) AS session_start,
    MAX(event_time) AS session_end,
    MAX(event_time) - MIN(event_time) AS duration_ms
FROM clicks
WINDOW SESSION(event_time, 30m)
GROUP BY user_id, session_id
EMIT FINAL;

-- Sliding window: 1-hour window sliding every 5 minutes
CREATE VIEW trending_pages AS
SELECT
    page_url,
    COUNT(*) AS hourly_views,
    AVG(CAST(duration_ms AS FLOAT)) AS avg_duration
FROM clicks
    INNER JOIN user_sessions
    WINDOW HOP(event_time, 1h, 5m)
    ON clicks.session_id = user_sessions.session_id
GROUP BY page_url
EMIT EARLY 1m;

-- Fraud detection: flag users with > 100 clicks in 1 minute
CREATE VIEW suspicious_activity AS
SELECT
    user_id,
    COUNT(*) AS click_burst,
    FIRST(page_url) AS first_page,
    LAST(page_url) AS last_page
FROM clicks
WINDOW TUMBLE(event_time, 1m)
GROUP BY user_id
HAVING COUNT(*) > 100
EMIT CHANGES;
```

### Architecture

```
                    ┌──────────────────────────────────────┐
                    │            StormFlow                  │
                    │                                      │
  SQL Text ───────►│  ┌───────┐  ┌────────┐  ┌─────────┐ │
                    │  │ Lexer │─►│ Parser │─►│ Planner │ │
                    │  └───────┘  └────────┘  └─────────┘ │
                    │                              │       │
                    │                     LogicalPlan      │
                    │                              │       │
                    │                     ┌────────▼─────┐ │
                    │                     │  Optimizer   │ │
                    │                     └────────┬─────┘ │
                    │                              │       │
                    │                     ┌────────▼─────┐ │
                    │                     │Physical Plan │ │
                    │                     │   Builder    │ │
                    │                     └────────┬─────┘ │
                    │                              │       │
                    │  ┌───────────────────────────▼─────┐ │
                    │  │        ExecutionDag              │ │
                    │  │  ┌──────┐  ┌──────┐  ┌───────┐ │ │
                    │  │  │Source│─►│Filter│─►│  Agg  │ │ │
                    │  │  └──────┘  └──────┘  └───┬───┘ │ │
                    │  │                          │     │ │
                    │  │                     ┌────▼───┐ │ │
                    │  │                     │  Sink  │ │ │
                    │  │                     └────────┘ │ │
                    │  └────────────────────────────────┘ │
                    └──────────────────────────────────────┘
```

### Crate Structure

```
stormflow/
├── Cargo.toml                          # Workspace root
├── Cargo.lock
├── README.md
├── examples/
│   ├── clickstream_analytics.sql
│   ├── fraud_detection.sql
│   ├── iot_aggregation.sql
│   ├── session_analysis.sql
│   └── join_enrichment.sql
│
├── crates/
│   ├── stormflow-core/                 # Core abstractions & types
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── types.rs
│   │       ├── error.rs
│   │       ├── event.rs
│   │       ├── operator.rs
│   │       ├── window.rs
│   │       ├── state.rs
│   │       ├── source.rs
│   │       ├── sink.rs
│   │       ├── catalog.rs
│   │       ├── time.rs
│   │       └── config.rs
│   │
│   ├── stormflow-dsl/                  # SQL-like DSL
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── lexer.rs
│   │       ├── token.rs
│   │       ├── parser.rs
│   │       ├── ast.rs
│   │       ├── planner.rs
│   │       ├── logical_plan.rs
│   │       ├── optimizer.rs
│   │       ├── type_checker.rs
│   │       └── udf.rs
│   │
│   ├── stormflow-engine/               # Execution engine
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── physical_plan.rs
│   │       ├── dag.rs
│   │       ├── executor.rs
│   │       ├── channel.rs
│   │       ├── operators/
│   │       │   ├── mod.rs
│   │       │   ├── filter.rs
│   │       │   ├── project.rs
│   │       │   ├── flatmap.rs
│   │       │   ├── aggregate.rs
│   │       │   ├── join.rs
│   │       │   ├── union_op.rs
│   │       │   └── watermark_gen.rs
│   │       ├── expression.rs
│   │       ├── aggregate_fn.rs
│   │       └── backpressure.rs
│   │
│   ├── stormflow-window/               # Windowing subsystem
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── tumbling.rs
│   │       ├── sliding.rs
│   │       ├── session.rs
│   │       ├── pane.rs
│   │       ├── trigger.rs
│   │       ├── evictor.rs
│   │       ├── watermark.rs
│   │       └── late_data.rs
│   │
│   ├── stormflow-state/                # State backend + checkpoint
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── memory.rs
│   │       ├── checkpoint.rs
│   │       ├── snapshot.rs
│   │       ├── wal.rs
│   │       ├── recovery.rs
│   │       └── barrier.rs
│   │
│   ├── stormflow-connectors/           # I/O connectors
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── sources/
│   │       │   ├── mod.rs
│   │       │   ├── file.rs
│   │       │   ├── stdin.rs
│   │       │   ├── tcp.rs
│   │       │   └── http.rs
│   │       ├── sinks/
│   │       │   ├── mod.rs
│   │       │   ├── file.rs
│   │       │   ├── stdout.rs
│   │       │   ├── tcp.rs
│   │       │   └── http.rs
│   │       └── serde_format.rs
│   │
│   ├── stormflow-server/               # HTTP + TCP server
│   │   ├── Cargo.toml
│   │   └── src/
│   │       ├── lib.rs
│   │       ├── http_api.rs
│   │       ├── tcp_ingest.rs
│   │       ├── job_manager.rs
│   │       ├── job_state.rs
│   │       └── wire.rs
│   │
│   └── stormflow-cli/                  # CLI binary
│       ├── Cargo.toml
│       └── src/
│           ├── main.rs
│           ├── commands/
│           │   ├── mod.rs
│           │   ├── run.rs
│           │   ├── submit.rs
│           │   ├── jobs.rs
│           │   ├── inspect.rs
│           │   └── checkpoint.rs
│           └── output.rs
│
└── tests/
    ├── integration/
    │   ├── end_to_end.rs
    │   ├── windowing_e2e.rs
    │   ├── checkpoint_recovery.rs
    │   ├── join_tests.rs
    │   └── server_api.rs
    └── benchmarks/
        ├── throughput.rs
        └── windowing_bench.rs
```

### Dependencies

```toml
# Workspace-level shared dependencies
[workspace.dependencies]
tokio = { version = "1", features = ["full"] }
serde = { version = "1", features = ["derive"] }
serde_json = "1"
bincode = "1"
crossbeam-channel = "0.5"
clap = { version = "4", features = ["derive"] }
crc32fast = "1"
csv = "1"
axum = "0.7"
hyper = { version = "1", features = ["full"] }
tracing = "0.1"
tracing-subscriber = "0.3"
criterion = { version = "0.5", features = ["html_reports"] }
tempfile = "3"
```

---

## 1) Core Types and Event Model

The `stormflow-core` crate provides all foundational types, error
handling, and the event model. Every other crate depends on this.

### Scalar Types

```rust
/// Supported column data types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DataType {
    Int,        // 64-bit signed integer
    Float,      // 64-bit IEEE 754
    String,     // UTF-8 string
    Bool,       // true / false
    Timestamp,  // Unix milliseconds (i64)
    Null,       // Absence of value
}

/// A runtime value.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Int(i64),
    Float(f64),
    String(String),
    Bool(bool),
    Timestamp(i64),  // Unix millis
    Null,
}
```

### Value Arithmetic and Comparison

`Value` must implement the following operations via trait impls and
helper methods. All operations between incompatible types return
`StormFlowError::TypeError`.

```rust
impl Value {
    /// Arithmetic: +, -, *, /, %
    /// Int op Int -> Int
    /// Float op Float -> Float
    /// Int op Float -> Float (promote Int)
    /// Timestamp - Timestamp -> Int (duration in millis)
    /// Timestamp + Int -> Timestamp
    /// String + String -> String (concatenation for + only)
    pub fn add(&self, other: &Value) -> Result<Value>;
    pub fn sub(&self, other: &Value) -> Result<Value>;
    pub fn mul(&self, other: &Value) -> Result<Value>;
    pub fn div(&self, other: &Value) -> Result<Value>;
    pub fn rem(&self, other: &Value) -> Result<Value>;

    /// Comparison: =, !=, <, >, <=, >=
    /// Works across all types that share the same DataType.
    /// Null compared to anything yields Null (SQL tri-value logic).
    pub fn eq_val(&self, other: &Value) -> Value;   // -> Bool or Null
    pub fn neq_val(&self, other: &Value) -> Value;
    pub fn lt_val(&self, other: &Value) -> Value;
    pub fn gt_val(&self, other: &Value) -> Value;
    pub fn lte_val(&self, other: &Value) -> Value;
    pub fn gte_val(&self, other: &Value) -> Value;

    /// Logical: AND, OR, NOT
    /// Only valid on Bool values. Null propagates.
    pub fn and_val(&self, other: &Value) -> Value;
    pub fn or_val(&self, other: &Value) -> Value;
    pub fn not_val(&self) -> Value;

    /// Type coercion
    pub fn coerce_to(&self, target: DataType) -> Result<Value>;

    /// Returns the DataType of this value
    pub fn data_type(&self) -> DataType;

    /// Returns true if this value is Null
    pub fn is_null(&self) -> bool;

    /// Returns true if this value is truthy (Bool(true), non-zero Int, non-empty String)
    pub fn is_truthy(&self) -> bool;
}
```

### Schema and Row

```rust
/// A named, typed column.
#[derive(Debug, Clone, PartialEq)]
pub struct Field {
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
}

/// Schema for a stream or intermediate result.
#[derive(Debug, Clone, PartialEq)]
pub struct Schema {
    pub fields: Vec<Field>,
}

impl Schema {
    /// Number of fields.
    pub fn len(&self) -> usize;

    /// Look up field index by name (case-insensitive).
    pub fn index_of(&self, name: &str) -> Option<usize>;

    /// Get field by index.
    pub fn field(&self, index: usize) -> Option<&Field>;

    /// Validate that a Row conforms to this schema.
    /// Checks: correct number of values, type compatibility,
    /// non-null constraint.
    pub fn validate_row(&self, row: &Row) -> Result<()>;

    /// Merge two schemas (for joins). Returns error on name collision
    /// unless qualified with table alias.
    pub fn merge(&self, other: &Schema) -> Result<Schema>;
}

/// A single event/record in a stream.
#[derive(Debug, Clone)]
pub struct Row {
    pub values: Vec<Value>,
    pub event_time: i64,  // Unix millis — set by source or expression
}

impl Row {
    /// Get value at column index.
    pub fn get(&self, index: usize) -> Option<&Value>;

    /// Project a subset of columns by index.
    pub fn project(&self, indices: &[usize]) -> Row;

    /// Append another row's values (for joins).
    pub fn concat(&self, other: &Row) -> Row;
}
```

### Event Model

```rust
/// Events flowing through the execution DAG.
#[derive(Debug, Clone)]
pub enum StreamEvent {
    /// A data record.
    Data(Row),

    /// Watermark: no event with event_time < timestamp will arrive
    /// (except late data within allowed lateness).
    Watermark(Watermark),

    /// Checkpoint barrier for exactly-once snapshots.
    Barrier(CheckpointBarrier),

    /// End of stream signal. Source is exhausted.
    End,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Watermark {
    pub timestamp: i64,  // Unix millis
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointBarrier {
    pub checkpoint_id: u64,
    pub timestamp: i64,
}
```

### Error Types

```rust
/// Unified error type for all StormFlow operations.
#[derive(Debug, Clone)]
pub enum StormFlowError {
    /// Lexer error: unexpected character, unterminated string, etc.
    LexError { message: String, line: usize, col: usize },

    /// Parser error: unexpected token, missing clause, etc.
    ParseError { message: String, line: usize, col: usize },

    /// Type error: incompatible types in expression, schema mismatch.
    TypeError { message: String },

    /// Plan error: unknown stream, ambiguous column, invalid window spec.
    PlanError { message: String },

    /// Execution error: operator panic, channel closed, timeout.
    ExecutionError { message: String },

    /// I/O error: file not found, connection refused, parse failure.
    IoError { message: String },

    /// Checkpoint error: snapshot failed, WAL corruption, recovery failed.
    CheckpointError { message: String },

    /// Configuration error: invalid config value, missing required field.
    ConfigError { message: String },

    /// Server error: bind failure, protocol error.
    ServerError { message: String },
}

pub type Result<T> = std::result::Result<T, StormFlowError>;
```

### Time Utilities

```rust
/// Event-time vs processing-time semantics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimeCharacteristic {
    EventTime,
    ProcessingTime,
}

/// Parse human-readable duration strings.
/// "5s" -> 5000, "1m" -> 60000, "2h" -> 7200000, "1d" -> 86400000
pub fn parse_duration_ms(s: &str) -> Result<u64>;

/// Format milliseconds as human-readable: 65000 -> "1m 5s"
pub fn format_duration(ms: u64) -> String;

/// Current wall-clock time in Unix millis.
pub fn now_millis() -> i64;
```

### Configuration

```rust
/// Top-level engine configuration.
#[derive(Debug, Clone)]
pub struct EngineConfig {
    /// Event-time or processing-time semantics (default: EventTime).
    pub time_characteristic: TimeCharacteristic,

    /// Maximum allowed lateness for late events (millis, default: 0).
    pub allowed_lateness_ms: u64,

    /// Channel buffer capacity between operators (default: 1024).
    pub channel_capacity: usize,

    /// Checkpoint interval in milliseconds (default: 30000 = 30s).
    pub checkpoint_interval_ms: u64,

    /// Directory for checkpoint storage (default: "./checkpoints").
    pub checkpoint_dir: String,

    /// Maximum number of retained checkpoints (default: 3).
    pub max_retained_checkpoints: usize,

    /// Enable WAL (default: true).
    pub wal_enabled: bool,
}

impl Default for EngineConfig {
    fn default() -> Self {
        EngineConfig {
            time_characteristic: TimeCharacteristic::EventTime,
            allowed_lateness_ms: 0,
            channel_capacity: 1024,
            checkpoint_interval_ms: 30_000,
            checkpoint_dir: "./checkpoints".to_string(),
            max_retained_checkpoints: 3,
            wal_enabled: true,
        }
    }
}
```

### Catalog

```rust
/// Registry of known streams, views, and UDFs.
#[derive(Debug, Clone, Default)]
pub struct Catalog {
    pub streams: HashMap<String, StreamDefinition>,
    pub views: HashMap<String, ViewDefinition>,
    pub udfs: HashMap<String, UdfSignature>,
}

#[derive(Debug, Clone)]
pub struct StreamDefinition {
    pub name: String,
    pub schema: Schema,
    pub connector_properties: HashMap<String, String>,
}

#[derive(Debug, Clone)]
pub struct ViewDefinition {
    pub name: String,
    pub query: String,         // Original SQL text
    pub output_schema: Schema, // Inferred schema
    pub materialized: bool,
}

#[derive(Debug, Clone)]
pub struct UdfSignature {
    pub name: String,
    pub param_types: Vec<DataType>,
    pub return_type: DataType,
}

impl Catalog {
    pub fn register_stream(&mut self, def: StreamDefinition) -> Result<()>;
    pub fn register_view(&mut self, def: ViewDefinition) -> Result<()>;
    pub fn register_udf(&mut self, sig: UdfSignature) -> Result<()>;
    pub fn get_stream(&self, name: &str) -> Option<&StreamDefinition>;
    pub fn get_view(&self, name: &str) -> Option<&ViewDefinition>;
    pub fn resolve_column(&self, table: &str, column: &str) -> Result<(usize, DataType)>;
}
```

### Requirements
- All types must derive `Debug` and `Clone`
- `Value` comparison must implement SQL tri-value logic (NULL propagation)
- `Schema::validate_row` must check field count, type compatibility, and
  NOT NULL constraints
- All error types must include enough context for useful error messages
- Unit tests: value arithmetic (20+), schema validation (10+), event
  construction (5+), time parsing (10+), catalog operations (10+)

---

## 2) Trait Definitions

These traits define the contracts between crates. Workers implementing
different crates must code against these exact signatures.

### Operator Trait

```rust
use crate::event::StreamEvent;
use std::any::Any;

pub type OperatorId = u32;

/// Core trait for all stream processing operators.
/// Each operator receives events, processes them, and produces output events.
pub trait Operator: Send + Sync {
    /// Process a single input event. Returns zero or more output events.
    ///
    /// For Data events: apply the operator logic (filter, project, etc.)
    /// For Watermark events: typically forward, may trigger window firing
    /// For Barrier events: handled by executor (not operator)
    /// For End events: flush any buffered state, forward End
    fn process(
        &mut self,
        event: StreamEvent,
        state: &mut dyn StateBackend,
    ) -> Vec<StreamEvent>;

    /// Called when the watermark advances. Used for:
    /// - Firing windows whose end time <= watermark
    /// - Emitting late-data side output
    /// - Cleaning up expired state
    fn on_watermark(
        &mut self,
        watermark: i64,
        state: &mut dyn StateBackend,
    ) -> Vec<StreamEvent>;

    /// Snapshot operator-local state for checkpointing.
    /// Must capture everything needed to resume processing.
    fn snapshot(&self) -> Box<dyn Any + Send>;

    /// Restore operator-local state from a snapshot.
    fn restore(&mut self, snapshot: Box<dyn Any + Send>);

    /// Human-readable name for DAG visualization and logging.
    fn name(&self) -> &str;

    /// Number of input channels this operator expects.
    /// Default is 1. Join/Union operators return 2.
    fn num_inputs(&self) -> usize { 1 }
}
```

### Source Trait

```rust
use crate::event::StreamEvent;
use crate::types::Schema;

/// A source produces events from an external system.
pub trait Source: Send {
    /// Schema of events produced by this source.
    fn schema(&self) -> &Schema;

    /// Read the next event. Returns None when the source is exhausted.
    /// Blocking: may wait for data to arrive.
    fn next(&mut self) -> Option<StreamEvent>;

    /// Checkpoint the current read position for exactly-once recovery.
    /// Returns opaque bytes that can be passed to `restore`.
    fn checkpoint(&self) -> Vec<u8>;

    /// Restore read position from checkpoint bytes.
    fn restore(&mut self, checkpoint: &[u8]);

    /// Name of the source connector (e.g., "file", "tcp", "http").
    fn connector_name(&self) -> &str;
}
```

### Sink Trait

```rust
use crate::event::StreamEvent;

/// A sink writes processed events to an external system.
pub trait Sink: Send {
    /// Write one event to the sink. May buffer internally.
    fn write(&mut self, event: &StreamEvent) -> Result<()>;

    /// Flush all buffered data to the destination.
    fn flush(&mut self) -> Result<()>;

    /// Commit after a checkpoint barrier passes through.
    /// Makes all buffered output since the last commit visible atomically.
    /// This is the "two-phase commit" for exactly-once sinks.
    fn commit(&mut self, checkpoint_id: u64) -> Result<()>;

    /// Name of the sink connector (e.g., "file", "stdout", "tcp").
    fn connector_name(&self) -> &str;
}
```

### StateBackend Trait

```rust
/// Keyed state storage for operators.
/// Each operator gets its own logical namespace.
pub trait StateBackend: Send + Sync {
    /// Get a value by key from a named state store.
    fn get(&self, state_name: &str, key: &[u8]) -> Option<Vec<u8>>;

    /// Set a value by key in a named state store.
    fn set(&mut self, state_name: &str, key: &[u8], value: &[u8]);

    /// Delete a key from a named state store.
    fn delete(&mut self, state_name: &str, key: &[u8]);

    /// Iterate all (key, value) pairs in a named state store.
    /// If prefix is non-empty, only return keys starting with prefix.
    fn scan(&self, state_name: &str, prefix: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)>;

    /// Take a full snapshot for checkpointing. Returns serializable bytes.
    fn snapshot(&self) -> Vec<u8>;

    /// Restore full state from snapshot bytes.
    fn restore(&mut self, data: &[u8]);

    /// Flush pending WAL entries to disk.
    fn flush_wal(&mut self) -> Result<()>;

    /// Clear all state (used during testing and recovery).
    fn clear(&mut self);
}
```

### WindowAssigner Trait

```rust
pub type WindowId = u64;

/// Specification for a window type.
#[derive(Debug, Clone, PartialEq)]
pub enum WindowSpec {
    Tumbling { size_ms: u64 },
    Sliding { size_ms: u64, slide_ms: u64 },
    Session { gap_ms: u64 },
}

/// Assigns events to zero or more windows based on event time.
pub trait WindowAssigner: Send + Sync {
    /// Given an event's timestamp, return the window IDs it belongs to.
    fn assign_windows(&self, event_time: i64) -> Vec<WindowId>;

    /// Return (start_inclusive, end_exclusive) bounds for a window.
    fn get_window_bounds(&self, window_id: WindowId) -> (i64, i64);

    /// Whether this assigner supports dynamic window merging (session only).
    fn is_session(&self) -> bool { false }

    /// Merge overlapping windows. Only called for session windows.
    /// Returns the merged set of window IDs.
    fn merge_windows(&self, windows: &[WindowId]) -> Vec<WindowId> {
        windows.to_vec()
    }

    /// The WindowSpec that created this assigner.
    fn spec(&self) -> &WindowSpec;
}
```

### Trigger Trait

```rust
/// Result of a trigger check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TriggerResult {
    /// No action — keep accumulating.
    Continue,
    /// Fire the window (emit results), keep accumulating.
    Fire,
    /// Fire the window and purge accumulated state.
    FireAndPurge,
    /// Purge accumulated state without firing.
    Purge,
}

/// Determines when a window's contents should be emitted.
pub trait Trigger: Send + Sync {
    /// Called when an element is added to a window.
    fn on_element(&mut self, event_time: i64, window_id: WindowId) -> TriggerResult;

    /// Called when the watermark passes a window boundary.
    fn on_watermark(&mut self, watermark: i64, window_id: WindowId) -> TriggerResult;

    /// Called on processing-time timer fire.
    fn on_processing_time(&mut self, time: i64, window_id: WindowId) -> TriggerResult;

    /// Clear all state for a window (after purge or eviction).
    fn clear(&mut self, window_id: WindowId);

    /// Name for logging/debugging.
    fn name(&self) -> &str;
}
```

### Aggregate Function Traits

```rust
use crate::types::Value;

/// Factory for creating accumulator instances.
pub trait AggregateFunction: Send + Sync {
    /// Name of the aggregate (e.g., "COUNT", "SUM").
    fn name(&self) -> &str;

    /// Create a new accumulator in its initial state.
    fn create_accumulator(&self) -> Box<dyn AccumulatorState>;

    /// The return type given input types.
    fn return_type(&self, input_types: &[DataType]) -> Result<DataType>;
}

/// Mutable accumulator that aggregates values incrementally.
pub trait AccumulatorState: Send + Sync {
    /// Add a value to the accumulator.
    fn accumulate(&mut self, value: &Value);

    /// Remove a value from the accumulator (for sliding windows).
    fn retract(&mut self, value: &Value);

    /// Merge another accumulator's state into this one.
    fn merge(&mut self, other: &dyn AccumulatorState);

    /// Get the current aggregate result.
    fn result(&self) -> Value;

    /// Serialize accumulator state for checkpointing.
    fn snapshot(&self) -> Vec<u8>;

    /// Restore accumulator state from bytes.
    fn restore(&mut self, data: &[u8]);

    /// Reset to initial state.
    fn reset(&mut self);
}
```

### Requirements
- All traits must be object-safe (no `Self: Sized` unless methods have
  default impls)
- `Operator`, `StateBackend`, `WindowAssigner`, `Trigger`,
  `AggregateFunction` must be `Send + Sync`
- `Source` and `Sink` must be `Send`
- Unit tests with mock implementations of every trait (at least 5 tests
  per trait exercising each method)

---

## 3) Lexer

Hand-written scanner that tokenizes the SQL-like DSL into a flat token
stream. No regex, no parser-generator.

### Token Types (~48)

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TokenKind {
    // ── Literals ──
    IntLit,        // 42, 1_000, 0xFF (hex not required)
    FloatLit,      // 3.14, 1e10, 2.5e-3
    StringLit,     // 'hello world', 'it''s escaped'  (single-quoted, SQL-style)
    DurationLit,   // 5s, 1m, 2h, 1d

    // ── Identifier ──
    Ident,         // user_id, page_url, myStream

    // ── Keywords (30) ──
    Select, From, Where, Group, By, Having, As,
    Create, Stream, View, Materialized, Function,
    Window, Tumble, Hop, Session,
    Join, Inner, Left, Right, Outer, Full, On,
    Into, With, Emit, Changes, Final, Early, Late,
    And, Or, Not, In, Between, Like, Is, Null,
    Case, When, Then, Else, End,
    Cast, Distinct, Interval, Returns, Language,
    Int, Float, StringType, Bool, Timestamp,  // type keywords

    // ── Operators ──
    Plus,          // +
    Minus,         // -
    Star,          // *
    Slash,         // /
    Percent,       // %
    Eq,            // =
    Neq,           // != or <>
    Lt,            // <
    Gt,            // >
    Lte,           // <=
    Gte,           // >=
    Concat,        // ||

    // ── Delimiters ──
    LParen,        // (
    RParen,        // )
    Comma,         // ,
    Semicolon,     // ;
    Dot,           // .

    // ── Special ──
    Eof,
    Error,
}

/// Source location span.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span {
    pub start: usize,  // byte offset
    pub end: usize,    // byte offset (exclusive)
    pub line: usize,   // 1-based
    pub col: usize,    // 1-based (start column)
}

/// A lexed token with its kind, text, and location.
#[derive(Debug, Clone, PartialEq)]
pub struct Token {
    pub kind: TokenKind,
    pub lexeme: String,
    pub span: Span,
}
```

### Lexer Struct

```rust
pub struct Lexer<'a> {
    input: &'a str,
    chars: Vec<char>,       // Pre-collected for random access
    pos: usize,             // Current char index
    byte_offset: usize,
    line: usize,
    col: usize,
}

impl<'a> Lexer<'a> {
    pub fn new(input: &'a str) -> Self;

    /// Tokenize the entire input. Returns all tokens ending with Eof.
    /// Never panics — lexer errors produce Error tokens.
    pub fn tokenize(&mut self) -> Vec<Token>;
}
```

### Lexer Requirements

- **Single-pass**, character-by-character, no backtracking beyond 1 char
  lookahead
- **Track line, column, byte offset** for every token
- **SQL-style strings**: single-quoted, escape by doubling (`''`)
- **Duration literals**: digit+ followed by `s|m|h|d` with no space:
  `5s`, `30m`, `2h`, `1d`. These are distinct from `IntLit`.
- **Number literals**: integers and floats. Underscores as separators:
  `1_000_000`. Scientific notation for floats: `1e10`, `2.5e-3`.
- **Line comments**: `-- comment to end of line`
- **Whitespace**: spaces, tabs, newlines are skipped (not tokenized)
- **Case-insensitive keywords**: `SELECT`, `select`, `Select` all
  produce `TokenKind::Select`. Lexeme preserves original case.
- **Contextual tokens**: `*` is always `Star` (parser determines if it's
  "select all" vs multiplication)
- **Error recovery**: on unexpected character, emit `Error` token with
  the offending character and continue scanning
- **Idempotent**: same input always produces identical token stream

### Tests (40+ required)
- All keyword recognition (case-insensitive)
- Integer literals: `42`, `1_000`, `0`
- Float literals: `3.14`, `1e10`, `2.5e-3`, `1_000.5`
- String literals: `'hello'`, `'it''s'`, `''` (empty)
- Duration literals: `5s`, `30m`, `2h`, `1d`
- Operators: `=`, `!=`, `<>`, `<`, `>`, `<=`, `>=`, `||`, `+`, `-`,
  `*`, `/`, `%`
- Delimiters: `(`, `)`, `,`, `;`, `.`
- Identifiers: `foo`, `_bar`, `camelCase`, `table_123`
- Comments: `-- this is ignored`
- Error tokens: `@`, `#`, `$` produce Error tokens
- Multi-token sequences: full SQL statements
- Span accuracy: line/col numbers correct across multi-line input

---

## 4) Parser and AST

Hand-written recursive-descent parser with Pratt-style precedence
climbing for expressions. Produces a typed AST from the token stream.

### AST Node Types

```rust
/// Top-level statement.
#[derive(Debug, Clone)]
pub enum Statement {
    CreateStream(CreateStreamStmt),
    CreateView(CreateViewStmt),
    CreateFunction(CreateFunctionStmt),
    Select(SelectStmt),
}

#[derive(Debug, Clone)]
pub struct CreateStreamStmt {
    pub name: String,
    pub fields: Vec<FieldDef>,
    pub properties: Vec<Property>,
    pub span: Span,
}

#[derive(Debug, Clone)]
pub struct FieldDef {
    pub name: String,
    pub data_type: DataTypeAst,
    pub not_null: bool,
    pub span: Span,
}

#[derive(Debug, Clone, Copy)]
pub enum DataTypeAst {
    Int,
    Float,
    String,
    Bool,
    Timestamp,
}

#[derive(Debug, Clone)]
pub struct Property {
    pub key: String,
    pub value: String,   // Always string literal value
    pub span: Span,
}

#[derive(Debug, Clone)]
pub struct CreateViewStmt {
    pub name: String,
    pub materialized: bool,
    pub query: Box<SelectStmt>,
    pub span: Span,
}

#[derive(Debug, Clone)]
pub struct CreateFunctionStmt {
    pub name: String,
    pub params: Vec<(String, DataTypeAst)>,
    pub return_type: DataTypeAst,
    pub language: String,
    pub body: String,
    pub span: Span,
}

#[derive(Debug, Clone)]
pub struct SelectStmt {
    pub select_list: Vec<SelectItem>,
    pub from: FromClause,
    pub join: Option<JoinClause>,
    pub where_clause: Option<Box<Expr>>,
    pub group_by: Option<Vec<Box<Expr>>>,
    pub having: Option<Box<Expr>>,
    pub window: Option<WindowClause>,
    pub emit: Option<EmitClause>,
    pub into_table: Option<String>,
    pub span: Span,
}

#[derive(Debug, Clone)]
pub enum SelectItem {
    /// An expression with optional alias: `expr AS alias`
    Expr { expr: Box<Expr>, alias: Option<String> },
    /// Wildcard: `*`
    Wildcard,
}

#[derive(Debug, Clone)]
pub struct FromClause {
    pub table: String,
    pub alias: Option<String>,
    pub window: Option<WindowClause>,
    pub span: Span,
}

#[derive(Debug, Clone)]
pub struct JoinClause {
    pub join_type: JoinType,
    pub table: String,
    pub alias: Option<String>,
    pub window: Option<WindowClause>,
    pub on_condition: Box<Expr>,
    pub span: Span,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinType {
    Inner,
    Left,
    Right,
    FullOuter,
}

#[derive(Debug, Clone)]
pub enum WindowClause {
    Tumble {
        time_col: Box<Expr>,
        size: Duration,
        span: Span,
    },
    Hop {
        time_col: Box<Expr>,
        size: Duration,
        slide: Duration,
        span: Span,
    },
    Session {
        time_col: Box<Expr>,
        gap: Duration,
        span: Span,
    },
}

/// Parsed duration value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Duration {
    pub millis: u64,
}

#[derive(Debug, Clone)]
pub enum EmitClause {
    Changes,                // Default: emit on every watermark advance
    Final,                  // Only emit when window closes
    Early { interval: Duration },  // Periodic early results
    Late,                   // Re-emit on late data
}

/// Expression nodes.
#[derive(Debug, Clone)]
pub enum Expr {
    /// Column reference: `table.column` or just `column`
    Column { table: Option<String>, name: String, span: Span },

    /// Literal value
    Literal { value: LiteralValue, span: Span },

    /// Binary operation: `left op right`
    BinaryOp { left: Box<Expr>, op: BinaryOperator, right: Box<Expr>, span: Span },

    /// Unary operation: `-expr` or `NOT expr`
    UnaryOp { op: UnaryOperator, expr: Box<Expr>, span: Span },

    /// Function call: `COUNT(*)`, `SUM(amount)`, `AVG(DISTINCT price)`
    FunctionCall {
        name: String,
        args: Vec<Box<Expr>>,
        distinct: bool,
        span: Span,
    },

    /// CAST(expr AS type)
    Cast { expr: Box<Expr>, target_type: DataTypeAst, span: Span },

    /// CASE WHEN ... THEN ... ELSE ... END
    Case {
        conditions: Vec<(Box<Expr>, Box<Expr>)>,  // (when, then) pairs
        else_expr: Option<Box<Expr>>,
        span: Span,
    },

    /// IS NULL / IS NOT NULL
    IsNull { expr: Box<Expr>, negated: bool, span: Span },

    /// expr BETWEEN low AND high
    Between { expr: Box<Expr>, low: Box<Expr>, high: Box<Expr>, negated: bool, span: Span },

    /// expr LIKE pattern
    Like { expr: Box<Expr>, pattern: Box<Expr>, negated: bool, span: Span },

    /// expr IN (val1, val2, ...)
    InList { expr: Box<Expr>, list: Vec<Box<Expr>>, negated: bool, span: Span },

    /// Parenthesized expression
    Nested(Box<Expr>),

    /// Star expression (only valid in COUNT(*))
    Star { span: Span },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinaryOperator {
    Add, Sub, Mul, Div, Mod,
    Eq, Neq, Lt, Gt, Lte, Gte,
    And, Or,
    Concat,  // ||
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnaryOperator {
    Neg,   // -
    Not,   // NOT
}

#[derive(Debug, Clone, PartialEq)]
pub enum LiteralValue {
    Int(i64),
    Float(f64),
    String(String),
    Bool(bool),
    Null,
    Duration(Duration),
}
```

### Grammar (EBNF)

```ebnf
program          = { statement ";" } ;

statement        = create_stream
                 | create_view
                 | create_function
                 | select_stmt ;

create_stream    = "CREATE" "STREAM" ident "(" field_list ")"
                   [ "WITH" "(" property_list ")" ] ;

create_view      = "CREATE" [ "MATERIALIZED" ] "VIEW" ident "AS" select_stmt ;

create_function  = "CREATE" "FUNCTION" ident "(" [ param_list ] ")"
                   "RETURNS" data_type "LANGUAGE" string_lit
                   "AS" string_lit ;

select_stmt      = "SELECT" select_list
                   "FROM" from_clause
                   [ "WINDOW" window_spec ]
                   [ join_clause ]
                   [ "WHERE" expr ]
                   [ "GROUP" "BY" expr { "," expr } ]
                   [ "HAVING" expr ]
                   [ "EMIT" emit_clause ]
                   [ "INTO" ident ] ;

select_list      = select_item { "," select_item } ;
select_item      = "*" | expr [ "AS" ident ] ;

from_clause      = ident [ "AS" ident ] [ "WINDOW" window_spec ] ;

join_clause      = join_type "JOIN" ident [ "AS" ident ]
                   [ "WINDOW" window_spec ] "ON" expr ;
join_type        = "INNER"
                 | "LEFT" [ "OUTER" ]
                 | "RIGHT" [ "OUTER" ]
                 | "FULL" [ "OUTER" ] ;

window_spec      = "TUMBLE" "(" expr "," duration ")"
                 | "HOP" "(" expr "," duration "," duration ")"
                 | "SESSION" "(" expr "," duration ")" ;

emit_clause      = "CHANGES" | "FINAL" | "EARLY" duration | "LATE" ;

duration         = "INTERVAL" string_lit | duration_lit ;

expr             = or_expr ;
or_expr          = and_expr { "OR" and_expr } ;
and_expr         = not_expr { "AND" not_expr } ;
not_expr         = [ "NOT" ] comparison ;
comparison       = addition [ comp_op addition ]
                 | addition "IS" [ "NOT" ] "NULL"
                 | addition [ "NOT" ] "BETWEEN" addition "AND" addition
                 | addition [ "NOT" ] "LIKE" addition
                 | addition [ "NOT" ] "IN" "(" expr_list ")" ;
comp_op          = "=" | "!=" | "<>" | "<" | ">" | "<=" | ">=" ;
addition         = multiplication { ( "+" | "-" | "||" ) multiplication } ;
multiplication   = unary { ( "*" | "/" | "%" ) unary } ;
unary            = [ "-" | "NOT" ] primary ;
primary          = literal
                 | ident [ "." ident ]
                 | func_call
                 | "(" expr ")"
                 | "CASE" { "WHEN" expr "THEN" expr } [ "ELSE" expr ] "END"
                 | "CAST" "(" expr "AS" data_type ")"
                 | "*" ;

func_call        = ident "(" [ "DISTINCT" ] [ expr_list ] ")" ;
expr_list        = expr { "," expr } ;

field_list       = field_def { "," field_def } ;
field_def        = ident data_type [ "NOT" "NULL" ] ;
param_list       = ident data_type { "," ident data_type } ;
property_list    = property { "," property } ;
property         = ident "=" string_lit ;

data_type        = "INT" | "FLOAT" | "STRING" | "BOOL" | "TIMESTAMP" ;
literal          = int_lit | float_lit | string_lit | "TRUE" | "FALSE" | "NULL"
                 | duration_lit ;
```

### Parser API

```rust
pub struct Parser {
    tokens: Vec<Token>,
    pos: usize,
}

impl Parser {
    pub fn new(tokens: Vec<Token>) -> Self;

    /// Parse all statements from the token stream.
    pub fn parse(&mut self) -> Result<Vec<Statement>>;

    /// Parse a single expression (for testing).
    pub fn parse_expression(&mut self) -> Result<Expr>;
}
```

### Expression Precedence (lowest to highest)
1. OR
2. AND
3. NOT (prefix)
4. Comparison: `=`, `!=`, `<>`, `<`, `>`, `<=`, `>=`, IS NULL, BETWEEN, LIKE, IN
5. Addition: `+`, `-`, `||`
6. Multiplication: `*`, `/`, `%`
7. Unary: `-`, `NOT`
8. Primary: literals, columns, function calls, `CAST`, `CASE`, parenthesized

### Requirements
- Parser never panics — all errors are `ParseError` with line/col
- Expressions must respect precedence correctly
- `NOT` binds tighter than `AND`; `AND` binds tighter than `OR`
- Column references: `table.column` or bare `column` (resolved later by
  type checker)
- Window clause can appear on FROM or on JOIN table
- All AST nodes carry `Span` for error reporting downstream
- 50+ unit tests: one per grammar production, plus edge cases (nested
  expressions, multiple joins, empty select list rejected, etc.)

---

## 5) Type Checker and Logical Planner

Transforms the AST into a LogicalPlan (relational algebra tree) with
validated types. Also includes a basic query optimizer.

### Type Checker

```rust
pub struct TypeChecker<'a> {
    catalog: &'a Catalog,
}

impl<'a> TypeChecker<'a> {
    pub fn new(catalog: &'a Catalog) -> Self;

    /// Validate and annotate a SELECT statement.
    /// Resolves column references against catalog schemas.
    /// Infers expression types. Returns the output schema.
    pub fn check_select(&self, stmt: &SelectStmt) -> Result<TypedSelect>;

    /// Validate a CREATE STREAM statement.
    pub fn check_create_stream(&self, stmt: &CreateStreamStmt) -> Result<()>;
}

/// A SELECT with resolved types attached.
#[derive(Debug, Clone)]
pub struct TypedSelect {
    pub stmt: SelectStmt,
    pub output_schema: Schema,
    pub expr_types: HashMap<ExprId, DataType>,
}
```

### Type Checking Rules
- Column references must resolve against a registered stream or view
- If a table alias is used, columns must be qualified with the alias
- Aggregate functions (COUNT, SUM, AVG, MIN, MAX, FIRST, LAST) are only
  valid in SELECT or HAVING with GROUP BY
- Non-aggregate columns in SELECT must appear in GROUP BY
- Window time column must be of type Timestamp
- JOIN ON condition must produce Bool
- WHERE clause must produce Bool
- HAVING clause must produce Bool
- CAST must be between compatible types (e.g., no String->Bool)
- LIKE pattern operand must be String
- BETWEEN operands must be same type as the tested expression
- IN list elements must be same type as the tested expression
- NULL is compatible with any nullable column

### Logical Plan

```rust
/// Logical plan nodes (relational algebra).
#[derive(Debug, Clone)]
pub enum LogicalPlan {
    /// Scan a stream source.
    Scan {
        stream_name: String,
        schema: Schema,
        alias: Option<String>,
    },

    /// Filter rows (WHERE clause).
    Filter {
        predicate: Box<Expr>,
        input: Box<LogicalPlan>,
    },

    /// Project columns (SELECT list).
    Project {
        expressions: Vec<(Box<Expr>, String)>,  // (expr, output_name)
        input: Box<LogicalPlan>,
    },

    /// Windowed aggregation (GROUP BY with WINDOW).
    Aggregate {
        group_by: Vec<Box<Expr>>,
        aggregates: Vec<AggregateExpr>,
        window_spec: Option<WindowSpec>,
        input: Box<LogicalPlan>,
    },

    /// Stream-stream join.
    Join {
        join_type: JoinType,
        left: Box<LogicalPlan>,
        right: Box<LogicalPlan>,
        condition: Box<Expr>,
        left_window: Option<WindowSpec>,
        right_window: Option<WindowSpec>,
    },

    /// Union of two streams.
    Union {
        left: Box<LogicalPlan>,
        right: Box<LogicalPlan>,
    },

    /// Write results to a sink.
    Sink {
        target: String,
        input: Box<LogicalPlan>,
    },
}

#[derive(Debug, Clone)]
pub struct AggregateExpr {
    pub function: String,       // "COUNT", "SUM", etc.
    pub args: Vec<Box<Expr>>,
    pub distinct: bool,
    pub alias: String,
}
```

### Planner

```rust
pub struct Planner<'a> {
    catalog: &'a Catalog,
    type_checker: TypeChecker<'a>,
}

impl<'a> Planner<'a> {
    pub fn new(catalog: &'a Catalog) -> Self;

    /// Plan all statements. CREATE STREAM/VIEW modify the catalog.
    /// SELECT statements produce a LogicalPlan.
    pub fn plan(&mut self, statements: &[Statement]) -> Result<Vec<PlannedStatement>>;
}

pub enum PlannedStatement {
    CreateStream(StreamDefinition),
    CreateView(ViewDefinition),
    Query(LogicalPlan),
}
```

### Optimizer

```rust
pub struct Optimizer;

impl Optimizer {
    /// Apply optimization rules to a logical plan.
    pub fn optimize(plan: LogicalPlan) -> LogicalPlan;
}
```

### Optimization Rules (apply in order)
1. **Predicate pushdown**: Push Filter nodes below Project and into
   Join conditions where possible. A predicate referencing only left-side
   columns can be pushed into the left input of a Join.
2. **Constant folding**: Evaluate constant expressions at plan time.
   `1 + 2` becomes `3`. `TRUE AND x` becomes `x`. `FALSE OR x` becomes
   `x`.
3. **Redundant projection elimination**: If a Project outputs the same
   columns in the same order as its input schema, remove it.
4. **Filter merging**: Consecutive Filter nodes are merged into a single
   Filter with `AND`-combined predicates.

### Requirements
- Type errors must include the expression span and a helpful message
- The planner must process statements in order (CREATE STREAM before
  SELECT that references it)
- Optimizer must not change query semantics
- Unit tests: type errors (10+), plan shapes (10+), optimizer
  transformations (10+ covering each rule), UDF resolution (5+)

---

## 6) Physical Operators

Concrete operator implementations that plug into the execution engine.
Each implements the `Operator` trait from Section 2.

### Expression Evaluator

```rust
/// A compiled physical expression that can be evaluated against a Row.
#[derive(Debug, Clone)]
pub enum PhysicalExpr {
    Column(usize),                         // Column index in input row
    Literal(Value),
    BinaryOp {
        left: Box<PhysicalExpr>,
        op: BinaryOperator,
        right: Box<PhysicalExpr>,
    },
    UnaryOp {
        op: UnaryOperator,
        expr: Box<PhysicalExpr>,
    },
    Cast {
        expr: Box<PhysicalExpr>,
        target: DataType,
    },
    Case {
        conditions: Vec<(Box<PhysicalExpr>, Box<PhysicalExpr>)>,
        else_expr: Option<Box<PhysicalExpr>>,
    },
    IsNull {
        expr: Box<PhysicalExpr>,
        negated: bool,
    },
    FunctionCall {
        name: String,
        args: Vec<Box<PhysicalExpr>>,
    },
}

impl PhysicalExpr {
    /// Evaluate this expression against a Row, returning a Value.
    pub fn evaluate(&self, row: &Row) -> Result<Value>;
}
```

### Filter Operator

```rust
pub struct FilterOperator {
    predicate: PhysicalExpr,
}
```

- **process(Data(row))**: evaluate predicate against row. If truthy,
  emit `Data(row)`. Otherwise emit nothing.
- **process(Watermark/End)**: forward as-is.
- **on_watermark**: no-op (stateless operator).
- **snapshot/restore**: no state to save.

### Project Operator

```rust
pub struct ProjectOperator {
    expressions: Vec<(PhysicalExpr, String)>,  // (expr, output_column_name)
    output_schema: Schema,
}
```

- **process(Data(row))**: evaluate each expression against the input
  row. Construct a new Row with the results. Preserve event_time from
  input. Emit `Data(new_row)`.
- **process(Watermark/End)**: forward as-is.

### FlatMap Operator

```rust
pub struct FlatMapOperator {
    /// Expression that produces an array/list value. Each element becomes
    /// a separate output row.
    expr: PhysicalExpr,
    output_schema: Schema,
}
```

- **process(Data(row))**: evaluate expression. If result is an array-like
  value, emit one `Data(row)` per element. Otherwise emit one row.

### Aggregate Operator (Windowed)

This is the most complex operator. It uses a `WindowAssigner`, `Trigger`,
and `StateBackend` to maintain per-key, per-window accumulators.

```rust
pub struct AggregateOperator {
    /// Expressions to group by (evaluated to produce group key).
    group_by_exprs: Vec<PhysicalExpr>,

    /// Aggregate functions and their input expressions.
    aggregates: Vec<(Box<dyn AggregateFunction>, Vec<PhysicalExpr>)>,

    /// Window assigner (tumbling, sliding, or session).
    window_assigner: Box<dyn WindowAssigner>,

    /// Trigger for window firing.
    trigger: Box<dyn Trigger>,

    /// Allowed lateness in milliseconds.
    allowed_lateness_ms: u64,

    /// Output schema.
    output_schema: Schema,

    /// Emit strategy.
    emit: EmitStrategy,
}

#[derive(Debug, Clone)]
pub enum EmitStrategy {
    Changes,              // Emit on every watermark that fires a window
    Final,                // Emit only when window closes (watermark passes end + lateness)
    Early { interval_ms: u64 },  // Periodic early emissions
    Late,                 // Re-emit on late data
}
```

**State layout in StateBackend** (keyed by group + window):
```
Key format:   state_name = "agg"
              key = group_key_bytes ++ window_id_bytes
Value format: serialized Vec<AccumulatorState> (one per aggregate function)
```

- **process(Data(row))**:
  1. Compute group key from `group_by_exprs`
  2. Get window assignments from `window_assigner.assign_windows(row.event_time)`
  3. For each window: load or create accumulators from state, call
     `accumulate(value)` for each aggregate, save back to state
  4. Call `trigger.on_element()` for each window
  5. If trigger fires, compute results and emit

- **on_watermark(wm)**:
  1. For each active window: call `trigger.on_watermark(wm, window_id)`
  2. For windows that fire: compute aggregate results, emit
  3. For windows past `end + allowed_lateness`: purge state, call
     `trigger.clear(window_id)`

### Windowed Join Operator

```rust
pub struct WindowedJoinOperator {
    join_type: JoinType,
    condition: PhysicalExpr,
    left_window: Box<dyn WindowAssigner>,
    right_window: Box<dyn WindowAssigner>,
    left_schema: Schema,
    right_schema: Schema,
    output_schema: Schema,
}
```

**Logic**:
- Maintains two buffers (in StateBackend): left events per window, right
  events per window.
- **process(Data(row))** from left input: store in left buffer for
  assigned windows. Probe right buffer for matching rows (evaluate
  condition). Emit joined rows.
- Same for right input.
- **on_watermark**: evict expired windows from both buffers.
- For LEFT/RIGHT/FULL OUTER joins: when a window closes, emit unmatched
  rows with NULL fill.

### Lookup Join Operator

```rust
pub struct LookupJoinOperator {
    condition: PhysicalExpr,
    /// The lookup table: a Vec<Row> loaded once at start.
    lookup_table: Vec<Row>,
    lookup_schema: Schema,
    output_schema: Schema,
}
```

- **process(Data(row))**: for each row in lookup_table, evaluate
  condition. If match, emit concatenated row. (Nested loop join — fine
  for small lookup tables.)

### Union Operator

```rust
pub struct UnionOperator {
    output_schema: Schema,
}
```

- **process**: forward all Data events from both inputs. Watermark is
  the minimum of both input watermarks.
- **num_inputs()**: returns 2.

### Watermark Generator

```rust
pub struct WatermarkGenerator {
    /// Current maximum observed event time.
    max_event_time: i64,
    /// How often to emit watermarks (every N events).
    emit_interval: u64,
    /// Maximum out-of-orderness to tolerate (millis).
    max_out_of_order: u64,
    /// Events since last watermark.
    events_since_last: u64,
}
```

- **process(Data(row))**: track `max_event_time`. Every `emit_interval`
  events, emit `Watermark(max_event_time - max_out_of_order)`.

### Built-in Aggregate Functions

Implement `AggregateFunction` and `AccumulatorState` for each:

| Function | Input Types | Return Type | Retract Support |
|----------|-------------|-------------|-----------------|
| COUNT    | Any (or *)  | Int         | Yes (decrement) |
| SUM      | Int, Float  | Same as input | Yes (subtract) |
| AVG      | Int, Float  | Float       | Yes (sum/count) |
| MIN      | Int, Float, Timestamp, String | Same | No (requires full rescan) |
| MAX      | Int, Float, Timestamp, String | Same | No (requires full rescan) |
| FIRST    | Any         | Same        | No              |
| LAST     | Any         | Same        | Yes (track last) |
| COUNT DISTINCT | Any   | Int         | No              |

For MIN/MAX retract: store a sorted multiset (BTreeMap<Value, count>)
so retraction can remove one occurrence and read the new min/max.

### Requirements
- All operators must be stateless where possible (Filter, Project,
  FlatMap, Union, WatermarkGenerator)
- Stateful operators (Aggregate, Join) must use StateBackend exclusively
  — no operator-local HashMap for keyed state
- Aggregate operator must handle all 3 window types via the
  WindowAssigner trait
- Expression evaluator must handle NULL propagation correctly
- Unit tests: 10+ per operator with hand-crafted event sequences, testing
  both happy path and edge cases (empty windows, late data, NULL values)

---

## 7) Windowing System

The `stormflow-window` crate implements window assignment, pane
management, triggers, and late data handling.

### Tumbling Window Assigner

```rust
pub struct TumblingWindowAssigner {
    size_ms: u64,
}

impl TumblingWindowAssigner {
    pub fn new(size_ms: u64) -> Self;
}
```

- **assign_windows(event_time)**: returns a single window ID.
  `window_id = event_time / size_ms` (integer division).
- **get_window_bounds(window_id)**:
  `start = window_id * size_ms`, `end = start + size_ms`.

### Sliding Window Assigner

```rust
pub struct SlidingWindowAssigner {
    size_ms: u64,
    slide_ms: u64,
}

impl SlidingWindowAssigner {
    pub fn new(size_ms: u64, slide_ms: u64) -> Self;
}
```

- **assign_windows(event_time)**: returns
  `ceil(size_ms / slide_ms)` window IDs. Each window that contains this
  event_time:
  ```
  last_start = event_time - (event_time % slide_ms)
  windows = []
  for start in (last_start - size_ms + slide_ms ..= last_start) step slide_ms:
      if start >= 0 and start + size_ms > event_time:
          windows.push(encode_window_id(start))
  ```
- **get_window_bounds(window_id)**: decode start from window_id,
  `end = start + size_ms`.

### Session Window Assigner

```rust
pub struct SessionWindowAssigner {
    gap_ms: u64,
    /// Tracks active sessions per key. Map<key_hash, Vec<SessionWindow>>.
    sessions: HashMap<u64, Vec<SessionRange>>,
}

#[derive(Debug, Clone)]
struct SessionRange {
    window_id: WindowId,
    start: i64,
    end: i64,  // Latest event time + gap
}
```

- **assign_windows(event_time)**: find or create a session.
  1. Look for an existing session where
     `session.start <= event_time <= session.end`
  2. If found: extend `session.end = max(session.end, event_time + gap_ms)`.
     Check if adjacent sessions now overlap and merge them.
  3. If not found: create new session
     `(start=event_time, end=event_time+gap_ms)`.
  4. Return the session's window_id.

- **is_session()**: returns `true`.

- **merge_windows(windows)**: merge overlapping session ranges.
  Sort by start time. Merge consecutive if `a.end >= b.start`.

### Pane

```rust
/// A pane holds accumulated state for one window.
#[derive(Debug, Clone)]
pub struct Pane {
    pub window_id: WindowId,
    pub element_count: u64,
    pub first_event_time: i64,
    pub last_event_time: i64,
    pub is_fired: bool,
    pub fire_count: u32,        // How many times this pane has fired
}

impl Pane {
    pub fn new(window_id: WindowId) -> Self;
    pub fn record_element(&mut self, event_time: i64);
    pub fn mark_fired(&mut self);
}
```

### Triggers

**OnWatermarkTrigger**: Fire when watermark >= window end.
```rust
pub struct OnWatermarkTrigger;
impl Trigger for OnWatermarkTrigger {
    fn on_watermark(&mut self, watermark: i64, window_id: WindowId) -> TriggerResult {
        let (_, end) = self.get_window_bounds(window_id);
        if watermark >= end { TriggerResult::FireAndPurge }
        else { TriggerResult::Continue }
    }
    // on_element, on_processing_time: Continue
}
```

**OnCountTrigger**: Fire every N elements.
```rust
pub struct OnCountTrigger {
    threshold: u64,
    counts: HashMap<WindowId, u64>,
}
```

**OnProcessingTimeTrigger**: Fire on wall-clock interval.
```rust
pub struct OnProcessingTimeTrigger {
    interval_ms: u64,
    next_fire: HashMap<WindowId, i64>,
}
```

**EarlyLateTrigger**: Combines early periodic firing with final
watermark-based firing and optional late-data re-firing.
```rust
pub struct EarlyLateTrigger {
    early_interval_ms: Option<u64>,
    on_watermark: bool,
    on_late: bool,
}
```

This is the trigger used for `EMIT EARLY 1m` and `EMIT LATE`.

**CompositeTrigger**: OR-combination of multiple triggers. Fires if
any sub-trigger fires.

### Watermark Tracker

```rust
/// Tracks the global watermark across all sources.
pub struct WatermarkTracker {
    /// Per-source watermarks.
    source_watermarks: HashMap<String, i64>,
    /// The current global watermark (minimum across all sources).
    current_watermark: i64,
}

impl WatermarkTracker {
    pub fn new() -> Self;

    /// Update watermark for a specific source. Returns the new global
    /// watermark if it advanced.
    pub fn update(&mut self, source_id: &str, watermark: i64) -> Option<i64>;

    /// Current global watermark.
    pub fn current(&self) -> i64;
}
```

### Late Data Handling

```rust
/// Policy for handling events that arrive after their window has closed.
#[derive(Debug, Clone)]
pub struct AllowedLatenessPolicy {
    /// Grace period after window end (millis). Events arriving within
    /// this period are still processed (window is not purged immediately).
    pub allowed_lateness_ms: u64,
}

impl AllowedLatenessPolicy {
    /// Is this event late? (event_time < watermark)
    pub fn is_late(&self, event_time: i64, watermark: i64) -> bool;

    /// Is this event within the allowed lateness? (can still be processed)
    pub fn is_within_lateness(
        &self,
        event_time: i64,
        window_end: i64,
        watermark: i64,
    ) -> bool;

    /// Is this event too late? (drop or send to side output)
    pub fn is_too_late(
        &self,
        event_time: i64,
        window_end: i64,
        watermark: i64,
    ) -> bool;
}
```

### Requirements
- Tumbling and sliding assigners must be O(1) per event
- Session assigner merges must handle overlapping sessions correctly
- Triggers must be independently testable
- WatermarkTracker must handle source addition/removal
- Unit tests: 15+ for each window type, 10+ for triggers, 5+ for
  watermark tracker, 5+ for late data policy

---

## 8) State Backend and Checkpoint/Recovery

The `stormflow-state` crate provides pluggable state storage with WAL
and Chandy-Lamport checkpointing for exactly-once semantics.

### In-Memory State Backend

```rust
pub struct InMemoryStateBackend {
    /// state_name -> (key -> value)
    stores: HashMap<String, BTreeMap<Vec<u8>, Vec<u8>>>,
    /// Write-ahead log (optional, None if WAL disabled).
    wal: Option<WriteAheadLog>,
}

impl InMemoryStateBackend {
    pub fn new(wal_path: Option<&str>) -> Self;
}
```

- Uses `BTreeMap` for ordered key iteration (needed for prefix scans)
- Thread safety: the executor gives each operator its own `StateBackend`
  partition, so no locking needed within an operator
- All mutations (`set`, `delete`) are also written to WAL if enabled

### Write-Ahead Log

```rust
/// Append-only WAL for durability between checkpoints.
pub struct WriteAheadLog {
    file: std::fs::File,
    /// Monotonically increasing sequence number.
    next_seq: u64,
    /// Byte offset of the last flushed entry.
    flushed_offset: u64,
}

/// A single WAL entry.
#[derive(Debug)]
struct WalEntry {
    seq: u64,
    op: WalOp,
}

#[derive(Debug)]
enum WalOp {
    Set { state_name: String, key: Vec<u8>, value: Vec<u8> },
    Delete { state_name: String, key: Vec<u8> },
    Barrier { checkpoint_id: u64 },
}
```

**WAL binary format** (per entry):
```
┌──────────┬──────────┬───────────┬────────────┬──────────┬──────────┐
│ SeqNo    │ OpType   │ KeyLen    │ Key        │ ValLen   │ Value    │
│ (u64 LE) │ (u8)     │ (u32 LE) │ (variable) │ (u32 LE) │ (variable)│
└──────────┴──────────┴───────────┴────────────┴──────────┴──────────┘
│ CRC32    │
│ (u32 LE) │
└──────────┘
```
- OpType: 0 = Set, 1 = Delete, 2 = Barrier
- CRC32 covers all preceding bytes in the entry
- For Delete entries, ValLen = 0 and Value is empty
- For Barrier entries, Key = checkpoint_id as u64 LE, ValLen = 0

```rust
impl WriteAheadLog {
    pub fn new(path: &str) -> Result<Self>;

    /// Append a set operation.
    pub fn append_set(&mut self, state_name: &str, key: &[u8], value: &[u8]) -> Result<()>;

    /// Append a delete operation.
    pub fn append_delete(&mut self, state_name: &str, key: &[u8]) -> Result<()>;

    /// Append a checkpoint barrier marker.
    pub fn append_barrier(&mut self, checkpoint_id: u64) -> Result<()>;

    /// Flush all buffered writes to disk.
    pub fn flush(&mut self) -> Result<()>;

    /// Replay all entries from a given sequence number.
    /// Returns entries in order.
    pub fn replay_from(&self, seq: u64) -> Result<Vec<WalEntry>>;

    /// Truncate entries before a given sequence number.
    pub fn truncate_before(&mut self, seq: u64) -> Result<()>;

    /// Verify integrity by checking CRC32 of all entries.
    pub fn verify_integrity(&self) -> Result<()>;
}
```

### Snapshot Serialization

```rust
/// Serialize full state to bytes for checkpointing.
pub fn serialize_state(backend: &InMemoryStateBackend) -> Vec<u8>;

/// Deserialize state from bytes.
pub fn deserialize_state(data: &[u8]) -> Result<InMemoryStateBackend>;
```

Uses `bincode` for compact binary serialization.

### Checkpoint Coordinator

```rust
/// Coordinates the Chandy-Lamport checkpoint protocol.
pub struct CheckpointCoordinator {
    /// Monotonically increasing checkpoint ID.
    next_checkpoint_id: u64,

    /// Checkpoint interval (millis).
    interval_ms: u64,

    /// Last checkpoint timestamp.
    last_checkpoint_time: i64,

    /// Directory for checkpoint storage.
    checkpoint_dir: String,

    /// Maximum retained checkpoints.
    max_retained: usize,

    /// Track pending barriers per operator for the current checkpoint.
    pending_acks: HashMap<u64, HashSet<OperatorId>>,

    /// Completed checkpoint metadata.
    completed: Vec<CheckpointMeta>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckpointMeta {
    pub checkpoint_id: u64,
    pub timestamp: i64,
    pub operator_snapshots: HashMap<OperatorId, String>,  // op_id -> file path
    pub source_offsets: HashMap<String, Vec<u8>>,          // source_name -> offset bytes
    pub completed_at: i64,
}
```

### Checkpoint Protocol (Chandy-Lamport)

**Step 1: Initiate**
```
CheckpointCoordinator:
  if now - last_checkpoint_time >= interval_ms:
    checkpoint_id = next_checkpoint_id++
    inject Barrier(checkpoint_id) into all source output channels
    pending_acks[checkpoint_id] = set of all operator IDs
```

**Step 2: Barrier Propagation**
```
When operator O receives Barrier(N) on input channel i:
  if O has 1 input:
    snapshot O's state -> save to file
    forward Barrier(N) to all output channels
    ack to coordinator

  if O has multiple inputs (join/union):
    mark input i as "barrier received"
    BLOCK input i (buffer incoming Data events from i)
    continue processing other inputs normally
    when Barrier(N) received on ALL inputs:
      snapshot O's state -> save to file
      forward Barrier(N) to all output channels
      unblock all inputs (replay buffered events in order)
      ack to coordinator
```

**Step 3: Sink Commit**
```
When sink receives Barrier(N):
  flush all buffered output
  call sink.commit(N) — makes output visible atomically
  ack to coordinator
```

**Step 4: Completion**
```
When all operators and sinks have acked Barrier(N):
  write CheckpointMeta to checkpoint_dir/checkpoint-{N}/meta.json
  save all operator snapshots to checkpoint_dir/checkpoint-{N}/
  mark checkpoint N as complete
  delete checkpoints older than N - max_retained
```

### Barrier Aligner (for multi-input operators)

```rust
pub struct BarrierAligner {
    /// Number of input channels.
    num_inputs: usize,
    /// Channels that have received the current barrier.
    received: HashSet<usize>,
    /// Buffered events from aligned channels (waiting for all barriers).
    buffers: Vec<VecDeque<StreamEvent>>,
    /// Current checkpoint ID being aligned (None if no barrier in flight).
    current_barrier: Option<u64>,
}

impl BarrierAligner {
    pub fn new(num_inputs: usize) -> Self;

    /// Process an event from input channel `input_idx`.
    /// Returns events to process now (may be empty if buffering).
    /// When all barriers received, returns the buffered events + barrier.
    pub fn process(
        &mut self,
        input_idx: usize,
        event: StreamEvent,
    ) -> Vec<StreamEvent>;

    /// Whether we're currently aligning barriers.
    pub fn is_aligning(&self) -> bool;
}
```

### Recovery Manager

```rust
pub struct RecoveryManager {
    checkpoint_dir: String,
}

impl RecoveryManager {
    pub fn new(checkpoint_dir: &str) -> Self;

    /// Find the latest completed checkpoint.
    pub fn find_latest_checkpoint(&self) -> Result<Option<CheckpointMeta>>;

    /// Restore all operator state from a checkpoint.
    /// Returns map of OperatorId -> restored StateBackend.
    pub fn restore_operators(
        &self,
        meta: &CheckpointMeta,
    ) -> Result<HashMap<OperatorId, InMemoryStateBackend>>;

    /// Restore source offsets from a checkpoint.
    pub fn restore_source_offsets(
        &self,
        meta: &CheckpointMeta,
    ) -> Result<HashMap<String, Vec<u8>>>;

    /// Full recovery: restore state + replay WAL tail.
    pub fn recover(
        &self,
        meta: &CheckpointMeta,
        wal: &WriteAheadLog,
    ) -> Result<HashMap<OperatorId, InMemoryStateBackend>>;
}
```

### Checkpoint Storage Layout

```
checkpoints/
├── checkpoint-000001/
│   ├── meta.json                # CheckpointMeta (JSON)
│   ├── op-0001.snap             # Operator 1 state snapshot (bincode)
│   ├── op-0002.snap
│   ├── op-0003.snap
│   └── source-offsets.json      # Source positions
├── checkpoint-000002/
│   └── ...
└── checkpoint-000003/
    └── ...
```

### Requirements
- WAL must be crash-safe: flush to disk before acknowledging
- CRC32 on every WAL entry for corruption detection
- Barrier alignment must not deadlock: buffer events from aligned
  channels, process others
- Recovery must restore exact pre-crash state
- Old checkpoint cleanup must be safe (don't delete while recovery may
  need them)
- Unit tests: WAL append/replay (10+), snapshot round-trip (5+),
  barrier alignment with 2-3 inputs (10+), recovery from checkpoint (5+),
  CRC corruption detection (3+)

---

## 9) I/O Connectors

The `stormflow-connectors` crate provides source and sink
implementations for file, stdio, TCP, and HTTP.

### File Source

```rust
pub struct FileSource {
    schema: Schema,
    reader: BufReader<File>,
    format: SerdeFormat,
    event_time_col: Option<String>,  // Column name for event_time
    byte_offset: u64,                // For checkpointing
}

impl FileSource {
    pub fn new(
        path: &str,
        schema: Schema,
        format: SerdeFormat,
        event_time_col: Option<&str>,
    ) -> Result<Self>;
}
```

- **next()**: read one line, deserialize to Row using format.
  If `event_time_col` is set, extract that column's Timestamp value
  as `row.event_time`. Otherwise use `now_millis()`.
  At EOF, return `Some(StreamEvent::End)` once, then `None`.
- **checkpoint()**: serialize `byte_offset` as u64 LE bytes.
- **restore()**: seek to byte offset, resume reading.

### Stdin Source

```rust
pub struct StdinSource {
    schema: Schema,
    reader: BufReader<Stdin>,
    format: SerdeFormat,
    line_count: u64,
}
```

- Same as FileSource but reads from stdin.
- Checkpoint: line count (approximate — stdin not truly seekable).

### TCP Source

```rust
pub struct TcpSource {
    schema: Schema,
    listener: TcpListener,
    format: SerdeFormat,
    current_conn: Option<BufReader<TcpStream>>,
    event_time_col: Option<String>,
}
```

- **next()**: accept connections, read line-delimited events.
  On disconnect, accept next connection. Blocking.
- Checkpoint: not meaningful for TCP (return empty bytes).

### HTTP Source

```rust
pub struct HttpSource {
    schema: Schema,
    format: SerdeFormat,
    receiver: mpsc::Receiver<String>,
    event_time_col: Option<String>,
    // HTTP server runs in a background thread, pushes received
    // JSON bodies into `receiver`.
}
```

- Starts an HTTP server (on construction) that listens for POST
  requests. Each POST body is one event (JSON).
- **next()**: receive from channel. Blocks until event arrives.

### Serde Format

```rust
#[derive(Debug, Clone, Copy)]
pub enum SerdeFormat {
    Json,
    Csv,
}

impl SerdeFormat {
    /// Deserialize a string line into a Row using the given schema.
    pub fn deserialize_row(&self, line: &str, schema: &Schema) -> Result<Row>;

    /// Serialize a Row into a string.
    pub fn serialize_row(&self, row: &Row, schema: &Schema) -> Result<String>;
}
```

**JSON format**: each line is a JSON object where keys match field names.
```json
{"user_id": "u123", "page_url": "/home", "event_time": 1700000000000}
```

**CSV format**: header line defines column order, subsequent lines are
values. Quoting follows RFC 4180.

### File Sink

```rust
pub struct FileSink {
    writer: BufWriter<File>,
    format: SerdeFormat,
    schema: Schema,
    buffer: Vec<String>,
    last_committed_offset: u64,
}
```

- **write()**: serialize row, append to buffer.
- **flush()**: write buffer to file.
- **commit()**: flush and record committed offset. On recovery, truncate
  file to last committed offset.

### Stdout Sink

```rust
pub struct StdoutSink {
    format: SerdeFormat,
    schema: Schema,
}
```

- **write()**: serialize and print to stdout immediately.
- **commit()**: no-op (stdout is not transactional).

### TCP Sink

```rust
pub struct TcpSink {
    addr: String,
    stream: Option<TcpStream>,
    format: SerdeFormat,
    schema: Schema,
}
```

- Connects to a remote TCP endpoint. Sends line-delimited events.
- Reconnects on disconnect with exponential backoff (100ms, 200ms,
  400ms, max 5s).

### HTTP Webhook Sink

```rust
pub struct HttpWebhookSink {
    url: String,
    client: reqwest::blocking::Client,
    format: SerdeFormat,
    schema: Schema,
    batch_size: usize,
    buffer: Vec<String>,
}
```

- Batches events and POSTs them as a JSON array to the webhook URL.
- `batch_size` default: 100 events or on flush.

### Connector Registry

```rust
/// Registry for creating sources and sinks by name.
pub struct ConnectorRegistry;

impl ConnectorRegistry {
    /// Create a source from connector properties.
    /// Properties come from CREATE STREAM WITH (...).
    pub fn create_source(
        connector: &str,
        schema: &Schema,
        properties: &HashMap<String, String>,
    ) -> Result<Box<dyn Source>>;

    /// Create a sink from connector properties.
    pub fn create_sink(
        connector: &str,
        schema: &Schema,
        properties: &HashMap<String, String>,
    ) -> Result<Box<dyn Sink>>;
}
```

Supported connector names:
- Sources: `"file"`, `"stdin"`, `"tcp"`, `"http"`
- Sinks: `"file"`, `"stdout"`, `"tcp"`, `"http_webhook"`

Properties:
```
file:     path, format (json|csv), event_time_col
tcp:      host, port, format
http:     host, port, format
stdin:    format
stdout:   format
http_webhook: url, format, batch_size
```

### Requirements
- File source must handle EOF gracefully (emit End, then return None)
- TCP source must handle disconnects without crashing
- All sinks must implement flush correctly
- JSON deserialization must be lenient: missing nullable fields become Null
- CSV must handle quoted fields with commas
- Unit tests: 10+ per connector (use temp files, localhost TCP sockets),
  serde round-trip tests (10+)

---

## 10) DAG Execution Engine

The `stormflow-engine` crate builds and runs the physical execution
graph. This is the runtime heart of StormFlow.

### Physical Plan Builder

```rust
pub struct PhysicalPlanBuilder<'a> {
    catalog: &'a Catalog,
    config: &'a EngineConfig,
}

impl<'a> PhysicalPlanBuilder<'a> {
    pub fn new(catalog: &'a Catalog, config: &'a EngineConfig) -> Self;

    /// Convert a LogicalPlan into a concrete ExecutionDag.
    /// Creates Operator instances, Source/Sink instances, and wires
    /// them together with channels.
    pub fn build(&self, plan: &LogicalPlan) -> Result<ExecutionDag>;
}
```

### Execution DAG

```rust
/// A directed acyclic graph of operators connected by channels.
pub struct ExecutionDag {
    /// Operator nodes.
    pub nodes: Vec<DagNode>,
    /// Edges: (source_node_idx, target_node_idx, channel)
    pub edges: Vec<DagEdge>,
    /// Source nodes (indices into `nodes`).
    pub source_indices: Vec<usize>,
    /// Sink nodes (indices into `nodes`).
    pub sink_indices: Vec<usize>,
}

pub struct DagNode {
    pub id: OperatorId,
    pub operator: Box<dyn Operator>,
    pub state: Box<dyn StateBackend>,
    pub name: String,
}

pub struct DagEdge {
    pub from: usize,
    pub to: usize,
    pub channel: Channel,
}
```

### Bounded Channel

```rust
/// Bounded MPSC channel with backpressure and metrics.
pub struct Channel {
    sender: crossbeam_channel::Sender<StreamEvent>,
    receiver: crossbeam_channel::Receiver<StreamEvent>,
    capacity: usize,
    metrics: ChannelMetrics,
}

#[derive(Debug, Default)]
pub struct ChannelMetrics {
    pub events_sent: AtomicU64,
    pub events_received: AtomicU64,
    pub backpressure_count: AtomicU64,  // Times sender blocked on full
}

impl Channel {
    pub fn new(capacity: usize) -> (ChannelSender, ChannelReceiver);
}

pub struct ChannelSender {
    inner: crossbeam_channel::Sender<StreamEvent>,
    metrics: Arc<ChannelMetrics>,
}

pub struct ChannelReceiver {
    inner: crossbeam_channel::Receiver<StreamEvent>,
    metrics: Arc<ChannelMetrics>,
}
```

### DAG Executor

```rust
/// Executes the DAG by spawning one tokio task per operator.
pub struct DagExecutor {
    dag: ExecutionDag,
    config: EngineConfig,
    checkpoint_coordinator: Option<CheckpointCoordinator>,
}

impl DagExecutor {
    pub fn new(dag: ExecutionDag, config: EngineConfig) -> Self;

    /// Run the DAG to completion.
    /// Spawns one tokio task per operator node. Each task:
    ///   1. Reads from input channel(s)
    ///   2. Calls operator.process()
    ///   3. Sends results to output channel(s)
    ///   4. Handles barriers for checkpointing
    /// Returns when all sinks receive End or an operator fails.
    pub async fn run(&mut self) -> Result<ExecutionResult>;

    /// Trigger a manual checkpoint.
    pub fn trigger_checkpoint(&mut self) -> Result<u64>;

    /// Graceful shutdown: inject End into all sources.
    pub async fn shutdown(&mut self) -> Result<()>;
}

#[derive(Debug)]
pub struct ExecutionResult {
    pub events_processed: u64,
    pub duration_ms: u64,
    pub checkpoints_completed: u64,
    pub errors: Vec<StormFlowError>,
}
```

### Operator Task Loop (per operator)

```
async fn run_operator(
    operator: Box<dyn Operator>,
    state: Box<dyn StateBackend>,
    inputs: Vec<ChannelReceiver>,
    outputs: Vec<ChannelSender>,
    barrier_aligner: Option<BarrierAligner>,
) {
    loop {
        // For single-input operators: recv from inputs[0]
        // For multi-input operators: select! from all inputs
        let (input_idx, event) = recv_next(&inputs).await;

        // Barrier alignment for multi-input operators
        if let Some(aligner) = &mut barrier_aligner {
            let events = aligner.process(input_idx, event);
            for evt in events {
                process_event(evt, &mut operator, &mut state, &outputs);
            }
        } else {
            process_event(event, &mut operator, &mut state, &outputs);
        }
    }
}

fn process_event(
    event: StreamEvent,
    operator: &mut dyn Operator,
    state: &mut dyn StateBackend,
    outputs: &[ChannelSender],
) {
    match event {
        StreamEvent::Data(_) | StreamEvent::Watermark(_) => {
            let results = operator.process(event, state);
            for result in results {
                for output in outputs {
                    output.send(result.clone());  // blocks if full = backpressure
                }
            }
        }
        StreamEvent::Watermark(wm) => {
            let results = operator.on_watermark(wm.timestamp, state);
            // emit results + forward watermark
        }
        StreamEvent::Barrier(b) => {
            let snapshot = operator.snapshot();
            state.flush_wal();
            // Save snapshot, ack to coordinator, forward barrier
            for output in outputs {
                output.send(StreamEvent::Barrier(b.clone()));
            }
        }
        StreamEvent::End => {
            // Forward End to all outputs, then exit task
            for output in outputs {
                output.send(StreamEvent::End);
            }
            return;
        }
    }
}
```

### Backpressure

Backpressure is achieved through bounded channels:
- When a channel is full, `send()` blocks the upstream operator
- This cascades back to the source, which slows down event ingestion
- The `backpressure_count` metric tracks how often this happens

```rust
/// Backpressure configuration and monitoring.
pub struct BackpressureMonitor {
    /// Per-channel backpressure counts.
    channel_metrics: Vec<Arc<ChannelMetrics>>,
    /// Threshold: if backpressure_count exceeds this, log a warning.
    warning_threshold: u64,
}
```

### Requirements
- One tokio task per operator (true parallelism)
- Backpressure must work: fast producers must block when consumers are slow
- Multi-input operators (Join, Union) must use `tokio::select!` or
  equivalent to read from multiple channels
- Barrier alignment must not deadlock (buffer events, don't block)
- End signal must propagate through the entire DAG
- ExecutionResult must accurately report events processed and duration
- Unit tests: DAG construction (5+), end-to-end execution with simple
  pipelines (10+), backpressure behavior (3+), checkpoint during
  execution (5+)

---

## 11) Server Mode

The `stormflow-server` crate provides an HTTP REST API and TCP binary
ingest protocol for running StormFlow as a long-lived service.

### HTTP REST API

Built with `axum`. Routes:

```
POST   /api/v1/submit          Submit a SQL query, returns job_id
GET    /api/v1/jobs             List all jobs (running, completed, failed)
GET    /api/v1/jobs/:id         Get job details (DAG, throughput, state size)
POST   /api/v1/jobs/:id/checkpoint  Trigger manual checkpoint
DELETE /api/v1/jobs/:id         Cancel a running job
GET    /api/v1/health           Health check
```

**Request/Response formats:**

```rust
// POST /api/v1/submit
#[derive(Deserialize)]
pub struct SubmitRequest {
    pub sql: String,
    pub config: Option<EngineConfig>,
}

#[derive(Serialize)]
pub struct SubmitResponse {
    pub job_id: String,
    pub status: String,
}

// GET /api/v1/jobs
#[derive(Serialize)]
pub struct JobListResponse {
    pub jobs: Vec<JobSummary>,
}

#[derive(Serialize)]
pub struct JobSummary {
    pub job_id: String,
    pub status: JobStatus,
    pub submitted_at: i64,
    pub sql_preview: String,  // First 100 chars of SQL
    pub events_processed: u64,
}

// GET /api/v1/jobs/:id
#[derive(Serialize)]
pub struct JobDetailResponse {
    pub job_id: String,
    pub status: JobStatus,
    pub submitted_at: i64,
    pub sql: String,
    pub dag: DagDescription,
    pub metrics: JobMetrics,
    pub last_checkpoint: Option<u64>,
}

#[derive(Serialize)]
pub struct DagDescription {
    pub nodes: Vec<NodeDescription>,
    pub edges: Vec<(u32, u32)>,
}

#[derive(Serialize)]
pub struct NodeDescription {
    pub id: u32,
    pub name: String,
    pub operator_type: String,
}

#[derive(Serialize)]
pub struct JobMetrics {
    pub events_processed: u64,
    pub events_per_second: f64,
    pub uptime_ms: u64,
    pub state_size_bytes: u64,
    pub checkpoints_completed: u64,
    pub backpressure_events: u64,
}

#[derive(Serialize, Clone, Copy, PartialEq)]
pub enum JobStatus {
    Running,
    Completed,
    Failed,
    Cancelled,
}
```

### TCP Binary Ingest Protocol

For high-throughput event ingestion, a simple binary protocol over TCP.

**Wire format:**
```
Handshake (client -> server):
┌──────────────┬──────────────┬───────────────────┐
│ Magic "SF01" │ StreamName   │ Null terminator   │
│ (4 bytes)    │ (variable)   │ (1 byte: 0x00)    │
└──────────────┴──────────────┴───────────────────┘

Handshake response (server -> client):
┌──────────┬─────────────┐
│ Status   │ Message     │
│ (1 byte) │ (variable,  │
│ 0=OK     │  null-term) │
│ 1=Error  │             │
└──────────┴─────────────┘

Event frame (client -> server):
┌──────────────┬───────────────────────────────────┐
│ Payload len  │ JSON payload                      │
│ (u32 LE)     │ (UTF-8, `payload_len` bytes)      │
└──────────────┴───────────────────────────────────┘

Ack frame (server -> client, every N events):
┌──────────────┬───────────────────┐
│ Events acked │ Seq number        │
│ (u64 LE)     │ (u64 LE)          │
└──────────────┴───────────────────┘
```

```rust
pub struct TcpIngestServer {
    listener: TcpListener,
    /// Map stream names to their event channels.
    stream_channels: HashMap<String, mpsc::Sender<String>>,
}

impl TcpIngestServer {
    pub async fn new(addr: &str) -> Result<Self>;
    pub fn register_stream(&mut self, name: &str, sender: mpsc::Sender<String>);
    pub async fn run(&self) -> Result<()>;
}
```

### Job Manager

```rust
pub struct JobManager {
    jobs: HashMap<String, ManagedJob>,
    next_job_id: u64,
    catalog: Catalog,
}

struct ManagedJob {
    id: String,
    sql: String,
    status: JobStatus,
    submitted_at: i64,
    executor: Option<DagExecutor>,
    handle: Option<tokio::task::JoinHandle<Result<ExecutionResult>>>,
    metrics: Arc<Mutex<JobMetrics>>,
}

impl JobManager {
    pub fn new() -> Self;

    /// Submit a SQL query. Parses, plans, builds DAG, starts execution.
    pub async fn submit(&mut self, sql: &str, config: EngineConfig) -> Result<String>;

    /// List all jobs.
    pub fn list_jobs(&self) -> Vec<JobSummary>;

    /// Get details for a specific job.
    pub fn get_job(&self, job_id: &str) -> Result<JobDetailResponse>;

    /// Trigger a checkpoint for a job.
    pub fn checkpoint_job(&mut self, job_id: &str) -> Result<u64>;

    /// Cancel a running job.
    pub async fn cancel_job(&mut self, job_id: &str) -> Result<()>;
}
```

### Server Entry Point

```rust
pub struct StormFlowServer {
    http_addr: String,
    tcp_addr: Option<String>,
    job_manager: Arc<Mutex<JobManager>>,
}

impl StormFlowServer {
    pub fn new(http_addr: &str, tcp_addr: Option<&str>) -> Self;

    /// Start both HTTP and TCP servers.
    pub async fn run(&self) -> Result<()>;
}
```

### Requirements
- HTTP API must return proper status codes (200, 201, 400, 404, 500)
- Job submission must be non-blocking (execution runs in background)
- Job cancellation must be graceful (inject End signal)
- TCP ingest must handle malformed frames without crashing
- TCP ingest must support multiple concurrent connections
- Unit tests: HTTP API routes (10+), TCP wire protocol (5+), job
  lifecycle (5+)

---

## 12) CLI

The `stormflow-cli` crate provides the command-line interface.

### Commands

```
stormflow run <query.sql>
    Parse and execute a SQL query locally.
    Reads SQL from file, compiles, runs pipeline.
    Prints results to stdout.
    Exit code: 0 = success, 1 = runtime error, 2 = parse/plan error.

stormflow submit <query.sql> [--server <addr>]
    Submit a SQL query to a running StormFlow server.
    Default server: http://localhost:3000.
    Prints job_id on success.

stormflow jobs [--server <addr>]
    List all jobs on the server.
    Prints a formatted table: ID, Status, Submitted, Events, SQL Preview.

stormflow inspect <job-id> [--server <addr>]
    Show detailed job info: DAG topology, metrics, checkpoint info.

stormflow checkpoint <job-id> [--server <addr>]
    Trigger a manual checkpoint for a running job.

stormflow server [--http <addr>] [--tcp <addr>]
    Start the StormFlow server.
    Default: --http 0.0.0.0:3000 --tcp 0.0.0.0:9000
```

### CLI Implementation

```rust
use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "stormflow")]
#[command(about = "StormFlow Stream Processing Engine")]
pub struct Cli {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand)]
pub enum Command {
    /// Run a SQL query locally
    Run {
        /// Path to SQL file
        query_file: String,
        /// Engine config overrides
        #[arg(long)]
        checkpoint_interval: Option<u64>,
        #[arg(long)]
        channel_capacity: Option<usize>,
    },

    /// Submit a query to a running server
    Submit {
        query_file: String,
        #[arg(long, default_value = "http://localhost:3000")]
        server: String,
    },

    /// List running jobs
    Jobs {
        #[arg(long, default_value = "http://localhost:3000")]
        server: String,
    },

    /// Inspect a job
    Inspect {
        job_id: String,
        #[arg(long, default_value = "http://localhost:3000")]
        server: String,
    },

    /// Trigger a checkpoint
    Checkpoint {
        job_id: String,
        #[arg(long, default_value = "http://localhost:3000")]
        server: String,
    },

    /// Start the StormFlow server
    Server {
        #[arg(long, default_value = "0.0.0.0:3000")]
        http: String,
        #[arg(long, default_value = "0.0.0.0:9000")]
        tcp: String,
    },
}
```

### Output Formatting

```rust
/// Format a table for terminal output.
pub fn print_table(headers: &[&str], rows: &[Vec<String>]);

/// Format job status with ANSI color.
pub fn format_status(status: JobStatus) -> String;

/// Format a DAG as ASCII art.
pub fn format_dag(dag: &DagDescription) -> String;
```

### Requirements
- `clap` for argument parsing with derive macros
- Colored output for status indicators (green=running, red=failed,
  yellow=completed)
- Table output aligned with padding
- `run` command must work standalone (no server needed)
- Error messages must include helpful context (file not found, parse
  error with line number, connection refused)
- Unit tests: argument parsing (5+), output formatting (5+)

---

## 13) Testing and Examples

### Unit Tests (per module)

Every module must have inline `#[cfg(test)]` tests. Minimum counts:

| Module | Min Tests | Focus |
|--------|-----------|-------|
| types.rs | 20 | Value arithmetic, comparison, NULL propagation, coercion |
| schema/row | 10 | Validation, projection, concatenation |
| event.rs | 5 | Construction, cloning, matching |
| time.rs | 10 | Duration parsing, formatting, edge cases |
| catalog.rs | 10 | Registration, lookup, column resolution |
| lexer.rs | 40 | All token types, edge cases, error recovery |
| parser.rs | 50 | Every grammar production, precedence, errors |
| type_checker.rs | 15 | Type errors, column resolution, aggregate validation |
| planner.rs | 10 | Plan shapes for various queries |
| optimizer.rs | 10 | Each optimization rule |
| expression.rs | 15 | Evaluation, NULL handling, type coercion |
| filter.rs | 10 | Predicate evaluation, NULL, watermark forwarding |
| project.rs | 10 | Expression projection, schema changes |
| aggregate.rs | 15 | All aggregate functions, windowed grouping |
| join.rs | 10 | Windowed join, lookup join, outer join NULL fill |
| tumbling.rs | 10 | Assignment, bounds, edge cases |
| sliding.rs | 10 | Multi-window assignment, correct window count |
| session.rs | 15 | Gap detection, merging, key isolation |
| triggers | 10 | Each trigger type, composite, EarlyLate |
| memory.rs | 10 | Get/set/delete/scan, prefix scan |
| wal.rs | 10 | Append/replay, CRC verification, truncation |
| checkpoint.rs | 10 | Protocol steps, barrier alignment, multi-input |
| recovery.rs | 5 | Full recovery, WAL replay |
| connectors | 20 | Each source/sink, serde round-trip |
| dag/executor | 10 | Construction, execution, backpressure |
| server API | 10 | Each HTTP route, error responses |

**Total: ~350+ unit tests minimum**

### Integration Tests

Located in `tests/integration/`:

**end_to_end.rs** (10+ tests):
```rust
/// Parse SQL -> plan -> build DAG -> execute with file source/sink.
/// Verify output file matches expected results.
#[tokio::test]
async fn test_simple_filter() {
    // SELECT * FROM events WHERE amount > 100;
    // Input: 10 events, 4 with amount > 100
    // Expected: 4 output events
}

#[tokio::test]
async fn test_projection() {
    // SELECT user_id, amount * 2 AS doubled FROM events;
}

#[tokio::test]
async fn test_group_by_aggregate() {
    // SELECT category, SUM(amount), COUNT(*) FROM events GROUP BY category;
}

#[tokio::test]
async fn test_multi_statement() {
    // CREATE STREAM + SELECT pipeline
}

#[tokio::test]
async fn test_having_clause() {
    // GROUP BY ... HAVING COUNT(*) > 5
}

#[tokio::test]
async fn test_case_expression() {
    // SELECT CASE WHEN amount > 100 THEN 'high' ELSE 'low' END ...
}

#[tokio::test]
async fn test_nested_expressions() {
    // Complex nested arithmetic and logical expressions
}

#[tokio::test]
async fn test_null_handling() {
    // Events with NULL values, IS NULL, IS NOT NULL
}

#[tokio::test]
async fn test_distinct_count() {
    // COUNT(DISTINCT user_id)
}

#[tokio::test]
async fn test_between_and_like() {
    // WHERE amount BETWEEN 10 AND 100 AND name LIKE 'A%'
}
```

**windowing_e2e.rs** (10+ tests):
```rust
#[tokio::test]
async fn test_tumbling_window_5min() {
    // Events spanning 15 minutes -> 3 windows
    // Verify each window has correct aggregates
}

#[tokio::test]
async fn test_sliding_window_1h_5m() {
    // Verify correct number of overlapping windows
    // Each event appears in ceil(60/5) = 12 windows
}

#[tokio::test]
async fn test_session_window_gap() {
    // Events with varying gaps -> correct session boundaries
}

#[tokio::test]
async fn test_session_window_merge() {
    // Out-of-order events that cause session merging
}

#[tokio::test]
async fn test_late_data_within_lateness() {
    // Late event arrives within allowed lateness -> processed
}

#[tokio::test]
async fn test_late_data_beyond_lateness() {
    // Late event arrives after lateness window -> dropped
}

#[tokio::test]
async fn test_emit_early() {
    // EMIT EARLY 1m -> periodic early results
}

#[tokio::test]
async fn test_emit_final() {
    // EMIT FINAL -> results only on window close
}

#[tokio::test]
async fn test_watermark_progression() {
    // Verify watermark advances correctly, triggers window firing
}

#[tokio::test]
async fn test_window_with_multiple_group_keys() {
    // GROUP BY user_id, category with WINDOW TUMBLE
}
```

**checkpoint_recovery.rs** (5+ tests):
```rust
#[tokio::test]
async fn test_checkpoint_creates_files() {
    // Run pipeline, trigger checkpoint, verify files exist
}

#[tokio::test]
async fn test_recovery_from_checkpoint() {
    // Run pipeline, checkpoint, stop, recover, verify state
}

#[tokio::test]
async fn test_checkpoint_with_windowed_state() {
    // Windowed aggregate checkpoint + recovery
}

#[tokio::test]
async fn test_wal_replay_after_recovery() {
    // Events between last checkpoint and crash are replayed
}

#[tokio::test]
async fn test_old_checkpoint_cleanup() {
    // Verify only max_retained checkpoints are kept
}
```

**join_tests.rs** (5+ tests):
```rust
#[tokio::test]
async fn test_inner_join_windowed() {
    // Stream A JOIN Stream B within same tumbling window
}

#[tokio::test]
async fn test_left_join_null_fill() {
    // LEFT JOIN: unmatched right rows produce NULL
}

#[tokio::test]
async fn test_lookup_join() {
    // Stream JOIN static lookup table
}

#[tokio::test]
async fn test_join_with_filter() {
    // JOIN ... ON ... WHERE ... (predicate pushdown)
}

#[tokio::test]
async fn test_self_join() {
    // Stream joined with itself (different windows)
}
```

**server_api.rs** (5+ tests):
```rust
#[tokio::test]
async fn test_submit_and_list_jobs() {
    // POST /submit, GET /jobs, verify job appears
}

#[tokio::test]
async fn test_inspect_job() {
    // POST /submit, GET /jobs/:id, verify DAG description
}

#[tokio::test]
async fn test_cancel_job() {
    // POST /submit, DELETE /jobs/:id, verify status = Cancelled
}

#[tokio::test]
async fn test_manual_checkpoint() {
    // POST /submit, POST /jobs/:id/checkpoint, verify success
}

#[tokio::test]
async fn test_submit_invalid_sql() {
    // POST /submit with bad SQL, verify 400 response
}
```

### Benchmark Tests

Located in `tests/benchmarks/`, using the `criterion` crate:

**throughput.rs**:
- Simple filter pipeline: measure events/sec with 1M events
- Aggregate pipeline: measure events/sec with 100K events
- Baseline: passthrough (source -> sink) events/sec

**windowing_bench.rs**:
- Tumbling window aggregation with 100K events, 1000 windows
- Session window with 10K events, varying gap patterns

### Example SQL Files

**examples/clickstream_analytics.sql**:
```sql
CREATE STREAM clicks (
    user_id STRING NOT NULL,
    page_url STRING NOT NULL,
    event_time TIMESTAMP NOT NULL
) WITH (connector = 'file', path = 'data/clicks.jsonl', format = 'json');

SELECT
    page_url,
    COUNT(*) AS views,
    COUNT(DISTINCT user_id) AS unique_users
FROM clicks
WINDOW TUMBLE(event_time, 5m)
GROUP BY page_url
EMIT CHANGES;
```

**examples/fraud_detection.sql**:
```sql
CREATE STREAM transactions (
    user_id STRING NOT NULL,
    amount FLOAT NOT NULL,
    merchant STRING NOT NULL,
    event_time TIMESTAMP NOT NULL
) WITH (connector = 'tcp', host = '0.0.0.0', port = '9001', format = 'json');

SELECT
    user_id,
    COUNT(*) AS tx_count,
    SUM(amount) AS total_amount,
    MAX(amount) AS max_tx
FROM transactions
WINDOW TUMBLE(event_time, 1m)
GROUP BY user_id
HAVING COUNT(*) > 10 OR SUM(amount) > 10000.0
EMIT CHANGES;
```

**examples/iot_aggregation.sql**:
```sql
CREATE STREAM sensors (
    sensor_id STRING NOT NULL,
    temperature FLOAT NOT NULL,
    humidity FLOAT NOT NULL,
    event_time TIMESTAMP NOT NULL
) WITH (connector = 'file', path = 'data/sensors.csv', format = 'csv');

SELECT
    sensor_id,
    AVG(temperature) AS avg_temp,
    MIN(temperature) AS min_temp,
    MAX(temperature) AS max_temp,
    AVG(humidity) AS avg_humidity
FROM sensors
WINDOW HOP(event_time, 1h, 15m)
GROUP BY sensor_id
EMIT EARLY 5m;
```

**examples/session_analysis.sql**:
```sql
CREATE STREAM page_views (
    user_id STRING NOT NULL,
    page STRING NOT NULL,
    event_time TIMESTAMP NOT NULL
) WITH (connector = 'stdin', format = 'json');

SELECT
    user_id,
    COUNT(*) AS pages_viewed,
    FIRST(page) AS entry_page,
    LAST(page) AS exit_page,
    MAX(event_time) - MIN(event_time) AS session_duration_ms
FROM page_views
WINDOW SESSION(event_time, 30m)
GROUP BY user_id
EMIT FINAL;
```

**examples/join_enrichment.sql**:
```sql
CREATE STREAM orders (
    order_id STRING NOT NULL,
    customer_id STRING NOT NULL,
    product_id STRING NOT NULL,
    amount FLOAT NOT NULL,
    event_time TIMESTAMP NOT NULL
) WITH (connector = 'file', path = 'data/orders.jsonl', format = 'json');

CREATE STREAM shipments (
    order_id STRING NOT NULL,
    carrier STRING NOT NULL,
    status STRING NOT NULL,
    event_time TIMESTAMP NOT NULL
) WITH (connector = 'file', path = 'data/shipments.jsonl', format = 'json');

SELECT
    orders.order_id,
    orders.customer_id,
    orders.amount,
    shipments.carrier,
    shipments.status,
    shipments.event_time - orders.event_time AS fulfillment_time_ms
FROM orders
    INNER JOIN shipments
    WINDOW TUMBLE(event_time, 1h)
    ON orders.order_id = shipments.order_id
EMIT CHANGES;
```

### Requirements
- All tests must pass with `cargo test`
- Integration tests must use `tempfile` for isolation
- Integration tests must not require external services (TCP tests use
  localhost, HTTP tests spawn embedded servers)
- Benchmark baseline numbers should be documented in README
- Example SQL files must be syntactically valid and parseable by the DSL
