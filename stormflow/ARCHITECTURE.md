# StormFlow Architecture

StormFlow is a streaming SQL engine written in Rust. It compiles SQL queries into
directed acyclic graphs (DAGs) of operators and executes them as concurrent
tokio tasks connected by bounded crossbeam channels. The system supports
event-time windowing, exactly-once checkpointing via the Chandy-Lamport
algorithm, and a REST/TCP server for remote job management.

The workspace contains approximately 25,000 lines of Rust across 8 crates.

---

## Table of Contents

1. [Crate Overview](#1-crate-overview)
2. [Dependency Graph](#2-dependency-graph)
3. [Core Type System](#3-core-type-system)
4. [Core Traits](#4-core-traits)
5. [SQL Pipeline](#5-sql-pipeline)
6. [Execution Model](#6-execution-model)
7. [Windowing](#7-windowing)
8. [Checkpointing and Recovery](#8-checkpointing-and-recovery)
9. [Connectors](#9-connectors)
10. [Server and Job Management](#10-server-and-job-management)
11. [CLI](#11-cli)
12. [Design Decisions](#12-design-decisions)

---

## 1. Crate Overview

```
stormflow/
  Cargo.toml              # Workspace root (integration tests + benchmarks)
  crates/
    stormflow-core/       # Foundation types and traits
    stormflow-dsl/        # SQL parser, planner, optimizer
    stormflow-engine/     # Physical operators, DAG executor
    stormflow-window/     # Window assigners, triggers, watermarks
    stormflow-state/      # Checkpointing, WAL, recovery
    stormflow-connectors/ # I/O sources and sinks
    stormflow-server/     # HTTP API + TCP ingest server
    stormflow-cli/        # Command-line interface
  tests/
    integration/          # end_to_end, windowing_e2e, checkpoint_recovery,
                          # join_tests, server_api
    benchmarks/           # throughput, windowing_bench (criterion)
```

### stormflow-core

Foundation crate with zero internal dependencies. Defines the type system,
error hierarchy, stream events, and all core traits that the rest of the
system programs against.

Modules: `types`, `error`, `event`, `operator`, `source`, `sink`, `state`,
`window`, `catalog`, `time`, `config`.

### stormflow-dsl

SQL front-end. Tokenizes input, parses it with a hand-written recursive-descent
parser, type-checks the AST, lowers it to a logical plan, and applies
rule-based optimizations.

Modules: `token`, `lexer`, `ast`, `parser`, `logical_plan`, `type_checker`,
`udf`, `planner`, `optimizer`.

### stormflow-engine

Physical execution layer. Compiles logical plans into `ExecutionDag` instances,
wraps each DAG node in a tokio task, and connects them with bounded crossbeam
channels that provide backpressure.

Modules: `expression`, `aggregate_fn`, `operators/` (filter, project,
aggregate, join, flatmap, union_op, watermark_gen), `channel`, `dag`,
`backpressure`, `physical_plan`, `executor`.

### stormflow-window

Windowing strategies for event-time processing. Provides tumbling, sliding,
and session window assigners along with various trigger policies, watermark
tracking, late-data handling, and an evictor interface.

Modules: `tumbling`, `sliding`, `session`, `pane`, `trigger`, `watermark`,
`late_data`, `evictor`.

### stormflow-state

Fault tolerance via Chandy-Lamport distributed snapshots. Includes checkpoint
coordination, barrier alignment, a write-ahead log with CRC32 integrity, and
a recovery manager that restores from the latest completed checkpoint.

Modules: `barrier`, `checkpoint`, `memory`, `recovery`, `snapshot`, `wal`.

### stormflow-connectors

Pluggable I/O layer. A `ConnectorRegistry` factory creates sources and sinks
by name and configuration properties. Supports JSON and CSV serialization.

Modules: `serde_format`, `sources/` (file, stdin, tcp, http), `sinks/` (file,
stdout, tcp, http_webhook).

### stormflow-server

Combined HTTP + TCP server. The HTTP API (Axum) exposes job management
endpoints. A TCP ingest server accepts newline-delimited records. Both run
concurrently under a shared `CancellationToken` for graceful shutdown.

Modules: `wire`, `job_state`, `job_manager`, `http_api`, `tcp_ingest`.

### stormflow-cli

User-facing command-line tool built with clap. Supports local execution,
remote job submission, job inspection, checkpoint triggering, and server
startup.

Subcommands: `run`, `submit`, `jobs`, `inspect`, `checkpoint`, `server`.

---

## 2. Dependency Graph

Arrows point from dependent to dependency. Crates at the bottom have no
internal dependencies.

```
                        stormflow-cli
                       /    |    \    \
                      /     |     \    \
            stormflow-server |  stormflow-dsl
                  |    \     |        |
                  |     \    |        |
            stormflow-engine |        |
             /   |   \       |        |
            /    |    \      |        |
stormflow-window |  stormflow-state   |
            \    |    /      |        |
             \   |   /       |       /
              \  |  /        |      /
            stormflow-connectors   /
                  \          |    /
                   \         |   /
                    \        |  /
                   stormflow-core
```

Key external dependencies per crate:

| Crate | External Deps |
|---|---|
| stormflow-core | serde, thiserror |
| stormflow-dsl | (none beyond core) |
| stormflow-window | (none beyond core) |
| stormflow-state | serde, serde_json, bincode, crc32fast |
| stormflow-connectors | tokio, serde_json |
| stormflow-engine | crossbeam-channel, tokio |
| stormflow-server | axum, tokio, tokio-util, uuid |
| stormflow-cli | clap, tokio, reqwest |

---

## 3. Core Type System

All data flows through a small set of types defined in `stormflow-core`.

### DataType

The type-level description of a column:

```
DataType = Int | BigInt | Float | Double | String | Boolean | Timestamp | Null
```

### Value

The runtime representation. Each variant carries the corresponding Rust
primitive. Arithmetic operations, comparison, and coercion between compatible
types are implemented directly on `Value`. NULL follows SQL semantics
(NULL != NULL).

```
Value = Int(i32) | BigInt(i64) | Float(f32) | Double(f64)
      | String(String) | Boolean(bool) | Timestamp(i64) | Null
```

### Schema

An ordered list of `(column_name, DataType)` pairs. Provides field lookup by
name or index.

### Row

A `Vec<Value>` with convenience methods:

- `get(index)` -- retrieve a single value
- `project(indices)` -- produce a new Row with selected columns
- `concat(other)` -- concatenate two rows (used in joins)

### StreamEvent

The universal message type flowing through the DAG:

```
StreamEvent
  | Data { row: Row, timestamp: i64 }
  | Watermark(Watermark)
  | Checkpoint(CheckpointBarrier)
```

Data events carry a row and an event timestamp. Watermarks signal event-time
progress. Checkpoint barriers drive the Chandy-Lamport protocol.

### StormFlowError

A unified error type using `thiserror`:

```
StormFlowError
  | TypeError(String)
  | ParseError(String)
  | CatalogError(String)
  | WindowError(String)
  | StateError(String)
  | SourceError(String)
  | SinkError(String)
  | ConfigError(String)
  | IoError(String)
  | InternalError(String)
```

All crates use `Result<T> = std::result::Result<T, StormFlowError>`.

---

## 4. Core Traits

These trait definitions live in `stormflow-core` and are implemented throughout
the other crates.

### Source

```rust
trait Source: Send + Sync {
    fn open(&mut self) -> Result<()>;
    fn next(&mut self) -> Result<Option<StreamEvent>>;
    fn close(&mut self) -> Result<()>;
}
```

Pull-based: the executor calls `next()` in a loop. Returns `None` at EOF.
Sources such as `FileSource` track a `byte_offset()` for checkpoint/restore.

### Sink

```rust
trait Sink: Send + Sync {
    fn open(&mut self) -> Result<()>;
    fn write(&mut self, event: StreamEvent) -> Result<()>;
    fn flush(&mut self) -> Result<()>;
    fn close(&mut self) -> Result<()>;
}
```

Push-based: the executor sends events into the sink. Non-data events
(watermarks, checkpoint barriers) are silently ignored by file/stdout sinks.

### Operator

```rust
trait Operator: Send + Sync {
    fn id(&self) -> &OperatorId;
    fn process(&mut self, event: StreamEvent) -> Result<Vec<StreamEvent>>;
    fn open(&mut self) -> Result<()>;
    fn close(&mut self) -> Result<()>;
}
```

Stateless or stateful transformation. A single input event may produce zero
or more output events (e.g., a filter may drop, a flatmap may expand).

### WindowAssigner

```rust
trait WindowAssigner: Send + Sync {
    fn assign_windows(&self, timestamp: i64) -> Vec<WindowId>;
    fn default_trigger(&self) -> Box<dyn Trigger>;
}
```

Maps an event timestamp to the set of windows it belongs to.

### Trigger

```rust
trait Trigger: Send + Sync {
    fn on_element(&mut self, timestamp: i64) -> TriggerResult;
    fn on_processing_time(&mut self, time: i64) -> TriggerResult;
    fn on_event_time(&mut self, watermark: i64) -> TriggerResult;
    fn clear(&mut self);
}
```

Returns `Continue`, `Fire`, `FireAndPurge`, or `Purge`.

### StateBackend

```rust
trait StateBackend: Send + Sync {
    fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>>;
    fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()>;
    fn delete(&mut self, key: &[u8]) -> Result<()>;
    fn flush(&mut self) -> Result<()>;
    fn checkpoint(&mut self, checkpoint_id: u64) -> Result<()>;
    fn restore(&mut self, checkpoint_id: u64) -> Result<()>;
}
```

Binary key-value interface. The `memory` module provides an in-memory
implementation. Checkpoint/restore hook into the coordinator.

### AggregateFunction

```rust
trait AggregateFunction: Send + Sync {
    fn create_accumulator(&self) -> Box<dyn AccumulatorState>;
    fn add(&self, accumulator: &mut dyn AccumulatorState, value: &Value);
    fn get_result(&self, accumulator: &dyn AccumulatorState) -> Value;
    fn merge(&self, a: &mut dyn AccumulatorState, b: &dyn AccumulatorState);
}
```

Accumulator-based aggregation. Supports incremental computation and merging
of partial aggregates across partitions.

---

## 5. SQL Pipeline

A SQL query flows through six stages before execution begins:

```
+----------+    +--------+    +-------+    +-------------+    +-----------+
| SQL text |--->| Lexer  |--->| Parser|--->| TypeChecker |--->| Planner   |
+----------+    +--------+    +-------+    +-------------+    +-----------+
                                                                   |
                                                                   v
                                                             +----------+
                                                             | Optimizer|
                                                             +----------+
                                                                   |
                                                                   v
                                                          +-----------------+
                                                          | PhysicalPlan    |
                                                          | Builder         |
                                                          +-----------------+
                                                                   |
                                                                   v
                                                          +-----------------+
                                                          | ExecutionDag    |
                                                          +-----------------+
                                                                   |
                                                                   v
                                                          +-----------------+
                                                          | DagExecutor     |
                                                          | (tokio tasks)   |
                                                          +-----------------+
```

### Stage 1: Lexer

Converts raw SQL text into a stream of tokens (`Token` enum in
`stormflow-dsl::token`). Handles keywords, identifiers, literals, operators,
and punctuation. The lexer is custom-built to support streaming-specific
keywords like `WINDOW`, `EMIT`, and `CREATE STREAM`.

### Stage 2: Parser

A hand-written recursive-descent parser (`stormflow-dsl::parser`) consumes
tokens and produces an AST (`stormflow-dsl::ast`). Supports `SELECT`,
`INSERT INTO ... SELECT`, `CREATE STREAM`, window clauses, and join syntax.

### Stage 3: Type Checker

The `TypeChecker` resolves column references against the catalog, infers
expression types, validates type compatibility, and annotates the AST with
resolved type information.

### Stage 4: Planner

Converts the validated AST into a `LogicalPlan` tree. Each node represents a
relational algebra operation:

```
LogicalPlan
  | Scan { source, schema }
  | Filter { predicate, input }
  | Project { exprs, input }
  | Aggregate { group_by, aggregates, input }
  | Join { left, right, join_type, on }
  | Union { left, right }
  | Sink { name, input }
```

Expressions within the plan are represented as `PlanExpr` nodes (Column,
Literal, BinaryOp, UnaryOp, Function, Cast, etc.) annotated with resolved
`DataType`.

### Stage 5: Optimizer

The `Optimizer` applies four transformation rules in sequence:

1. **Predicate pushdown** -- moves Filter nodes below Project and into Join
   branches when the predicate references columns from only one side.
2. **Constant folding** -- evaluates constant expressions at plan time.
3. **Redundant projection elimination** -- removes Project nodes that pass
   through all columns unchanged.
4. **Filter merging** -- combines consecutive Filter nodes into a single
   Filter with an AND predicate.

### Stage 6: Physical Plan Builder

`PhysicalPlanBuilder` walks the optimized `LogicalPlan` tree and produces an
`ExecutionDag`. For each logical node it instantiates a concrete operator
(FilterOperator, ProjectOperator, etc.), registers source and sink factories,
and wires up DAG edges.

---

## 6. Execution Model

### ExecutionDag

The DAG is the unit of physical execution. It consists of:

- **DagNode**: wraps a `Source`, `Operator`, or `Sink` with state tracking
  (Created, Running, Finished, Failed) and a human-readable name.
- **DagEdge**: a directed edge connecting two nodes via a `channel_id`.

The DAG tracks `source_indices` and `sink_indices` for identification of
entry and exit points.

### DagExecutor

The executor drives the DAG:

1. **Validation** -- ensures the DAG is well-formed (no dangling edges, etc.).
2. **Channel creation** -- allocates a bounded crossbeam channel for each edge
   (default capacity: 1024 events).
3. **Task spawning** -- spawns one `tokio::task::spawn_blocking` task per node.
   Source tasks pull events and push them into output channels. Operator tasks
   read from input channels, call `process()`, and fan out results. Sink tasks
   consume from their input channel.
4. **Completion** -- waits for all tasks to finish and collects an
   `ExecutionResult` with counts of nodes executed and events processed.

```
                    +--[ channel ]--+
                    |               |
  +---------+      v      +--------+---+      +--[ channel ]--+
  | Source   |-->[chan]--->| Operator   |--->[chan]---> ...
  | (task 1)|             | (task 2)   |
  +---------+             +------------+
```

### Backpressure

Channels are bounded. When a sender's `try_send` fails because the channel is
full, the sender blocks on `send`, and the `BackpressureMonitor` increments a
per-channel `backpressure_count`. The monitor provides:

- Per-channel reports (`events_sent`, `events_received`, `backpressure_count`,
  `is_under_pressure`).
- `total_backpressure_count()` across all channels.

Channel metrics are tracked via atomic counters (`AtomicU64`) shared between
sender and receiver through `Arc<ChannelMetrics>`.

### Physical Operators

| Operator | Behavior |
|---|---|
| FilterOperator | Evaluates a `PhysicalExpr` predicate; drops non-matching rows. |
| ProjectOperator | Evaluates a list of `PhysicalExpr`; produces a new Row per input. |
| AggregateOperator | Groups by key expressions, maintains accumulators, emits on trigger/watermark. |
| JoinOperator | Buffers both sides; produces cross-matched rows on join condition. |
| FlatMapOperator | Produces zero or more output rows per input row. |
| UnionOperator | Merges events from multiple input streams. |
| WatermarkGenerator | Injects periodic Watermark events based on observed timestamps. |

---

## 7. Windowing

The windowing subsystem in `stormflow-window` manages how infinite streams are
partitioned into finite chunks for aggregation.

### Window Assigners

```
                    time --->
  Tumbling:   |----w1----|----w2----|----w3----|
                 (fixed size, non-overlapping)

  Sliding:    |------w1------|
                  |------w2------|
                      |------w3------|
                 (fixed size, advances by slide interval)

  Session:    |--s1--|        |----s2----|   |--s3--|
                 (gap-based, merges overlapping sessions)
```

- **TumblingWindowAssigner**: each event belongs to exactly one window.
  `window_id = timestamp - (timestamp % size_ms)`.
- **SlidingWindowAssigner**: each event belongs to `ceil(size_ms / slide_ms)`
  windows. Generates a window ID for each slide interval the event falls into.
- **SessionWindowAssigner**: gap-based windows. Uses interior mutability
  (`RefCell`) to track and merge active sessions. Two events within
  `gap_ms` of each other belong to the same session.

### Window Types and Specs

`WindowSpec` is the user-facing configuration, containing a `WindowType` enum
(Tumbling, Sliding, Session, Global) and an `allowed_lateness_ms` setting.

### Triggers

Triggers decide when a window's contents should be emitted:

| Trigger | Fires when |
|---|---|
| OnWatermarkTrigger | Watermark passes the window's end timestamp. |
| OnCountTrigger | A configurable number of elements arrive. |
| OnProcessingTimeTrigger | Wall-clock time exceeds a threshold. |
| EarlyLateTrigger | Combines an early trigger (periodic) with a late trigger (on watermark). |
| CompositeTrigger | Logical combination of multiple triggers. |

Each trigger returns a `TriggerResult`: `Continue`, `Fire`, `FireAndPurge`,
or `Purge`.

### Watermark Tracking

`WatermarkTracker` maintains per-source watermarks. The global watermark is the
minimum across all sources. Downstream operators use the global watermark to
decide when windows can be closed and late data can be identified.

### Late Data Handling

`AllowedLatenessPolicy` classifies arriving events:

- `is_late()` -- event timestamp is below the current watermark.
- `is_within_lateness()` -- late but within the allowed lateness window.
- `is_too_late()` -- beyond the allowed lateness; the event is dropped.

### Evictor

The `Evictor` trait decides which elements to remove from a window before or
after trigger evaluation, enabling count-based or time-based eviction policies.

---

## 8. Checkpointing and Recovery

StormFlow implements the Chandy-Lamport distributed snapshot algorithm for
exactly-once fault tolerance without stopping the stream.

### Checkpoint Protocol

```
  Coordinator                 DAG Nodes
      |                          |
      |--- initiate(id, ts) --->|
      |     (inject barriers)   |
      |                         |
      |     barriers propagate  |
      |     through the DAG     |
      |                         |
      |<-- acknowledge(id) -----|  (each node snapshots state)
      |<-- acknowledge(id) -----|
      |<-- acknowledge(id) -----|
      |                         |
      |--- complete(id) ------->|
```

1. **Initiation**: `CheckpointCoordinator` creates a directory
   `checkpoint-{N}/`, writes `meta.json` with status `InProgress`, and injects
   `StreamEvent::Checkpoint` barriers at all sources.

2. **Barrier propagation**: barriers flow through the DAG like normal events.
   Each operator forwards the barrier after snapshotting its state.

3. **Barrier alignment**: operators with multiple inputs use `BarrierAligner`.
   When a barrier arrives on one input, subsequent data events on that input
   are buffered. Once barriers from all inputs are received, the operator takes
   its snapshot, emits the barrier downstream, and releases buffered events.

4. **Acknowledgment**: each operator writes its snapshot to
   `op-{name}.snap` (binary) and notifies the coordinator. Source offsets are
   saved to `source-offsets.json`.

5. **Completion**: once all operators have acknowledged, the coordinator
   updates `meta.json` to status `Completed`.

### Checkpoint Storage Layout

```
{base_dir}/
  checkpoint-{N}/
    meta.json             # CheckpointMeta: id, timestamp, status,
                          #   operator_ids, acknowledged, wal_barrier_seq
    op-{name}.snap        # Binary operator state snapshot
    source-offsets.json   # Map<source_name, byte_offset>
```

The coordinator retains a configurable `max_retained` number of checkpoints,
garbage-collecting older ones.

### Write-Ahead Log (WAL)

`WriteAheadLog` provides durability between checkpoints via an append-only
binary log.

Entry format (binary, little-endian):

```
+----------+--------+---------+-----+---------+-------+---------+
| SeqNo    | OpType | KeyLen  | Key | ValLen  | Value | CRC32   |
| (u64 LE) | (u8)   | (u32 LE)|     | (u32 LE)|       | (u32 LE)|
+----------+--------+---------+-----+---------+-------+---------+
```

Operations: `Set`, `Delete`, `Barrier`.

- Each entry carries a monotonically increasing sequence number.
- CRC32 checksums guard against corruption.
- Barrier markers in the WAL correspond to checkpoint boundaries, enabling
  selective replay during recovery.

### Recovery

`RecoveryManager` restores the system after a failure:

1. **Find latest checkpoint**: scans `checkpoint-{N}/` directories for the
   highest-numbered directory whose `meta.json` has status `Completed`.
2. **Restore operator snapshots**: reads all `op-{name}.snap` files and
   returns a `HashMap<OperatorId, Vec<u8>>`.
3. **Restore source offsets**: reads `source-offsets.json` so sources can seek
   to the correct position.
4. **WAL replay**: replays WAL entries whose sequence number is greater than
   the checkpoint's `wal_barrier_seq`, applying `Set` and `Delete` operations
   to bring the state backend up to date.

---

## 9. Connectors

### ConnectorRegistry

A static factory that creates `Source` and `Sink` instances by name and
configuration properties:

```rust
ConnectorRegistry::create_source("file", schema, &properties) -> Box<dyn Source>
ConnectorRegistry::create_sink("tcp", schema, &properties) -> Box<dyn Sink>
```

Common properties:
- `format`: `"json"` (default) or `"csv"`
- `event_time_col`: optional column name for event-time extraction from data

### Sources

| Source | Key Properties | Notes |
|---|---|---|
| FileSource | `path` | Reads newline-delimited records; tracks `byte_offset()` for checkpointing. Skips blank lines. |
| StdinSource | (none) | Reads from standard input. |
| TcpSource | `addr` | Listens on a TCP port; accepts newline-delimited records. Non-blocking `next()`. |
| HttpSource | `addr` | HTTP endpoint that receives POSTed records. |

All sources support `with_event_time_col()` to extract event timestamps from
a named column instead of using ingestion time.

### Sinks

| Sink | Key Properties | Notes |
|---|---|---|
| FileSink | `path` | Writes newline-delimited records. Tracks `write_offset` and `committed_offset`. |
| StdoutSink | (none) | Writes to standard output. |
| TcpSink | `addr` | Connects to a remote TCP address and writes newline-delimited records. |
| HttpWebhookSink | `url`, `batch_size` | POSTs batches of records to a webhook URL. Default batch size: 100. |

### Serialization

`SerdeFormat` supports two formats:

- **Json**: full-fidelity JSON serialization including nulls, special characters, and Unicode.
- **Csv**: comma-separated values with quoting for fields containing commas or quotes.
  Null values serialize as empty strings.

---

## 10. Server and Job Management

### StormFlowServer

`StormFlowServer` runs two concurrent services:

1. **HTTP API** (Axum) -- default `127.0.0.1:8080`
2. **TCP Ingest** -- default `127.0.0.1:9090`

Both services share a `CancellationToken` (from `tokio-util`) for coordinated
graceful shutdown. The server constructs a shared `Arc<JobManager>` that is
passed to the HTTP router as Axum application state.

### HTTP API Endpoints

| Method | Path | Description |
|---|---|---|
| GET | `/api/v1/health` | Health check; returns status and version. |
| POST | `/api/v1/submit` | Submit a new job (name + SQL query). |
| GET | `/api/v1/jobs` | List all jobs with summary info. |
| GET | `/api/v1/jobs/:id` | Get detailed info about a specific job. |
| POST | `/api/v1/jobs/:id/checkpoint` | Trigger a checkpoint for a running job. |
| DELETE | `/api/v1/jobs/:id` | Cancel a running job. |

### JobManager

Manages the lifecycle of submitted streaming jobs:

- **submit()**: assigns a UUID, creates a `ManagedJob` in `Pending` state,
  describes the DAG, and spawns background execution via `tokio::spawn`.
- **list_jobs()**: returns summaries (id, name, status, elapsed time).
- **get_job()**: returns full detail including query text, DAG description,
  and runtime metrics (events processed, checkpoints completed).
- **cancel_job()**: transitions to `Cancelled` state.

### Job Lifecycle

```
Pending ---> Running ---> Completed
                |
                +-------> Failed
                |
                +-------> Cancelled
```

Each `ManagedJob` tracks:
- `JobStatus`: Pending, Running, Completed, Failed, Cancelled
- `DagDescription`: serializable snapshot of nodes (id, name, kind) and edges
- `JobMetrics`: events_processed, nodes_executed, checkpoints_completed, elapsed_ms

### TCP Ingest

`TcpIngestServer` accepts TCP connections and reads newline-delimited records.
An `EventHandler` callback (`Arc<dyn Fn(String) -> bool>`) processes each
received line. The server runs until the `CancellationToken` is cancelled.

---

## 11. CLI

The `stormflow` binary provides six subcommands:

```
stormflow run <query_file>
    [--checkpoint-interval <ms>]    # default: 30000
    [--channel-capacity <n>]        # default: 1024

stormflow submit <query_file>
    [--server <url>]                # default: http://127.0.0.1:8080

stormflow jobs
    [--server <url>]

stormflow inspect <job_id>
    [--server <url>]

stormflow checkpoint <job_id>
    [--server <url>]

stormflow server
    [--http <addr>]                 # default: 127.0.0.1:8080
    [--tcp <addr>]                  # default: 127.0.0.1:9090
```

- **run**: parses the SQL file, builds the execution DAG, and runs it locally.
- **submit**: sends the query to a remote StormFlow server.
- **jobs**: lists all jobs on the remote server.
- **inspect**: retrieves detailed status and metrics for a job.
- **checkpoint**: triggers an on-demand checkpoint for a running job.
- **server**: starts the StormFlow server (HTTP API + TCP ingest).

---

## 12. Design Decisions

### Custom SQL Parser

StormFlow uses a hand-written recursive-descent parser instead of depending on
`sqlparser-rs`. This enables first-class support for streaming-specific syntax
such as `WINDOW`, `EMIT`, and `CREATE STREAM` clauses, and allows the parser to
evolve independently without being constrained by a general-purpose SQL grammar.

### Chandy-Lamport Checkpointing

The system uses the Chandy-Lamport distributed snapshot algorithm rather than a
simpler stop-the-world approach. Checkpoint barriers flow through the DAG as
regular events, allowing operators to continue processing while snapshots are
being taken. Combined with barrier alignment and WAL replay, this provides
exactly-once processing semantics without pausing the stream.

### DAG Execution with Crossbeam Channels

Each DAG node runs in its own tokio task. Nodes communicate through bounded
crossbeam channels, which provide natural backpressure: when a downstream
operator is slow, its input channel fills up, causing the upstream sender to
block. This prevents unbounded memory growth and propagates flow control
throughout the pipeline without explicit rate-limiting logic.

### Modular Crate Design

The 8-crate workspace enforces clean separation of concerns through Rust's
module system. `stormflow-core` defines all traits and types with no internal
dependencies, so any crate can be compiled and tested independently. The
engine depends on the DSL and window crates but not on connectors or the
server, keeping the compilation graph shallow and build times fast.

### Rust

Rust provides the safety and performance characteristics that a streaming
engine demands: ownership prevents data races between concurrent tasks,
zero-cost abstractions let the optimizer generate efficient code for hot
paths (expression evaluation, serialization), and the async ecosystem (tokio)
enables efficient concurrent I/O across sources, operators, and sinks.
