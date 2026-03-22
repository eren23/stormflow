//! Throughput benchmarks for core StormFlow components.
//!
//! Measures parsing, planning, expression evaluation, and serialization
//! performance using criterion.

use criterion::{black_box, criterion_group, criterion_main, Criterion, BatchSize};

use stormflow_core::{Catalog, DataType, Row, Schema, StreamDefinition, Value};
use stormflow_dsl::{Lexer, Parser, Planner, Statement};
use stormflow_connectors::serde_format::SerdeFormat;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn parse_sql(sql: &str) -> Vec<Statement> {
    let tokens = Lexer::new(sql).tokenize();
    let mut parser = Parser::new(tokens);
    parser.parse().unwrap()
}

fn setup_planner() -> Planner {
    let mut catalog = Catalog::new();
    let schema = Schema::new(vec![
        ("id".into(), DataType::Int),
        ("name".into(), DataType::String),
        ("amount".into(), DataType::Double),
        ("status".into(), DataType::String),
        ("ts".into(), DataType::Timestamp),
    ]);
    catalog
        .register_stream(StreamDefinition::new("events", schema, "kafka"))
        .unwrap();
    Planner::with_builtins(catalog).unwrap()
}

fn sample_schema() -> Schema {
    Schema::new(vec![
        ("id".into(), DataType::Int),
        ("name".into(), DataType::String),
        ("score".into(), DataType::Double),
    ])
}

fn sample_row(i: i32) -> Row {
    Row::new(vec![
        Value::Int(i),
        Value::String(format!("user_{}", i)),
        Value::Double(i as f64 * 1.5),
    ])
}

// ---------------------------------------------------------------------------
// Benchmarks
// ---------------------------------------------------------------------------

fn bench_lexer_throughput(c: &mut Criterion) {
    let sql = "SELECT id, name, SUM(amount) AS total FROM events WHERE status = 'active' GROUP BY name HAVING SUM(amount) > 100.0";

    c.bench_function("lexer/complex_query", |b| {
        b.iter(|| {
            let tokens = Lexer::new(black_box(sql)).tokenize();
            black_box(tokens);
        })
    });
}

fn bench_parser_throughput(c: &mut Criterion) {
    let sql = "SELECT id, name, SUM(amount) AS total FROM events WHERE status = 'active' GROUP BY name HAVING SUM(amount) > 100.0";

    c.bench_function("parser/complex_query", |b| {
        b.iter(|| {
            let stmts = parse_sql(black_box(sql));
            black_box(stmts);
        })
    });
}

fn bench_planner_throughput(c: &mut Criterion) {
    let sql = "SELECT name, SUM(amount) AS total FROM events WHERE amount > 10.0 GROUP BY name";
    let stmts = parse_sql(sql);

    c.bench_function("planner/group_by_query", |b| {
        b.iter_batched(
            || setup_planner(),
            |planner| {
                let stmt = match &stmts[0] {
                    Statement::Select(s) => s,
                    _ => panic!("expected SELECT"),
                };
                let plan = planner.plan_select(stmt).unwrap();
                black_box(plan);
            },
            BatchSize::SmallInput,
        )
    });
}

fn bench_full_pipeline(c: &mut Criterion) {
    let sql = "SELECT name, COUNT(id) AS cnt, AVG(amount) AS avg_amt FROM events WHERE status = 'active' GROUP BY name";

    c.bench_function("pipeline/parse_plan_e2e", |b| {
        b.iter_batched(
            || setup_planner(),
            |planner| {
                let stmts = parse_sql(black_box(sql));
                let stmt = match &stmts[0] {
                    Statement::Select(s) => s,
                    _ => panic!("expected SELECT"),
                };
                let plan = planner.plan_select(stmt).unwrap();
                black_box(plan);
            },
            BatchSize::SmallInput,
        )
    });
}

fn bench_json_serialization(c: &mut Criterion) {
    let schema = sample_schema();
    let row = sample_row(42);

    c.bench_function("serde/json_serialize", |b| {
        b.iter(|| {
            let s = SerdeFormat::Json.serialize_row(black_box(&row), &schema).unwrap();
            black_box(s);
        })
    });
}

fn bench_json_deserialization(c: &mut Criterion) {
    let schema = sample_schema();
    let row = sample_row(42);
    let json = SerdeFormat::Json.serialize_row(&row, &schema).unwrap();

    c.bench_function("serde/json_deserialize", |b| {
        b.iter(|| {
            let r = SerdeFormat::Json.deserialize_row(black_box(&json), &schema).unwrap();
            black_box(r);
        })
    });
}

fn bench_csv_serialization(c: &mut Criterion) {
    let schema = sample_schema();
    let row = sample_row(42);

    c.bench_function("serde/csv_serialize", |b| {
        b.iter(|| {
            let s = SerdeFormat::Csv.serialize_row(black_box(&row), &schema).unwrap();
            black_box(s);
        })
    });
}

fn bench_value_arithmetic(c: &mut Criterion) {
    let a = Value::Double(3.14);
    let b = Value::Double(2.71);

    c.bench_function("value/arithmetic_add", |b_iter| {
        b_iter.iter(|| {
            let r = black_box(&a).add(black_box(&b)).unwrap();
            black_box(r);
        })
    });
}

fn bench_value_comparison(c: &mut Criterion) {
    let a = Value::Int(42);
    let b = Value::Int(43);

    c.bench_function("value/comparison_lt", |b_iter| {
        b_iter.iter(|| {
            let r = black_box(&a).lt_value(black_box(&b));
            black_box(r);
        })
    });
}

fn bench_row_projection(c: &mut Criterion) {
    let row = Row::new(vec![
        Value::Int(1),
        Value::String("hello".into()),
        Value::Double(3.14),
        Value::Boolean(true),
        Value::Timestamp(1700000000),
    ]);
    let indices = [0, 2, 4];

    c.bench_function("row/projection", |b| {
        b.iter(|| {
            let projected = black_box(&row).project(black_box(&indices));
            black_box(projected);
        })
    });
}

criterion_group!(
    benches,
    bench_lexer_throughput,
    bench_parser_throughput,
    bench_planner_throughput,
    bench_full_pipeline,
    bench_json_serialization,
    bench_json_deserialization,
    bench_csv_serialization,
    bench_value_arithmetic,
    bench_value_comparison,
    bench_row_projection,
);
criterion_main!(benches);
