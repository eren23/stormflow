//! End-to-end integration tests: SQL → parse → plan → verify.
//!
//! These tests validate the full pipeline from SQL text through lexing,
//! parsing, and logical planning, verifying plan structure and schemas.

use stormflow_core::{Catalog, DataType, Schema, StreamDefinition};
use stormflow_dsl::{Lexer, Planner, Parser, Statement, LogicalPlan};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn parse(sql: &str) -> Vec<Statement> {
    let tokens = Lexer::new(sql).tokenize();
    let mut parser = Parser::new(tokens);
    parser.parse().expect("parse failed")
}

fn setup_planner() -> Planner {
    let mut catalog = Catalog::new();

    let events = Schema::new(vec![
        ("id".into(), DataType::Int),
        ("user_id".into(), DataType::Int),
        ("name".into(), DataType::String),
        ("amount".into(), DataType::Double),
        ("status".into(), DataType::String),
        ("category".into(), DataType::String),
        ("ts".into(), DataType::Timestamp),
    ]);
    catalog
        .register_stream(StreamDefinition::new("events", events, "file"))
        .unwrap();

    let users = Schema::new(vec![
        ("user_id".into(), DataType::Int),
        ("email".into(), DataType::String),
        ("country".into(), DataType::String),
    ]);
    catalog
        .register_stream(StreamDefinition::new("users", users, "file"))
        .unwrap();

    Planner::with_builtins(catalog).unwrap()
}

fn plan_sql(sql: &str) -> Vec<LogicalPlan> {
    let stmts = parse(sql);
    let mut planner = setup_planner();
    planner.plan_statements(&stmts).unwrap()
}

fn plan_single(sql: &str) -> LogicalPlan {
    let plans = plan_sql(sql);
    assert_eq!(plans.len(), 1, "expected exactly 1 plan");
    plans.into_iter().next().unwrap()
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[test]
fn test_simple_filter() {
    let plan = plan_single("SELECT id, name FROM events WHERE amount > 100.0");
    // Project -> Filter -> Scan
    match &plan {
        LogicalPlan::Project { input, exprs, .. } => {
            assert_eq!(exprs.len(), 2);
            assert_eq!(exprs[0].1, "id");
            assert_eq!(exprs[1].1, "name");
            match input.as_ref() {
                LogicalPlan::Filter { input, .. } => {
                    assert!(matches!(input.as_ref(), LogicalPlan::Scan { source, .. } if source == "events"));
                }
                other => panic!("expected Filter, got {:?}", other),
            }
        }
        other => panic!("expected Project, got {:?}", other),
    }
}

#[test]
fn test_projection() {
    let plan = plan_single("SELECT id, amount * 2 AS doubled FROM events");
    match &plan {
        LogicalPlan::Project { exprs, .. } => {
            assert_eq!(exprs.len(), 2);
            assert_eq!(exprs[0].1, "id");
            assert_eq!(exprs[1].1, "doubled");
        }
        other => panic!("expected Project, got {:?}", other),
    }
}

#[test]
fn test_group_by_aggregate() {
    let plan = plan_single("SELECT name, SUM(amount) AS total FROM events GROUP BY name");
    // Project -> Aggregate -> Scan
    match &plan {
        LogicalPlan::Project { input, exprs, .. } => {
            assert_eq!(exprs.len(), 2);
            match input.as_ref() {
                LogicalPlan::Aggregate { group_by, aggregates, .. } => {
                    assert_eq!(group_by.len(), 1);
                    assert_eq!(aggregates.len(), 1);
                    assert_eq!(aggregates[0].func, "sum");
                }
                other => panic!("expected Aggregate, got {:?}", other),
            }
        }
        other => panic!("expected Project, got {:?}", other),
    }
}

#[test]
fn test_multi_statement() {
    let sql = "CREATE STREAM clicks (page STRING, count INT); \
               SELECT page, count FROM clicks WHERE count > 10";
    let stmts = parse(sql);
    let mut planner = Planner::with_builtins(Catalog::new()).unwrap();
    let plans = planner.plan_statements(&stmts).unwrap();
    assert_eq!(plans.len(), 1);
    // Plan should reference the newly registered stream
    match &plans[0] {
        LogicalPlan::Project { input, .. } => {
            match input.as_ref() {
                LogicalPlan::Filter { input, .. } => {
                    assert!(matches!(input.as_ref(), LogicalPlan::Scan { source, .. } if source == "clicks"));
                }
                other => panic!("expected Filter, got {:?}", other),
            }
        }
        other => panic!("expected Project, got {:?}", other),
    }
}

#[test]
fn test_having_clause() {
    let plan = plan_single(
        "SELECT category, COUNT(id) AS cnt FROM events GROUP BY category HAVING COUNT(id) > 5"
    );
    // Project -> Filter(HAVING) -> Aggregate -> Scan
    match &plan {
        LogicalPlan::Project { input, .. } => {
            match input.as_ref() {
                LogicalPlan::Filter { input, .. } => {
                    assert!(matches!(input.as_ref(), LogicalPlan::Aggregate { .. }));
                }
                other => panic!("expected Filter (HAVING), got {:?}", other),
            }
        }
        other => panic!("expected Project, got {:?}", other),
    }
}

#[test]
fn test_case_expression() {
    let plan = plan_single(
        "SELECT id, CASE WHEN amount > 100.0 THEN 'high' ELSE 'low' END AS tier FROM events"
    );
    match &plan {
        LogicalPlan::Project { exprs, .. } => {
            assert_eq!(exprs.len(), 2);
            assert_eq!(exprs[1].1, "tier");
        }
        other => panic!("expected Project, got {:?}", other),
    }
}

#[test]
fn test_nested_expressions() {
    let plan = plan_single(
        "SELECT id FROM events WHERE (amount > 50.0 AND status = 'active') OR category = 'vip'"
    );
    match &plan {
        LogicalPlan::Project { input, .. } => {
            assert!(matches!(input.as_ref(), LogicalPlan::Filter { .. }));
        }
        other => panic!("expected Project, got {:?}", other),
    }
}

#[test]
fn test_null_handling() {
    let plan = plan_single("SELECT id, name FROM events WHERE amount IS NOT NULL");
    match &plan {
        LogicalPlan::Project { input, exprs, .. } => {
            assert_eq!(exprs.len(), 2);
            assert!(matches!(input.as_ref(), LogicalPlan::Filter { .. }));
        }
        other => panic!("expected Project, got {:?}", other),
    }
}

#[test]
fn test_distinct_count() {
    let plan = plan_single(
        "SELECT category, COUNT(DISTINCT user_id) AS unique_users FROM events GROUP BY category"
    );
    match &plan {
        LogicalPlan::Project { input, .. } => {
            match input.as_ref() {
                LogicalPlan::Aggregate { aggregates, .. } => {
                    assert_eq!(aggregates.len(), 1);
                    assert!(aggregates[0].distinct);
                    assert_eq!(aggregates[0].func, "count");
                }
                other => panic!("expected Aggregate, got {:?}", other),
            }
        }
        other => panic!("expected Project, got {:?}", other),
    }
}

#[test]
fn test_between_and_like() {
    let plan = plan_single(
        "SELECT id, name FROM events WHERE amount BETWEEN 10 AND 100 AND name LIKE 'test%'"
    );
    match &plan {
        LogicalPlan::Project { input, exprs, .. } => {
            assert_eq!(exprs.len(), 2);
            assert!(matches!(input.as_ref(), LogicalPlan::Filter { .. }));
        }
        other => panic!("expected Project, got {:?}", other),
    }
}

#[test]
fn test_wildcard_select() {
    let plan = plan_single("SELECT * FROM events");
    match &plan {
        LogicalPlan::Project { exprs, .. } => {
            // events has 7 columns
            assert_eq!(exprs.len(), 7);
        }
        other => panic!("expected Project, got {:?}", other),
    }
}

#[test]
fn test_multiple_aggregates() {
    let plan = plan_single(
        "SELECT category, SUM(amount) AS total, COUNT(id) AS cnt, AVG(amount) AS avg_amt \
         FROM events GROUP BY category"
    );
    match &plan {
        LogicalPlan::Project { input, exprs, .. } => {
            assert_eq!(exprs.len(), 4);
            match input.as_ref() {
                LogicalPlan::Aggregate { aggregates, group_by, .. } => {
                    assert_eq!(group_by.len(), 1);
                    assert_eq!(aggregates.len(), 3);
                }
                other => panic!("expected Aggregate, got {:?}", other),
            }
        }
        other => panic!("expected Project, got {:?}", other),
    }
}

#[test]
fn test_create_view_then_query() {
    let sql = "CREATE VIEW high_value AS SELECT id, amount FROM events WHERE amount > 1000.0; \
               SELECT id FROM high_value";
    let stmts = parse(sql);
    let mut planner = setup_planner();
    let plans = planner.plan_statements(&stmts).unwrap();
    assert_eq!(plans.len(), 1);
    match &plans[0] {
        LogicalPlan::Project { input, .. } => {
            assert!(matches!(input.as_ref(), LogicalPlan::Scan { source, .. } if source == "high_value"));
        }
        other => panic!("expected Project, got {:?}", other),
    }
}

#[test]
fn test_schema_output_correctness() {
    let plan = plan_single("SELECT name, SUM(amount) AS total FROM events GROUP BY name");
    let schema = plan.schema();
    assert_eq!(schema.len(), 2);
    assert_eq!(schema.field(0).unwrap().0, "name");
    assert_eq!(schema.field(1).unwrap().0, "total");
}
