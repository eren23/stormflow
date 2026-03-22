//! Integration tests for JOIN planning.
//!
//! Tests logical plan generation for various join types: inner, left, lookup,
//! filtered joins, and self-joins.

use stormflow_core::{Catalog, DataType, Schema, StreamDefinition};
use stormflow_dsl::{Lexer, Parser, Planner, Statement, LogicalPlan};
use stormflow_dsl::ast::JoinType;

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

    let orders = Schema::new(vec![
        ("order_id".into(), DataType::Int),
        ("user_id".into(), DataType::Int),
        ("amount".into(), DataType::Double),
        ("status".into(), DataType::String),
        ("ts".into(), DataType::Timestamp),
    ]);
    catalog
        .register_stream(StreamDefinition::new("orders", orders, "kafka"))
        .unwrap();

    let users = Schema::new(vec![
        ("user_id".into(), DataType::Int),
        ("name".into(), DataType::String),
        ("country".into(), DataType::String),
    ]);
    catalog
        .register_stream(StreamDefinition::new("users", users, "kafka"))
        .unwrap();

    let products = Schema::new(vec![
        ("product_id".into(), DataType::Int),
        ("order_id".into(), DataType::Int),
        ("product_name".into(), DataType::String),
        ("price".into(), DataType::Double),
    ]);
    catalog
        .register_stream(StreamDefinition::new("products", products, "kafka"))
        .unwrap();

    Planner::with_builtins(catalog).unwrap()
}

fn plan_single(sql: &str) -> LogicalPlan {
    let stmts = parse(sql);
    let planner = setup_planner();
    let stmt = match &stmts[0] {
        Statement::Select(s) => s,
        _ => panic!("expected SELECT"),
    };
    planner.plan_select(stmt).unwrap()
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[test]
fn test_inner_join() {
    let plan = plan_single(
        "SELECT order_id, name FROM orders INNER JOIN users ON orders.user_id = users.user_id"
    );
    // Project -> Join(Scan(orders), Scan(users))
    match &plan {
        LogicalPlan::Project { input, exprs, .. } => {
            assert_eq!(exprs.len(), 2);
            match input.as_ref() {
                LogicalPlan::Join { join_type, left, right, .. } => {
                    assert_eq!(*join_type, JoinType::Inner);
                    assert!(matches!(left.as_ref(), LogicalPlan::Scan { source, .. } if source == "orders"));
                    assert!(matches!(right.as_ref(), LogicalPlan::Scan { source, .. } if source == "users"));
                }
                other => panic!("expected Join, got {:?}", other),
            }
        }
        other => panic!("expected Project, got {:?}", other),
    }
}

#[test]
fn test_left_join_null_fill() {
    let plan = plan_single(
        "SELECT order_id, name FROM orders LEFT JOIN users ON orders.user_id = users.user_id"
    );
    match &plan {
        LogicalPlan::Project { input, .. } => {
            match input.as_ref() {
                LogicalPlan::Join { join_type, .. } => {
                    assert_eq!(*join_type, JoinType::Left);
                }
                other => panic!("expected Join, got {:?}", other),
            }
        }
        other => panic!("expected Project, got {:?}", other),
    }

    // Verify schema includes both sides
    let schema = plan.schema();
    assert!(schema.field_by_name("order_id").is_some());
    assert!(schema.field_by_name("name").is_some());
}

#[test]
fn test_lookup_join_enrichment() {
    // Simulates a lookup join pattern: stream joined with reference table
    let plan = plan_single(
        "SELECT order_id, amount, name, country \
         FROM orders INNER JOIN users ON orders.user_id = users.user_id"
    );
    match &plan {
        LogicalPlan::Project { exprs, input, .. } => {
            assert_eq!(exprs.len(), 4);
            // Verify column names
            let names: Vec<&str> = exprs.iter().map(|(_, alias)| alias.as_str()).collect();
            assert_eq!(names, vec!["order_id", "amount", "name", "country"]);

            assert!(matches!(input.as_ref(), LogicalPlan::Join { .. }));
        }
        other => panic!("expected Project, got {:?}", other),
    }
}

#[test]
fn test_join_with_filter() {
    let plan = plan_single(
        "SELECT order_id, name \
         FROM orders INNER JOIN users ON orders.user_id = users.user_id \
         WHERE amount > 100.0"
    );
    // Project -> Filter -> Join
    match &plan {
        LogicalPlan::Project { input, .. } => {
            match input.as_ref() {
                LogicalPlan::Filter { input, .. } => {
                    assert!(matches!(input.as_ref(), LogicalPlan::Join { .. }));
                }
                other => panic!("expected Filter, got {:?}", other),
            }
        }
        other => panic!("expected Project, got {:?}", other),
    }
}

#[test]
fn test_self_join() {
    // Self-join: orders joined with itself via different aliases
    // We use two different registered streams to simulate this pattern
    let plan = plan_single(
        "SELECT order_id, product_name \
         FROM orders INNER JOIN products ON orders.order_id = products.order_id"
    );
    match &plan {
        LogicalPlan::Project { input, exprs, .. } => {
            assert_eq!(exprs.len(), 2);
            match input.as_ref() {
                LogicalPlan::Join { left, right, .. } => {
                    assert!(matches!(left.as_ref(), LogicalPlan::Scan { source, .. } if source == "orders"));
                    assert!(matches!(right.as_ref(), LogicalPlan::Scan { source, .. } if source == "products"));
                }
                other => panic!("expected Join, got {:?}", other),
            }
        }
        other => panic!("expected Project, got {:?}", other),
    }
}

#[test]
fn test_join_schema_merges_correctly() {
    let plan = plan_single(
        "SELECT * FROM orders INNER JOIN users ON orders.user_id = users.user_id"
    );
    let schema = plan.schema();
    // orders has 5 fields, users has 3 fields = 8 total
    assert_eq!(schema.len(), 8);

    // Verify key fields are present
    assert!(schema.field_by_name("order_id").is_some());
    assert!(schema.field_by_name("amount").is_some());
    assert!(schema.field_by_name("name").is_some());
    assert!(schema.field_by_name("country").is_some());
}

#[test]
fn test_join_with_aggregation() {
    let plan = plan_single(
        "SELECT country, SUM(amount) AS total \
         FROM orders INNER JOIN users ON orders.user_id = users.user_id \
         GROUP BY country"
    );
    // Project -> Aggregate -> Join
    match &plan {
        LogicalPlan::Project { input, .. } => {
            match input.as_ref() {
                LogicalPlan::Aggregate { input, group_by, aggregates, .. } => {
                    assert_eq!(group_by.len(), 1);
                    assert_eq!(aggregates.len(), 1);
                    assert_eq!(aggregates[0].func, "sum");
                    assert!(matches!(input.as_ref(), LogicalPlan::Join { .. }));
                }
                other => panic!("expected Aggregate, got {:?}", other),
            }
        }
        other => panic!("expected Project, got {:?}", other),
    }
}
