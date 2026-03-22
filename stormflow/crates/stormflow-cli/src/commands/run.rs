use std::path::PathBuf;
use std::process;

use stormflow_core::catalog::Catalog;
use stormflow_dsl::{Lexer, Parser, Planner};
use stormflow_engine::executor::DagExecutor;
use stormflow_engine::physical_plan::PhysicalPlanBuilder;

/// Execute a query locally: read SQL file, lex/parse/plan/build/execute, print results.
///
/// Exit codes:
/// - 0: success
/// - 1: query/pipeline error
/// - 2: I/O or system error
pub async fn execute(
    query_file: PathBuf,
    checkpoint_interval: u64,
    channel_capacity: usize,
) {
    // Read the SQL file
    let sql = match std::fs::read_to_string(&query_file) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("error: cannot read '{}': {}", query_file.display(), e);
            process::exit(2);
        }
    };

    // Lex
    let mut lexer = Lexer::new(&sql);
    let tokens = lexer.tokenize();

    // Parse
    let mut parser = Parser::new(tokens);
    let statements = match parser.parse() {
        Ok(stmts) => stmts,
        Err(e) => {
            eprintln!("parse error: {e}");
            process::exit(1);
        }
    };

    if statements.is_empty() {
        eprintln!("error: no statements found in '{}'", query_file.display());
        process::exit(1);
    }

    // Plan
    let catalog = Catalog::new();
    let mut planner = match Planner::with_builtins(catalog) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("planner init error: {e}");
            process::exit(1);
        }
    };

    let plans = match planner.plan_statements(&statements) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("planning error: {e}");
            process::exit(1);
        }
    };

    if plans.is_empty() {
        eprintln!("error: no executable plans produced");
        process::exit(1);
    }

    // Build physical plan and execute each
    let mut builder = PhysicalPlanBuilder::new();

    // Register sources from catalog (populated by CREATE STREAM statements)
    for stream_name in planner.catalog().list_streams() {
        if let Some(stream_def) = planner.catalog().get_stream(stream_name) {
            let schema = stream_def.schema.clone();
            let properties = stream_def.properties.clone();
            let connector = properties.get("connector")
                .cloned()
                .unwrap_or_else(|| stream_def.source_type.clone());

            builder.register_source(
                stream_name,
                Box::new(move |_name: &str| {
                    stormflow_connectors::ConnectorRegistry::create_source(
                        &connector,
                        schema.clone(),
                        &properties,
                    )
                }),
            );
        }
    }

    // Register a stdout sink as default output
    builder.register_sink(
        "stdout",
        Box::new(|_name: &str| {
            use stormflow_core::types::DataType;
            let schema = stormflow_core::Schema::new(vec![("_out".into(), DataType::String)]);
            Ok(Box::new(stormflow_connectors::sinks::StdoutSink::new(
                stormflow_connectors::serde_format::SerdeFormat::Json,
                schema,
            )) as Box<dyn stormflow_core::sink::Sink>)
        }),
    );

    let _ = checkpoint_interval; // reserved for future checkpoint scheduling

    for plan in &plans {
        let dag = match builder.build(plan) {
            Ok(d) => d,
            Err(e) => {
                eprintln!("build error: {e}");
                process::exit(1);
            }
        };

        let executor = DagExecutor::new().with_channel_capacity(channel_capacity);
        match executor.run(dag).await {
            Ok(result) => {
                eprintln!(
                    "Executed {} nodes, processed {} events",
                    result.nodes_executed, result.events_processed
                );
            }
            Err(e) => {
                eprintln!("execution error: {e}");
                process::exit(1);
            }
        }
    }
}
