//! Logical planner: transforms AST statements into [`LogicalPlan`] trees.
//!
//! The planner processes CREATE STREAM / VIEW to register them in the catalog
//! so that subsequent SELECT queries can reference them.

use stormflow_core::{
    Catalog, DataType, Schema, StreamDefinition, StormFlowError, ViewDefinition,
};

use crate::ast::*;
use crate::logical_plan::*;
use crate::type_checker::TypeChecker;
use crate::udf::{ast_type_to_core, UdfRegistry};

/// Result alias for planner operations.
pub type PlanResult<T> = Result<T, StormFlowError>;

/// Transforms parsed AST statements into logical plan trees.
pub struct Planner {
    catalog: Catalog,
}

impl Planner {
    pub fn new(catalog: Catalog) -> Self {
        Self { catalog }
    }

    /// Create a planner with built-in functions pre-registered.
    pub fn with_builtins(mut catalog: Catalog) -> PlanResult<Self> {
        {
            let mut reg = UdfRegistry::new(&mut catalog);
            reg.register_builtins()?;
        }
        Ok(Self { catalog })
    }

    /// Access the internal catalog (e.g. for inspection in tests).
    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    /// Plan a list of statements, processing DDL first to populate the catalog.
    pub fn plan_statements(
        &mut self,
        stmts: &[Statement],
    ) -> PlanResult<Vec<LogicalPlan>> {
        let mut plans = Vec::new();
        for stmt in stmts {
            match stmt {
                Statement::CreateStream(cs) => {
                    self.register_stream(cs)?;
                }
                Statement::CreateView(cv) => {
                    self.register_view(cv)?;
                }
                Statement::CreateFunction(cf) => {
                    let mut reg = UdfRegistry::new(&mut self.catalog);
                    reg.register_from_ast(cf)?;
                }
                Statement::Select(sel) => {
                    let plan = self.plan_select(sel)?;
                    plans.push(plan);
                }
            }
        }
        Ok(plans)
    }

    /// Plan a single SELECT statement into a LogicalPlan tree.
    pub fn plan_select(&self, stmt: &SelectStmt) -> PlanResult<LogicalPlan> {
        // Type-check first
        let tc = TypeChecker::new(&self.catalog);
        tc.check_select(stmt)?;

        // Build base scan
        let mut plan = if let Some(from) = &stmt.from {
            let schema = self.resolve_schema(&from.source)?;
            LogicalPlan::Scan {
                source: from.source.clone(),
                schema,
            }
        } else {
            // No FROM — produce a single-row scan with empty schema
            LogicalPlan::Scan {
                source: "__dual".into(),
                schema: Schema::new(vec![]),
            }
        };

        // Apply JOINs
        for join in &stmt.joins {
            let right_schema = self.resolve_schema(&join.source)?;
            let right = LogicalPlan::Scan {
                source: join.source.clone(),
                schema: right_schema.clone(),
            };
            // ON clause can reference columns from both sides
            let merged = plan.schema().merge(&right_schema);
            let on_expr = self.plan_expr(&join.on, &merged)?;
            plan = LogicalPlan::Join {
                left: Box::new(plan),
                right: Box::new(right),
                join_type: join.join_type.clone(),
                on: on_expr,
            };
        }

        // Apply WHERE
        if let Some(where_expr) = &stmt.where_clause {
            let pred = self.plan_expr(where_expr, &plan.schema())?;
            plan = LogicalPlan::Filter {
                predicate: pred,
                input: Box::new(plan),
            };
        }

        // Apply GROUP BY + aggregates
        // We also extract HAVING aggregates against the pre-aggregate schema.
        let mut agg_aliases: Vec<(usize, String)> = Vec::new(); // (select_item_index, alias)
        if !stmt.group_by.is_empty() {
            let input_schema = plan.schema();
            let group_exprs: Vec<PlanExpr> = stmt
                .group_by
                .iter()
                .map(|e| self.plan_expr(e, &input_schema))
                .collect::<PlanResult<Vec<_>>>()?;

            let mut aggregates = Vec::new();
            for (i, item) in stmt.items.iter().enumerate() {
                if let SelectItem::Expr { expr, alias } = item {
                    if let Some(agg) = self.extract_aggregate(expr, alias, i, &input_schema)? {
                        agg_aliases.push((i, agg.alias.clone()));
                        aggregates.push(agg);
                    }
                }
            }

            // Also extract aggregates from HAVING
            let mut having_aggregates = Vec::new();
            if let Some(having_expr) = &stmt.having {
                self.collect_having_aggregates(having_expr, &input_schema, &mut having_aggregates, aggregates.len())?;
            }
            aggregates.extend(having_aggregates);

            plan = LogicalPlan::Aggregate {
                group_by: group_exprs,
                aggregates,
                input: Box::new(plan),
            };

            // Apply HAVING — plan against the aggregate output schema
            if let Some(having_expr) = &stmt.having {
                let agg_schema = plan.schema();
                let pred = self.plan_having_expr(having_expr, &agg_schema)?;
                plan = LogicalPlan::Filter {
                    predicate: pred,
                    input: Box::new(plan),
                };
            }
        }

        // Apply projection
        let proj_schema = plan.schema();
        let mut proj_exprs = Vec::new();
        for (i, item) in stmt.items.iter().enumerate() {
            match item {
                SelectItem::Wildcard { .. } => {
                    for (name, dt) in proj_schema.fields() {
                        proj_exprs.push((
                            PlanExpr::Column {
                                name: name.clone(),
                                data_type: dt.clone(),
                            },
                            name.clone(),
                        ));
                    }
                }
                SelectItem::Expr { expr, alias } => {
                    // In group-by queries, aggregate results are in the Aggregate node.
                    // Reference them by their planned alias from the aggregate schema.
                    if let Some((_, agg_alias)) = agg_aliases.iter().find(|(idx, _)| *idx == i) {
                        let out_alias = alias.clone().unwrap_or_else(|| match expr {
                            Expr::FunctionCall { name, .. } => name.clone(),
                            _ => agg_alias.clone(),
                        });
                        if let Some((_, dt)) = proj_schema.field_by_name(agg_alias) {
                            proj_exprs.push((
                                PlanExpr::Column {
                                    name: agg_alias.clone(),
                                    data_type: dt.clone(),
                                },
                                out_alias,
                            ));
                            continue;
                        }
                    }

                    let pe = self.plan_expr(expr, &proj_schema)?;
                    let col_name = alias.clone().unwrap_or_else(|| match expr {
                        Expr::Column { name, .. } => name.clone(),
                        Expr::FunctionCall { name, .. } => name.clone(),
                        _ => format!("_col{}", i),
                    });
                    proj_exprs.push((pe, col_name));
                }
            }
        }
        plan = LogicalPlan::Project {
            exprs: proj_exprs,
            input: Box::new(plan),
        };

        Ok(plan)
    }

    /// Convert an AST Expr into a PlanExpr.
    fn plan_expr(&self, expr: &Expr, schema: &Schema) -> PlanResult<PlanExpr> {
        match expr {
            Expr::Column { name, table, .. } => {
                // Resolve type from schema
                let dt = if let Some(tbl) = table {
                    // Try qualified name
                    let qualified = format!("{}.{}", tbl, name);
                    schema
                        .field_by_name(&qualified)
                        .or_else(|| schema.field_by_name(name))
                        .map(|(_, dt)| dt.clone())
                        .ok_or_else(|| {
                            StormFlowError::TypeError(format!(
                                "column '{}.{}' not found in schema",
                                tbl, name
                            ))
                        })?
                } else {
                    schema
                        .field_by_name(name)
                        .map(|(_, dt)| dt.clone())
                        .ok_or_else(|| {
                            StormFlowError::TypeError(format!(
                                "column '{}' not found in schema",
                                name
                            ))
                        })?
                };
                Ok(PlanExpr::Column {
                    name: name.clone(),
                    data_type: dt,
                })
            }

            Expr::Literal { value, .. } => {
                let dt = match value {
                    LiteralValue::Int(_) => DataType::Int,
                    LiteralValue::Float(_) => DataType::Double,
                    LiteralValue::String(_) => DataType::String,
                    LiteralValue::Bool(_) => DataType::Boolean,
                    LiteralValue::Null => DataType::Null,
                    LiteralValue::Duration(_) => DataType::String,
                };
                Ok(PlanExpr::Literal {
                    value: value.clone(),
                    data_type: dt,
                })
            }

            Expr::BinaryOp {
                left, op, right, ..
            } => {
                let l = self.plan_expr(left, schema)?;
                let r = self.plan_expr(right, schema)?;
                let dt = match op {
                    BinaryOperator::Add
                    | BinaryOperator::Sub
                    | BinaryOperator::Mul
                    | BinaryOperator::Div
                    | BinaryOperator::Mod => {
                        // numeric supertype
                        let lt = l.data_type();
                        let rt = r.data_type();
                        fn rank(dt: &DataType) -> u8 {
                            match dt {
                                DataType::Int => 0,
                                DataType::BigInt => 1,
                                DataType::Float => 2,
                                DataType::Double => 3,
                                _ => 0,
                            }
                        }
                        if rank(&lt) >= rank(&rt) {
                            lt
                        } else {
                            rt
                        }
                    }
                    BinaryOperator::Eq
                    | BinaryOperator::Neq
                    | BinaryOperator::Lt
                    | BinaryOperator::Gt
                    | BinaryOperator::LtEq
                    | BinaryOperator::GtEq
                    | BinaryOperator::And
                    | BinaryOperator::Or => DataType::Boolean,
                    BinaryOperator::Concat => DataType::String,
                };
                Ok(PlanExpr::BinaryOp {
                    left: Box::new(l),
                    op: op.clone(),
                    right: Box::new(r),
                    data_type: dt,
                })
            }

            Expr::UnaryOp { op, operand, .. } => {
                let inner = self.plan_expr(operand, schema)?;
                let dt = match op {
                    UnaryOperator::Not => DataType::Boolean,
                    UnaryOperator::Minus => inner.data_type(),
                };
                Ok(PlanExpr::UnaryOp {
                    op: op.clone(),
                    operand: Box::new(inner),
                    data_type: dt,
                })
            }

            Expr::FunctionCall {
                name,
                args,
                distinct,
                ..
            } => {
                let planned_args: Vec<PlanExpr> = args
                    .iter()
                    .filter(|a| !matches!(a, Expr::Star { .. }))
                    .map(|a| self.plan_expr(a, schema))
                    .collect::<PlanResult<Vec<_>>>()?;

                let arg_types: Vec<DataType> =
                    planned_args.iter().map(|a| a.data_type()).collect();
                let lower = name.to_lowercase();

                // Resolve return type
                let ret_type = if let Some(sig) =
                    self.catalog.resolve_udf(&lower, &arg_types)
                {
                    sig.return_type.clone()
                } else if lower == "count" {
                    DataType::BigInt
                } else if lower == "avg" {
                    DataType::Double
                } else if matches!(lower.as_str(), "sum" | "min" | "max") {
                    arg_types.first().cloned().unwrap_or(DataType::Int)
                } else {
                    DataType::Null
                };

                // If aggregate, wrap as AggregateExpr
                if crate::type_checker::AGGREGATE_FUNCS.contains(&lower.as_str()) {
                    let arg = if planned_args.is_empty() {
                        PlanExpr::Wildcard
                    } else {
                        planned_args.into_iter().next().unwrap()
                    };
                    Ok(PlanExpr::Aggregate(Box::new(AggregateExpr {
                        func: lower,
                        arg: Box::new(arg),
                        distinct: *distinct,
                        alias: name.clone(),
                        return_type: ret_type,
                    })))
                } else {
                    Ok(PlanExpr::FunctionCall {
                        name: lower,
                        args: planned_args,
                        data_type: ret_type,
                    })
                }
            }

            Expr::Cast {
                expr, data_type, ..
            } => {
                let inner = self.plan_expr(expr, schema)?;
                let target = ast_type_to_core(data_type);
                Ok(PlanExpr::Cast {
                    expr: Box::new(inner),
                    target,
                })
            }

            Expr::IsNull {
                expr, negated, ..
            } => {
                let inner = self.plan_expr(expr, schema)?;
                Ok(PlanExpr::IsNull {
                    expr: Box::new(inner),
                    negated: *negated,
                })
            }

            Expr::Between {
                expr,
                low,
                high,
                negated,
                ..
            } => {
                let e = self.plan_expr(expr, schema)?;
                let l = self.plan_expr(low, schema)?;
                let h = self.plan_expr(high, schema)?;
                Ok(PlanExpr::Between {
                    expr: Box::new(e),
                    low: Box::new(l),
                    high: Box::new(h),
                    negated: *negated,
                })
            }

            Expr::Like {
                expr,
                pattern,
                negated,
                ..
            } => {
                let e = self.plan_expr(expr, schema)?;
                let p = self.plan_expr(pattern, schema)?;
                Ok(PlanExpr::Like {
                    expr: Box::new(e),
                    pattern: Box::new(p),
                    negated: *negated,
                })
            }

            Expr::InList {
                expr,
                list,
                negated,
                ..
            } => {
                let e = self.plan_expr(expr, schema)?;
                let items: Vec<PlanExpr> = list
                    .iter()
                    .map(|l| self.plan_expr(l, schema))
                    .collect::<PlanResult<Vec<_>>>()?;
                Ok(PlanExpr::InList {
                    expr: Box::new(e),
                    list: items,
                    negated: *negated,
                })
            }

            Expr::Nested { expr, .. } => self.plan_expr(expr, schema),

            Expr::Star { .. } => Ok(PlanExpr::Wildcard),

            Expr::Case {
                operand,
                when_clauses,
                else_clause,
                ..
            } => {
                // For now, plan CASE as the type of the first THEN clause
                let mut result_type = DataType::Null;
                if let Some(op) = operand {
                    self.plan_expr(op, schema)?;
                }
                for (w, t) in when_clauses {
                    self.plan_expr(w, schema)?;
                    let tt = self.plan_expr(t, schema)?;
                    if result_type == DataType::Null {
                        result_type = tt.data_type();
                    }
                }
                if let Some(el) = else_clause {
                    let et = self.plan_expr(el, schema)?;
                    if result_type == DataType::Null {
                        result_type = et.data_type();
                    }
                }
                Ok(PlanExpr::Literal {
                    value: LiteralValue::Null,
                    data_type: result_type,
                })
            }
        }
    }

    /// Extract an aggregate expression from a SELECT item, if it is one.
    fn extract_aggregate(
        &self,
        expr: &Expr,
        alias: &Option<String>,
        index: usize,
        schema: &Schema,
    ) -> PlanResult<Option<AggregateExpr>> {
        if let Expr::FunctionCall {
            name,
            args,
            distinct,
            ..
        } = expr
        {
            let lower = name.to_lowercase();
            if crate::type_checker::AGGREGATE_FUNCS.contains(&lower.as_str()) {
                let planned_args: Vec<PlanExpr> = args
                    .iter()
                    .filter(|a| !matches!(a, Expr::Star { .. }))
                    .map(|a| self.plan_expr(a, schema))
                    .collect::<PlanResult<Vec<_>>>()?;

                let arg_types: Vec<DataType> =
                    planned_args.iter().map(|a| a.data_type()).collect();

                let ret_type = if let Some(sig) =
                    self.catalog.resolve_udf(&lower, &arg_types)
                {
                    sig.return_type.clone()
                } else if lower == "count" {
                    DataType::BigInt
                } else if lower == "avg" {
                    DataType::Double
                } else {
                    arg_types.first().cloned().unwrap_or(DataType::Int)
                };

                let arg = if planned_args.is_empty() {
                    PlanExpr::Wildcard
                } else {
                    planned_args.into_iter().next().unwrap()
                };

                let agg_alias = alias
                    .clone()
                    .unwrap_or_else(|| format!("{}_{}", lower, index));

                return Ok(Some(AggregateExpr {
                    func: lower,
                    arg: Box::new(arg),
                    distinct: *distinct,
                    alias: agg_alias,
                    return_type: ret_type,
                }));
            }
        }
        Ok(None)
    }

    /// Collect aggregate expressions from a HAVING clause so they can be
    /// included in the Aggregate node.
    fn collect_having_aggregates(
        &self,
        expr: &Expr,
        input_schema: &Schema,
        out: &mut Vec<AggregateExpr>,
        start_index: usize,
    ) -> PlanResult<()> {
        match expr {
            Expr::FunctionCall {
                name,
                args,
                distinct,
                ..
            } => {
                let lower = name.to_lowercase();
                if crate::type_checker::AGGREGATE_FUNCS.contains(&lower.as_str()) {
                    let planned_args: Vec<PlanExpr> = args
                        .iter()
                        .filter(|a| !matches!(a, Expr::Star { .. }))
                        .map(|a| self.plan_expr(a, input_schema))
                        .collect::<PlanResult<Vec<_>>>()?;
                    let arg_types: Vec<DataType> =
                        planned_args.iter().map(|a| a.data_type()).collect();
                    let ret_type = if let Some(sig) =
                        self.catalog.resolve_udf(&lower, &arg_types)
                    {
                        sig.return_type.clone()
                    } else if lower == "count" {
                        DataType::BigInt
                    } else if lower == "avg" {
                        DataType::Double
                    } else {
                        arg_types.first().cloned().unwrap_or(DataType::Int)
                    };
                    let arg = if planned_args.is_empty() {
                        PlanExpr::Wildcard
                    } else {
                        planned_args.into_iter().next().unwrap()
                    };
                    let idx = start_index + out.len();
                    out.push(AggregateExpr {
                        func: lower,
                        arg: Box::new(arg),
                        distinct: *distinct,
                        alias: format!("_having_agg_{}", idx),
                        return_type: ret_type,
                    });
                }
                Ok(())
            }
            Expr::BinaryOp { left, right, .. } => {
                self.collect_having_aggregates(left, input_schema, out, start_index)?;
                self.collect_having_aggregates(right, input_schema, out, start_index)?;
                Ok(())
            }
            Expr::UnaryOp { operand, .. } => {
                self.collect_having_aggregates(operand, input_schema, out, start_index)
            }
            _ => Ok(()),
        }
    }

    /// Plan a HAVING expression against the aggregate output schema.
    /// Aggregate function calls are resolved to their output column names.
    fn plan_having_expr(
        &self,
        expr: &Expr,
        agg_schema: &Schema,
    ) -> PlanResult<PlanExpr> {
        match expr {
            Expr::FunctionCall { name, .. } => {
                let lower = name.to_lowercase();
                if crate::type_checker::AGGREGATE_FUNCS.contains(&lower.as_str()) {
                    // Find the matching aggregate column in the schema by prefix
                    for (col_name, dt) in agg_schema.fields() {
                        if col_name.starts_with(&lower) || col_name.starts_with("_having_agg_") {
                            // Check if this aggregate matches (simplified: match by func name prefix)
                            if col_name.starts_with(&lower) || col_name.contains(&lower) {
                                return Ok(PlanExpr::Column {
                                    name: col_name.clone(),
                                    data_type: dt.clone(),
                                });
                            }
                        }
                    }
                    // Fallback: search _having_agg_ columns
                    for (col_name, dt) in agg_schema.fields() {
                        if col_name.starts_with("_having_agg_") {
                            return Ok(PlanExpr::Column {
                                name: col_name.clone(),
                                data_type: dt.clone(),
                            });
                        }
                    }
                }
                // Non-aggregate function — plan normally
                self.plan_expr(expr, agg_schema)
            }
            Expr::BinaryOp {
                left, op, right, ..
            } => {
                let l = self.plan_having_expr(left, agg_schema)?;
                let r = self.plan_having_expr(right, agg_schema)?;
                let dt = match op {
                    BinaryOperator::Eq
                    | BinaryOperator::Neq
                    | BinaryOperator::Lt
                    | BinaryOperator::Gt
                    | BinaryOperator::LtEq
                    | BinaryOperator::GtEq
                    | BinaryOperator::And
                    | BinaryOperator::Or => DataType::Boolean,
                    _ => l.data_type(),
                };
                Ok(PlanExpr::BinaryOp {
                    left: Box::new(l),
                    op: op.clone(),
                    right: Box::new(r),
                    data_type: dt,
                })
            }
            Expr::UnaryOp { op, operand, .. } => {
                let inner = self.plan_having_expr(operand, agg_schema)?;
                let dt = inner.data_type();
                Ok(PlanExpr::UnaryOp {
                    op: op.clone(),
                    operand: Box::new(inner),
                    data_type: dt,
                })
            }
            other => self.plan_expr(other, agg_schema),
        }
    }

    fn register_stream(&mut self, stmt: &CreateStreamStmt) -> PlanResult<()> {
        let tc = TypeChecker::new(&self.catalog);
        let schema = tc.check_create_stream(stmt)?;
        let mut stream = StreamDefinition::new(&stmt.name, schema, "stream");
        for prop in &stmt.with_properties {
            stream.properties.insert(prop.key.clone(), prop.value.clone());
        }
        self.catalog.register_stream(stream)?;
        Ok(())
    }

    fn register_view(&mut self, stmt: &CreateViewStmt) -> PlanResult<()> {
        // First plan the underlying query to get its schema
        let tc = TypeChecker::new(&self.catalog);
        let schema = tc.check_select(&stmt.query)?;
        let view = ViewDefinition::new(&stmt.name, schema, format!("{:?}", stmt.query));
        self.catalog.register_view(view)?;
        Ok(())
    }

    fn resolve_schema(&self, name: &str) -> PlanResult<Schema> {
        if let Some(stream) = self.catalog.get_stream(name) {
            return Ok(stream.schema.clone());
        }
        if let Some(view) = self.catalog.get_view(name) {
            return Ok(view.schema.clone());
        }
        Err(StormFlowError::TypeError(format!(
            "unknown source '{}'",
            name
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lexer::Lexer;
    use crate::parser::Parser;

    fn parse(sql: &str) -> Vec<Statement> {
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
        ]);
        catalog
            .register_stream(StreamDefinition::new("orders", schema, "kafka"))
            .unwrap();

        let users = Schema::new(vec![
            ("user_id".into(), DataType::Int),
            ("email".into(), DataType::String),
        ]);
        catalog
            .register_stream(StreamDefinition::new("users", users, "kafka"))
            .unwrap();

        Planner::with_builtins(catalog).unwrap()
    }

    #[test]
    fn test_plan_simple_select() {
        let planner = setup_planner();
        let stmts = parse("SELECT id, name FROM orders");
        let stmt = match &stmts[0] {
            Statement::Select(s) => s,
            _ => panic!("expected SELECT"),
        };
        let plan = planner.plan_select(stmt).unwrap();
        // Should be Project -> Scan
        match &plan {
            LogicalPlan::Project { input, exprs, .. } => {
                assert_eq!(exprs.len(), 2);
                assert!(matches!(input.as_ref(), LogicalPlan::Scan { .. }));
            }
            other => panic!("expected Project, got {:?}", other),
        }
    }

    #[test]
    fn test_plan_select_with_where() {
        let planner = setup_planner();
        let stmts = parse("SELECT id FROM orders WHERE id > 5");
        let stmt = match &stmts[0] {
            Statement::Select(s) => s,
            _ => panic!("expected SELECT"),
        };
        let plan = planner.plan_select(stmt).unwrap();
        // Should be Project -> Filter -> Scan
        match &plan {
            LogicalPlan::Project { input, .. } => {
                assert!(matches!(input.as_ref(), LogicalPlan::Filter { .. }));
            }
            other => panic!("expected Project, got {:?}", other),
        }
    }

    #[test]
    fn test_plan_select_with_join() {
        let planner = setup_planner();
        let stmts =
            parse("SELECT id, email FROM orders INNER JOIN users ON id = user_id");
        let stmt = match &stmts[0] {
            Statement::Select(s) => s,
            _ => panic!("expected SELECT"),
        };
        let plan = planner.plan_select(stmt).unwrap();
        // Should be Project -> Join(Scan, Scan)
        match &plan {
            LogicalPlan::Project { input, .. } => {
                assert!(matches!(input.as_ref(), LogicalPlan::Join { .. }));
            }
            other => panic!("expected Project over Join, got {:?}", other),
        }
    }

    #[test]
    fn test_plan_select_with_group_by() {
        let planner = setup_planner();
        let stmts = parse("SELECT name, COUNT(id) FROM orders GROUP BY name");
        let stmt = match &stmts[0] {
            Statement::Select(s) => s,
            _ => panic!("expected SELECT"),
        };
        let plan = planner.plan_select(stmt).unwrap();
        // Should be Project -> Aggregate -> Scan
        match &plan {
            LogicalPlan::Project { input, .. } => {
                assert!(matches!(input.as_ref(), LogicalPlan::Aggregate { .. }));
            }
            other => panic!("expected Project over Aggregate, got {:?}", other),
        }
    }

    #[test]
    fn test_plan_create_stream_then_select() {
        let mut planner = Planner::with_builtins(Catalog::new()).unwrap();
        let stmts = parse(
            "CREATE STREAM clicks (user_id INT, url STRING); SELECT user_id FROM clicks",
        );
        let plans = planner.plan_statements(&stmts).unwrap();
        assert_eq!(plans.len(), 1);
        match &plans[0] {
            LogicalPlan::Project { input, exprs, .. } => {
                assert_eq!(exprs.len(), 1);
                assert!(matches!(input.as_ref(), LogicalPlan::Scan { source, .. } if source == "clicks"));
            }
            other => panic!("expected Project, got {:?}", other),
        }
    }

    #[test]
    fn test_plan_create_view_then_select() {
        let mut planner = setup_planner();
        let stmts = parse(
            "CREATE VIEW big_orders AS SELECT id, amount FROM orders WHERE amount > 100.0; \
             SELECT id FROM big_orders",
        );
        let plans = planner.plan_statements(&stmts).unwrap();
        assert_eq!(plans.len(), 1);
    }

    #[test]
    fn test_plan_select_star() {
        let planner = setup_planner();
        let stmts = parse("SELECT * FROM orders");
        let stmt = match &stmts[0] {
            Statement::Select(s) => s,
            _ => panic!("expected SELECT"),
        };
        let plan = planner.plan_select(stmt).unwrap();
        match &plan {
            LogicalPlan::Project { exprs, .. } => {
                assert_eq!(exprs.len(), 3); // id, name, amount
            }
            other => panic!("expected Project, got {:?}", other),
        }
    }

    #[test]
    fn test_plan_unknown_source_fails() {
        let planner = setup_planner();
        let stmts = parse("SELECT id FROM nonexistent");
        let stmt = match &stmts[0] {
            Statement::Select(s) => s,
            _ => panic!("expected SELECT"),
        };
        assert!(planner.plan_select(stmt).is_err());
    }

    #[test]
    fn test_plan_with_having() {
        let planner = setup_planner();
        let stmts = parse(
            "SELECT name, SUM(amount) FROM orders GROUP BY name HAVING SUM(amount) > 100.0",
        );
        let stmt = match &stmts[0] {
            Statement::Select(s) => s,
            _ => panic!("expected SELECT"),
        };
        let plan = planner.plan_select(stmt).unwrap();
        // Project -> Filter(HAVING) -> Aggregate -> Scan
        match &plan {
            LogicalPlan::Project { input, .. } => match input.as_ref() {
                LogicalPlan::Filter { input, .. } => {
                    assert!(matches!(input.as_ref(), LogicalPlan::Aggregate { .. }));
                }
                other => panic!("expected Filter after Project, got {:?}", other),
            },
            other => panic!("expected Project, got {:?}", other),
        }
    }

    #[test]
    fn test_plan_create_function_then_use() {
        let mut planner = Planner::with_builtins(Catalog::new()).unwrap();
        let stmts = parse(
            "CREATE STREAM s1 (x INT, y INT); \
             CREATE FUNCTION my_add(a INT, b INT) RETURNS INT LANGUAGE 'sql' AS 'a + b'; \
             SELECT my_add(x, y) FROM s1",
        );
        let plans = planner.plan_statements(&stmts).unwrap();
        assert_eq!(plans.len(), 1);
    }
}
