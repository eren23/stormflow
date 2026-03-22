//! Static type checker for StormFlow SQL statements.
//!
//! Resolves column references against catalog schemas, infers expression types,
//! validates aggregate usage with GROUP BY, enforces boolean predicates in
//! JOIN/WHERE/HAVING, validates CAST compatibility, and checks LIKE/BETWEEN/IN
//! operand types.

use std::collections::HashMap;

use stormflow_core::{Catalog, DataType, Schema, StormFlowError};

use crate::ast::*;
use crate::udf::ast_type_to_core;

/// Result alias for type-check operations.
pub type TcResult<T> = Result<T, StormFlowError>;

/// Known aggregate function names (case-insensitive matching already lowered).
pub const AGGREGATE_FUNCS: &[&str] = &["count", "sum", "avg", "min", "max"];

fn is_aggregate(name: &str) -> bool {
    AGGREGATE_FUNCS.contains(&name.to_lowercase().as_str())
}

/// Returns `true` if `dt` is one of the numeric types.
fn is_numeric(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int | DataType::BigInt | DataType::Float | DataType::Double
    )
}

/// Check whether a CAST from `src` to `target` is allowed.
fn cast_compatible(src: &DataType, target: &DataType) -> bool {
    use DataType::*;
    if src == target || *src == Null {
        return true;
    }
    match (src, target) {
        // numeric <-> numeric
        (s, t) if is_numeric(s) && is_numeric(t) => true,
        // numeric <-> String
        (s, String) if is_numeric(s) => true,
        (String, t) if is_numeric(t) => true,
        // Boolean <-> String
        (Boolean, String) | (String, Boolean) => true,
        // Boolean <-> Int
        (Boolean, Int) | (Int, Boolean) => true,
        // Timestamp <-> Int/BigInt/String
        (Timestamp, Int) | (Timestamp, BigInt) | (Timestamp, String) => true,
        (Int, Timestamp) | (BigInt, Timestamp) | (String, Timestamp) => true,
        _ => false,
    }
}

/// Widen two numeric types to their common supertype.
fn numeric_supertype(a: &DataType, b: &DataType) -> DataType {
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
    if rank(a) >= rank(b) {
        a.clone()
    } else {
        b.clone()
    }
}

/// Static type checker.
pub struct TypeChecker<'a> {
    catalog: &'a Catalog,
}

/// Scope collects all columns available in the current query context.
#[derive(Debug, Clone)]
pub(crate) struct Scope {
    /// Map from (optional_table, column_name) -> DataType
    columns: HashMap<(Option<String>, String), DataType>,
    /// Whether we are in a GROUP BY context (aggregates are required for
    /// non-group-by columns).
    has_group_by: bool,
    /// The set of group-by expression column names (simplified: only bare column refs).
    group_by_columns: Vec<String>,
}

impl Scope {
    fn new() -> Self {
        Self {
            columns: HashMap::new(),
            has_group_by: false,
            group_by_columns: Vec::new(),
        }
    }

    fn add_schema(&mut self, table: Option<&str>, schema: &Schema) {
        for (name, dt) in schema.fields() {
            self.columns
                .insert((table.map(|s| s.to_string()), name.clone()), dt.clone());
            // Also insert without table qualifier for unqualified lookups
            if table.is_some() {
                self.columns
                    .entry((None, name.clone()))
                    .or_insert_with(|| dt.clone());
            }
        }
    }

    fn resolve_column(&self, table: &Option<String>, name: &str) -> TcResult<DataType> {
        // Try exact match first
        if let Some(dt) = self.columns.get(&(table.clone(), name.to_string())) {
            return Ok(dt.clone());
        }
        // If qualified lookup failed, no fallback
        if table.is_some() {
            return Err(StormFlowError::TypeError(format!(
                "unknown column '{}.{}'",
                table.as_ref().unwrap(),
                name
            )));
        }
        Err(StormFlowError::TypeError(format!(
            "unknown column '{}'",
            name
        )))
    }
}

impl<'a> TypeChecker<'a> {
    pub fn new(catalog: &'a Catalog) -> Self {
        Self { catalog }
    }

    /// Type-check a CREATE STREAM statement (validate field types are valid).
    pub fn check_create_stream(&self, stmt: &CreateStreamStmt) -> TcResult<Schema> {
        let mut fields = Vec::new();
        let mut seen = HashMap::new();
        for f in &stmt.fields {
            if seen.contains_key(&f.name) {
                return Err(StormFlowError::TypeError(format!(
                    "duplicate field '{}' in stream '{}'",
                    f.name, stmt.name
                )));
            }
            seen.insert(f.name.clone(), true);
            fields.push((f.name.clone(), ast_type_to_core(&f.data_type)));
        }
        Ok(Schema::new(fields))
    }

    /// Type-check a SELECT statement, returning the output schema.
    pub fn check_select(&self, stmt: &SelectStmt) -> TcResult<Schema> {
        let mut scope = Scope::new();

        // Resolve FROM source
        if let Some(from) = &stmt.from {
            let schema = self.resolve_source(&from.source)?;
            let table_name = from.alias.as_deref().unwrap_or(&from.source);
            scope.add_schema(Some(table_name), &schema);
        }

        // Resolve JOINs
        for join in &stmt.joins {
            let schema = self.resolve_source(&join.source)?;
            let table_name = join.alias.as_deref().unwrap_or(&join.source);
            scope.add_schema(Some(table_name), &schema);

            // JOIN ON must be boolean
            let on_type = self.infer_expr_type(&join.on, &scope)?;
            if on_type != DataType::Boolean {
                return Err(StormFlowError::TypeError(format!(
                    "JOIN ON condition must be Boolean, got {}",
                    on_type
                )));
            }
        }

        // Check WHERE clause — must be boolean
        if let Some(where_expr) = &stmt.where_clause {
            let wt = self.infer_expr_type(where_expr, &scope)?;
            if wt != DataType::Boolean {
                return Err(StormFlowError::TypeError(format!(
                    "WHERE clause must be Boolean, got {}",
                    wt
                )));
            }
        }

        // GROUP BY
        if !stmt.group_by.is_empty() {
            scope.has_group_by = true;
            for gb in &stmt.group_by {
                self.infer_expr_type(gb, &scope)?;
                if let Expr::Column { name, .. } = gb {
                    scope.group_by_columns.push(name.clone());
                }
            }
        }

        // Check HAVING — must be boolean and only valid with GROUP BY
        if let Some(having_expr) = &stmt.having {
            if !scope.has_group_by {
                return Err(StormFlowError::TypeError(
                    "HAVING without GROUP BY".to_string(),
                ));
            }
            let ht = self.infer_expr_type(having_expr, &scope)?;
            if ht != DataType::Boolean {
                return Err(StormFlowError::TypeError(format!(
                    "HAVING clause must be Boolean, got {}",
                    ht
                )));
            }
        }

        // Build output schema from select items
        let mut output_fields = Vec::new();
        for (i, item) in stmt.items.iter().enumerate() {
            match item {
                SelectItem::Wildcard { .. } => {
                    // Expand all columns from scope (unqualified entries only for dedup)
                    if let Some(from) = &stmt.from {
                        let schema = self.resolve_source(&from.source)?;
                        for (name, dt) in schema.fields() {
                            output_fields.push((name.clone(), dt.clone()));
                        }
                    }
                    for join in &stmt.joins {
                        let schema = self.resolve_source(&join.source)?;
                        for (name, dt) in schema.fields() {
                            output_fields.push((name.clone(), dt.clone()));
                        }
                    }
                }
                SelectItem::Expr { expr, alias } => {
                    // Validate aggregate discipline
                    if scope.has_group_by {
                        self.check_aggregate_discipline(expr, &scope)?;
                    }
                    let dt = self.infer_expr_type(expr, &scope)?;
                    let col_name = if let Some(a) = alias {
                        a.clone()
                    } else {
                        match expr {
                            Expr::Column { name, .. } => name.clone(),
                            Expr::FunctionCall { name, .. } => name.clone(),
                            _ => format!("_col{}", i),
                        }
                    };
                    output_fields.push((col_name, dt));
                }
            }
        }

        Ok(Schema::new(output_fields))
    }

    /// Infer the DataType of an expression.
    pub(crate) fn infer_expr_type(&self, expr: &Expr, scope: &Scope) -> TcResult<DataType> {
        match expr {
            Expr::Column { name, table, .. } => scope.resolve_column(table, name),

            Expr::Literal { value, .. } => Ok(literal_type(value)),

            Expr::BinaryOp {
                left, op, right, ..
            } => {
                let lt = self.infer_expr_type(left, scope)?;
                let rt = self.infer_expr_type(right, scope)?;
                infer_binary_op_type(&lt, op, &rt)
            }

            Expr::UnaryOp { op, operand, .. } => {
                let t = self.infer_expr_type(operand, scope)?;
                match op {
                    UnaryOperator::Not => {
                        if t != DataType::Boolean {
                            return Err(StormFlowError::TypeError(format!(
                                "NOT requires Boolean, got {}",
                                t
                            )));
                        }
                        Ok(DataType::Boolean)
                    }
                    UnaryOperator::Minus => {
                        if !is_numeric(&t) {
                            return Err(StormFlowError::TypeError(format!(
                                "unary minus requires numeric type, got {}",
                                t
                            )));
                        }
                        Ok(t)
                    }
                }
            }

            Expr::FunctionCall {
                name, args, ..
            } => {
                let arg_types: Vec<DataType> = args
                    .iter()
                    .filter(|a| !matches!(a, Expr::Star { .. }))
                    .map(|a| self.infer_expr_type(a, scope))
                    .collect::<TcResult<Vec<_>>>()?;

                // Try catalog UDF resolution
                let lower_name = name.to_lowercase();
                if let Some(sig) =
                    self.catalog.resolve_udf(&lower_name, &arg_types)
                {
                    return Ok(sig.return_type.clone());
                }

                // COUNT(*) special case
                if lower_name == "count"
                    && args.len() == 1
                    && matches!(args[0], Expr::Star { .. })
                {
                    if let Some(sig) = self.catalog.resolve_udf("count", &[]) {
                        return Ok(sig.return_type.clone());
                    }
                    return Ok(DataType::BigInt);
                }

                // Fallback for known aggregates when builtins aren't registered
                if is_aggregate(&lower_name) {
                    return match lower_name.as_str() {
                        "count" => Ok(DataType::BigInt),
                        "sum" | "min" | "max" => {
                            if arg_types.is_empty() {
                                Ok(DataType::Int)
                            } else {
                                Ok(arg_types[0].clone())
                            }
                        }
                        "avg" => Ok(DataType::Double),
                        _ => Ok(DataType::Null),
                    };
                }

                Err(StormFlowError::TypeError(format!(
                    "unknown function '{}' with argument types [{}]",
                    name,
                    arg_types
                        .iter()
                        .map(|t| t.to_string())
                        .collect::<Vec<_>>()
                        .join(", ")
                )))
            }

            Expr::Cast {
                expr, data_type, ..
            } => {
                let src = self.infer_expr_type(expr, scope)?;
                let target = ast_type_to_core(data_type);
                if !cast_compatible(&src, &target) {
                    return Err(StormFlowError::TypeError(format!(
                        "cannot CAST {} to {}",
                        src, target
                    )));
                }
                Ok(target)
            }

            Expr::Case {
                operand,
                when_clauses,
                else_clause,
                ..
            } => {
                if let Some(op) = operand {
                    self.infer_expr_type(op, scope)?;
                }
                let mut result_type: Option<DataType> = None;
                for (when_expr, then_expr) in when_clauses {
                    self.infer_expr_type(when_expr, scope)?;
                    let tt = self.infer_expr_type(then_expr, scope)?;
                    if let Some(ref rt) = result_type {
                        if *rt != tt && !(*rt == DataType::Null) && tt != DataType::Null {
                            // Try numeric widening
                            if is_numeric(rt) && is_numeric(&tt) {
                                result_type = Some(numeric_supertype(rt, &tt));
                            }
                            // Otherwise keep first non-null type
                        }
                    } else {
                        result_type = Some(tt);
                    }
                }
                if let Some(else_expr) = else_clause {
                    let et = self.infer_expr_type(else_expr, scope)?;
                    if let Some(ref rt) = result_type {
                        if is_numeric(rt) && is_numeric(&et) {
                            result_type = Some(numeric_supertype(rt, &et));
                        }
                    } else {
                        result_type = Some(et);
                    }
                }
                Ok(result_type.unwrap_or(DataType::Null))
            }

            Expr::IsNull { expr, .. } => {
                self.infer_expr_type(expr, scope)?;
                Ok(DataType::Boolean)
            }

            Expr::Between {
                expr, low, high, ..
            } => {
                let et = self.infer_expr_type(expr, scope)?;
                let lt = self.infer_expr_type(low, scope)?;
                let ht = self.infer_expr_type(high, scope)?;
                // All three must be compatible (same type family)
                if !types_comparable(&et, &lt) || !types_comparable(&et, &ht) {
                    return Err(StormFlowError::TypeError(format!(
                        "BETWEEN operand types incompatible: {} BETWEEN {} AND {}",
                        et, lt, ht
                    )));
                }
                Ok(DataType::Boolean)
            }

            Expr::Like { expr, pattern, .. } => {
                let et = self.infer_expr_type(expr, scope)?;
                let pt = self.infer_expr_type(pattern, scope)?;
                if et != DataType::String {
                    return Err(StormFlowError::TypeError(format!(
                        "LIKE requires String operand, got {}",
                        et
                    )));
                }
                if pt != DataType::String {
                    return Err(StormFlowError::TypeError(format!(
                        "LIKE pattern must be String, got {}",
                        pt
                    )));
                }
                Ok(DataType::Boolean)
            }

            Expr::InList { expr, list, .. } => {
                let et = self.infer_expr_type(expr, scope)?;
                for item in list {
                    let it = self.infer_expr_type(item, scope)?;
                    if !types_comparable(&et, &it) {
                        return Err(StormFlowError::TypeError(format!(
                            "IN list type mismatch: {} vs {}",
                            et, it
                        )));
                    }
                }
                Ok(DataType::Boolean)
            }

            Expr::Nested { expr, .. } => self.infer_expr_type(expr, scope),

            Expr::Star { .. } => Ok(DataType::Null),
        }
    }

    fn resolve_source(&self, name: &str) -> TcResult<Schema> {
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

    /// Validate that non-aggregate expressions in SELECT are in the GROUP BY list.
    fn check_aggregate_discipline(&self, expr: &Expr, scope: &Scope) -> TcResult<()> {
        match expr {
            Expr::FunctionCall { name, .. } if is_aggregate(name) => {
                // Aggregate call — allowed
                Ok(())
            }
            Expr::Column { name, .. } => {
                if !scope.group_by_columns.contains(name) {
                    return Err(StormFlowError::TypeError(format!(
                        "column '{}' must appear in GROUP BY or be in an aggregate function",
                        name
                    )));
                }
                Ok(())
            }
            Expr::BinaryOp { left, right, .. } => {
                self.check_aggregate_discipline(left, scope)?;
                self.check_aggregate_discipline(right, scope)?;
                Ok(())
            }
            Expr::UnaryOp { operand, .. } => self.check_aggregate_discipline(operand, scope),
            Expr::Nested { expr, .. } => self.check_aggregate_discipline(expr, scope),
            Expr::Cast { expr, .. } => self.check_aggregate_discipline(expr, scope),
            _ => Ok(()),
        }
    }
}

/// Infer the type of a literal value.
fn literal_type(value: &LiteralValue) -> DataType {
    match value {
        LiteralValue::Int(_) => DataType::Int,
        LiteralValue::Float(_) => DataType::Double,
        LiteralValue::String(_) => DataType::String,
        LiteralValue::Bool(_) => DataType::Boolean,
        LiteralValue::Null => DataType::Null,
        LiteralValue::Duration(_) => DataType::String,
    }
}

/// Infer the result type of a binary operation.
fn infer_binary_op_type(
    left: &DataType,
    op: &BinaryOperator,
    right: &DataType,
) -> TcResult<DataType> {
    match op {
        // Arithmetic operators → numeric
        BinaryOperator::Add
        | BinaryOperator::Sub
        | BinaryOperator::Mul
        | BinaryOperator::Div
        | BinaryOperator::Mod => {
            if !is_numeric(left) || !is_numeric(right) {
                return Err(StormFlowError::TypeError(format!(
                    "arithmetic requires numeric types, got {} and {}",
                    left, right
                )));
            }
            Ok(numeric_supertype(left, right))
        }
        // Comparison operators → Boolean
        BinaryOperator::Eq
        | BinaryOperator::Neq
        | BinaryOperator::Lt
        | BinaryOperator::Gt
        | BinaryOperator::LtEq
        | BinaryOperator::GtEq => {
            if !types_comparable(left, right) {
                return Err(StormFlowError::TypeError(format!(
                    "cannot compare {} with {}",
                    left, right
                )));
            }
            Ok(DataType::Boolean)
        }
        // Logical operators → Boolean
        BinaryOperator::And | BinaryOperator::Or => {
            if *left != DataType::Boolean || *right != DataType::Boolean {
                return Err(StormFlowError::TypeError(format!(
                    "logical operator requires Boolean, got {} and {}",
                    left, right
                )));
            }
            Ok(DataType::Boolean)
        }
        // String concatenation
        BinaryOperator::Concat => {
            if *left != DataType::String || *right != DataType::String {
                return Err(StormFlowError::TypeError(format!(
                    "|| requires String, got {} and {}",
                    left, right
                )));
            }
            Ok(DataType::String)
        }
    }
}

/// Check if two types can be compared (equality, ordering).
fn types_comparable(a: &DataType, b: &DataType) -> bool {
    if *a == DataType::Null || *b == DataType::Null {
        return true;
    }
    if a == b {
        return true;
    }
    // All numeric types are comparable to each other
    if is_numeric(a) && is_numeric(b) {
        return true;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lexer::Lexer;
    use crate::parser::Parser;
    use crate::udf::UdfRegistry;
    use stormflow_core::{Catalog, Schema, StreamDefinition};

    fn setup_catalog() -> Catalog {
        let mut catalog = Catalog::new();
        let schema = Schema::new(vec![
            ("id".into(), DataType::Int),
            ("name".into(), DataType::String),
            ("amount".into(), DataType::Double),
            ("active".into(), DataType::Boolean),
            ("ts".into(), DataType::Timestamp),
        ]);
        catalog
            .register_stream(StreamDefinition::new("orders", schema, "kafka"))
            .unwrap();

        let users_schema = Schema::new(vec![
            ("user_id".into(), DataType::Int),
            ("email".into(), DataType::String),
        ]);
        catalog
            .register_stream(StreamDefinition::new("users", users_schema, "kafka"))
            .unwrap();

        // Register builtins
        {
            let mut reg = UdfRegistry::new(&mut catalog);
            reg.register_builtins().unwrap();
        }

        catalog
    }

    fn parse_select(sql: &str) -> SelectStmt {
        let tokens = Lexer::new(sql).tokenize();
        let mut parser = Parser::new(tokens);
        let stmts = parser.parse().unwrap();
        match stmts.into_iter().next().unwrap() {
            Statement::Select(s) => s,
            _ => panic!("expected SELECT"),
        }
    }

    // --- Type error tests ---

    #[test]
    fn test_unknown_source() {
        let catalog = setup_catalog();
        let tc = TypeChecker::new(&catalog);
        let stmt = parse_select("SELECT * FROM nonexistent");
        assert!(tc.check_select(&stmt).is_err());
    }

    #[test]
    fn test_unknown_column() {
        let catalog = setup_catalog();
        let tc = TypeChecker::new(&catalog);
        let stmt = parse_select("SELECT no_such_col FROM orders");
        assert!(tc.check_select(&stmt).is_err());
    }

    #[test]
    fn test_arithmetic_on_string() {
        let catalog = setup_catalog();
        let tc = TypeChecker::new(&catalog);
        let stmt = parse_select("SELECT name + 1 FROM orders");
        assert!(tc.check_select(&stmt).is_err());
    }

    #[test]
    fn test_where_not_boolean() {
        let catalog = setup_catalog();
        let tc = TypeChecker::new(&catalog);
        let stmt = parse_select("SELECT id FROM orders WHERE name");
        assert!(tc.check_select(&stmt).is_err());
    }

    #[test]
    fn test_having_without_group_by() {
        let catalog = setup_catalog();
        let tc = TypeChecker::new(&catalog);
        let stmt = parse_select("SELECT id FROM orders HAVING id > 1");
        assert!(tc.check_select(&stmt).is_err());
    }

    #[test]
    fn test_aggregate_without_group_by_column() {
        let catalog = setup_catalog();
        let tc = TypeChecker::new(&catalog);
        let stmt = parse_select("SELECT name, COUNT(id) FROM orders GROUP BY id");
        assert!(tc.check_select(&stmt).is_err());
    }

    #[test]
    fn test_like_on_non_string() {
        let catalog = setup_catalog();
        let tc = TypeChecker::new(&catalog);
        let stmt = parse_select("SELECT id FROM orders WHERE id LIKE '%foo%'");
        assert!(tc.check_select(&stmt).is_err());
    }

    #[test]
    fn test_cast_incompatible() {
        let catalog = setup_catalog();
        let tc = TypeChecker::new(&catalog);
        let stmt = parse_select("SELECT CAST(active AS TIMESTAMP) FROM orders");
        assert!(tc.check_select(&stmt).is_err());
    }

    #[test]
    fn test_concat_non_string() {
        let catalog = setup_catalog();
        let tc = TypeChecker::new(&catalog);
        let stmt = parse_select("SELECT id || amount FROM orders");
        assert!(tc.check_select(&stmt).is_err());
    }

    #[test]
    fn test_not_on_non_boolean() {
        let catalog = setup_catalog();
        let tc = TypeChecker::new(&catalog);
        let stmt = parse_select("SELECT NOT id FROM orders");
        assert!(tc.check_select(&stmt).is_err());
    }

    #[test]
    fn test_in_list_type_mismatch() {
        let catalog = setup_catalog();
        let tc = TypeChecker::new(&catalog);
        let stmt = parse_select("SELECT id FROM orders WHERE name IN (1, 2, 3)");
        assert!(tc.check_select(&stmt).is_err());
    }

    #[test]
    fn test_between_type_mismatch() {
        let catalog = setup_catalog();
        let tc = TypeChecker::new(&catalog);
        let stmt = parse_select("SELECT id FROM orders WHERE name BETWEEN 1 AND 10");
        assert!(tc.check_select(&stmt).is_err());
    }

    // --- Success tests ---

    #[test]
    fn test_valid_select_star() {
        let catalog = setup_catalog();
        let tc = TypeChecker::new(&catalog);
        let stmt = parse_select("SELECT * FROM orders");
        let schema = tc.check_select(&stmt).unwrap();
        assert_eq!(schema.len(), 5);
    }

    #[test]
    fn test_valid_where_boolean() {
        let catalog = setup_catalog();
        let tc = TypeChecker::new(&catalog);
        let stmt = parse_select("SELECT id FROM orders WHERE active");
        let schema = tc.check_select(&stmt).unwrap();
        assert_eq!(schema.len(), 1);
        assert_eq!(schema.field(0).unwrap().1, DataType::Int);
    }

    #[test]
    fn test_valid_group_by_with_aggregate() {
        let catalog = setup_catalog();
        let tc = TypeChecker::new(&catalog);
        let stmt = parse_select("SELECT name, COUNT(id) FROM orders GROUP BY name");
        let schema = tc.check_select(&stmt).unwrap();
        assert_eq!(schema.len(), 2);
    }

    #[test]
    fn test_valid_cast_int_to_string() {
        let catalog = setup_catalog();
        let tc = TypeChecker::new(&catalog);
        let stmt = parse_select("SELECT CAST(id AS STRING) FROM orders");
        let schema = tc.check_select(&stmt).unwrap();
        assert_eq!(schema.field(0).unwrap().1, DataType::String);
    }

    #[test]
    fn test_valid_arithmetic() {
        let catalog = setup_catalog();
        let tc = TypeChecker::new(&catalog);
        let stmt = parse_select("SELECT id + 1 FROM orders");
        let schema = tc.check_select(&stmt).unwrap();
        assert_eq!(schema.field(0).unwrap().1, DataType::Int);
    }

    #[test]
    fn test_valid_like() {
        let catalog = setup_catalog();
        let tc = TypeChecker::new(&catalog);
        let stmt = parse_select("SELECT id FROM orders WHERE name LIKE '%test%'");
        tc.check_select(&stmt).unwrap();
    }

    #[test]
    fn test_valid_between() {
        let catalog = setup_catalog();
        let tc = TypeChecker::new(&catalog);
        let stmt = parse_select("SELECT id FROM orders WHERE amount BETWEEN 1.0 AND 100.0");
        tc.check_select(&stmt).unwrap();
    }

    #[test]
    fn test_valid_in_list() {
        let catalog = setup_catalog();
        let tc = TypeChecker::new(&catalog);
        let stmt = parse_select("SELECT id FROM orders WHERE id IN (1, 2, 3)");
        tc.check_select(&stmt).unwrap();
    }

    #[test]
    fn test_create_stream_duplicate_field() {
        let catalog = setup_catalog();
        let tc = TypeChecker::new(&catalog);
        let stmt = CreateStreamStmt {
            name: "bad".into(),
            fields: vec![
                FieldDef {
                    name: "x".into(),
                    data_type: DataTypeAst::Int,
                    not_null: false,
                    span: crate::token::Span {
                        start: 0,
                        end: 0,
                        line: 1,
                        col: 1,
                    },
                },
                FieldDef {
                    name: "x".into(),
                    data_type: DataTypeAst::String,
                    not_null: false,
                    span: crate::token::Span {
                        start: 0,
                        end: 0,
                        line: 1,
                        col: 1,
                    },
                },
            ],
            with_properties: vec![],
            span: crate::token::Span {
                start: 0,
                end: 0,
                line: 1,
                col: 1,
            },
        };
        assert!(tc.check_create_stream(&stmt).is_err());
    }

    #[test]
    fn test_create_stream_valid() {
        let catalog = setup_catalog();
        let tc = TypeChecker::new(&catalog);
        let stmt = CreateStreamStmt {
            name: "new_stream".into(),
            fields: vec![FieldDef {
                name: "val".into(),
                data_type: DataTypeAst::Int,
                not_null: false,
                span: crate::token::Span {
                    start: 0,
                    end: 0,
                    line: 1,
                    col: 1,
                },
            }],
            with_properties: vec![],
            span: crate::token::Span {
                start: 0,
                end: 0,
                line: 1,
                col: 1,
            },
        };
        let schema = tc.check_create_stream(&stmt).unwrap();
        assert_eq!(schema.len(), 1);
        assert_eq!(schema.field(0).unwrap().1, DataType::Int);
    }

    #[test]
    fn test_join_on_must_be_boolean() {
        let catalog = setup_catalog();
        let tc = TypeChecker::new(&catalog);
        let stmt = parse_select(
            "SELECT id FROM orders INNER JOIN users ON orders.name",
        );
        assert!(tc.check_select(&stmt).is_err());
    }

    #[test]
    fn test_unary_minus_on_string() {
        let catalog = setup_catalog();
        let tc = TypeChecker::new(&catalog);
        let stmt = parse_select("SELECT -name FROM orders");
        assert!(tc.check_select(&stmt).is_err());
    }
}
