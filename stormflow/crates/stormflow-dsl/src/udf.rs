//! User-defined function (UDF) registration utilities.

use stormflow_core::{Catalog, DataType, UdfSignature};

use crate::ast::{CreateFunctionStmt, DataTypeAst};

/// Convert an AST data-type to a core DataType.
pub fn ast_type_to_core(dt: &DataTypeAst) -> DataType {
    match dt {
        DataTypeAst::Int => DataType::Int,
        DataTypeAst::Float => DataType::Double,
        DataTypeAst::String => DataType::String,
        DataTypeAst::Bool => DataType::Boolean,
        DataTypeAst::Timestamp => DataType::Timestamp,
    }
}

/// UDF registry that wraps a catalog and provides helpers for registering
/// built-in aggregate functions as well as user-defined functions.
pub struct UdfRegistry<'a> {
    catalog: &'a mut Catalog,
}

impl<'a> UdfRegistry<'a> {
    pub fn new(catalog: &'a mut Catalog) -> Self {
        Self { catalog }
    }

    /// Register built-in aggregate and scalar functions.
    pub fn register_builtins(&mut self) -> stormflow_core::Result<()> {
        let numeric_types = [DataType::Int, DataType::BigInt, DataType::Float, DataType::Double];

        for dt in &numeric_types {
            // SUM(numeric) -> numeric
            self.catalog.register_udf(UdfSignature::new(
                "sum",
                vec![dt.clone()],
                dt.clone(),
            ))?;
            // AVG(numeric) -> Double
            self.catalog.register_udf(UdfSignature::new(
                "avg",
                vec![dt.clone()],
                DataType::Double,
            ))?;
            // MIN(numeric) -> numeric
            self.catalog.register_udf(UdfSignature::new(
                "min",
                vec![dt.clone()],
                dt.clone(),
            ))?;
            // MAX(numeric) -> numeric
            self.catalog.register_udf(UdfSignature::new(
                "max",
                vec![dt.clone()],
                dt.clone(),
            ))?;
        }

        // MIN/MAX for String and Timestamp
        for dt in &[DataType::String, DataType::Timestamp] {
            self.catalog.register_udf(UdfSignature::new(
                "min",
                vec![dt.clone()],
                dt.clone(),
            ))?;
            self.catalog.register_udf(UdfSignature::new(
                "max",
                vec![dt.clone()],
                dt.clone(),
            ))?;
        }

        // COUNT(*) — represented as count with zero args
        self.catalog
            .register_udf(UdfSignature::new("count", vec![], DataType::BigInt))?;

        // COUNT(any) -> BigInt  (one overload per type)
        for dt in &[
            DataType::Int,
            DataType::BigInt,
            DataType::Float,
            DataType::Double,
            DataType::String,
            DataType::Boolean,
            DataType::Timestamp,
        ] {
            self.catalog.register_udf(UdfSignature::new(
                "count",
                vec![dt.clone()],
                DataType::BigInt,
            ))?;
        }

        // UPPER / LOWER
        self.catalog.register_udf(UdfSignature::new(
            "upper",
            vec![DataType::String],
            DataType::String,
        ))?;
        self.catalog.register_udf(UdfSignature::new(
            "lower",
            vec![DataType::String],
            DataType::String,
        ))?;

        // CONCAT(String, String) -> String
        self.catalog.register_udf(UdfSignature::new(
            "concat",
            vec![DataType::String, DataType::String],
            DataType::String,
        ))?;

        // LENGTH(String) -> Int
        self.catalog.register_udf(UdfSignature::new(
            "length",
            vec![DataType::String],
            DataType::Int,
        ))?;

        // ABS for numeric types
        for dt in &numeric_types {
            self.catalog.register_udf(UdfSignature::new(
                "abs",
                vec![dt.clone()],
                dt.clone(),
            ))?;
        }

        // COALESCE — register common arities (we treat it specially in the type checker)
        // We'll skip registering it here; the type checker handles it.

        Ok(())
    }

    /// Register a user-defined function from a CREATE FUNCTION statement.
    pub fn register_from_ast(
        &mut self,
        stmt: &CreateFunctionStmt,
    ) -> stormflow_core::Result<()> {
        let param_types: Vec<DataType> = stmt
            .params
            .iter()
            .map(|p| ast_type_to_core(&p.data_type))
            .collect();
        let return_type = ast_type_to_core(&stmt.return_type);
        self.catalog.register_udf(UdfSignature::new(
            &stmt.name,
            param_types,
            return_type,
        ))
    }

    /// Resolve a function by name and argument types.
    pub fn resolve(
        &self,
        name: &str,
        arg_types: &[DataType],
    ) -> Option<&UdfSignature> {
        self.catalog.resolve_udf(name, arg_types)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use stormflow_core::Catalog;
    use crate::ast::{DataTypeAst, FieldDef};
    use crate::token::Span;

    fn dummy_span() -> Span {
        Span { start: 0, end: 0, line: 1, col: 1 }
    }

    #[test]
    fn test_ast_type_to_core_int() {
        assert_eq!(ast_type_to_core(&DataTypeAst::Int), DataType::Int);
    }

    #[test]
    fn test_ast_type_to_core_float() {
        assert_eq!(ast_type_to_core(&DataTypeAst::Float), DataType::Double);
    }

    #[test]
    fn test_ast_type_to_core_bool() {
        assert_eq!(ast_type_to_core(&DataTypeAst::Bool), DataType::Boolean);
    }

    #[test]
    fn test_ast_type_to_core_timestamp() {
        assert_eq!(ast_type_to_core(&DataTypeAst::Timestamp), DataType::Timestamp);
    }

    #[test]
    fn test_ast_type_to_core_string() {
        assert_eq!(ast_type_to_core(&DataTypeAst::String), DataType::String);
    }

    #[test]
    fn test_register_builtins() {
        let mut catalog = Catalog::new();
        let mut reg = UdfRegistry::new(&mut catalog);
        reg.register_builtins().unwrap();

        // SUM(Int)
        assert!(catalog.resolve_udf("sum", &[DataType::Int]).is_some());
        // COUNT()
        assert!(catalog.resolve_udf("count", &[]).is_some());
        // UPPER(String)
        assert!(catalog.resolve_udf("upper", &[DataType::String]).is_some());
    }

    #[test]
    fn test_register_from_ast() {
        let mut catalog = Catalog::new();
        let mut reg = UdfRegistry::new(&mut catalog);
        let stmt = CreateFunctionStmt {
            name: "my_add".into(),
            params: vec![
                FieldDef {
                    name: "a".into(),
                    data_type: DataTypeAst::Int,
                    not_null: false,
                    span: dummy_span(),
                },
                FieldDef {
                    name: "b".into(),
                    data_type: DataTypeAst::Int,
                    not_null: false,
                    span: dummy_span(),
                },
            ],
            return_type: DataTypeAst::Int,
            language: "sql".into(),
            body: "a + b".into(),
            span: dummy_span(),
        };
        reg.register_from_ast(&stmt).unwrap();
        assert!(catalog
            .resolve_udf("my_add", &[DataType::Int, DataType::Int])
            .is_some());
    }

    #[test]
    fn test_resolve_missing_udf() {
        let mut catalog = Catalog::new();
        let reg = UdfRegistry::new(&mut catalog);
        assert!(reg.resolve("nonexistent", &[DataType::Int]).is_none());
    }

    #[test]
    fn test_builtin_avg_returns_double() {
        let mut catalog = Catalog::new();
        let mut reg = UdfRegistry::new(&mut catalog);
        reg.register_builtins().unwrap();
        let sig = catalog.resolve_udf("avg", &[DataType::Int]).unwrap();
        assert_eq!(sig.return_type, DataType::Double);
    }
}
