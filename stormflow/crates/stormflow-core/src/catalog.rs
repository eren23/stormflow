use std::collections::HashMap;
use crate::types::{DataType, Schema};
use crate::error::{StormFlowError, Result};

/// Definition of a stream in the catalog
#[derive(Debug, Clone)]
pub struct StreamDefinition {
    pub name: String,
    pub schema: Schema,
    pub source_type: String,
    pub properties: HashMap<String, String>,
}

impl StreamDefinition {
    pub fn new(name: impl Into<String>, schema: Schema, source_type: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            schema,
            source_type: source_type.into(),
            properties: HashMap::new(),
        }
    }

    pub fn with_property(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.properties.insert(key.into(), value.into());
        self
    }
}

/// Definition of a materialized view
#[derive(Debug, Clone)]
pub struct ViewDefinition {
    pub name: String,
    pub schema: Schema,
    pub query: String,
}

impl ViewDefinition {
    pub fn new(name: impl Into<String>, schema: Schema, query: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            schema,
            query: query.into(),
        }
    }
}

/// Signature of a user-defined function
#[derive(Debug, Clone)]
pub struct UdfSignature {
    pub name: String,
    pub param_types: Vec<DataType>,
    pub return_type: DataType,
}

impl UdfSignature {
    pub fn new(name: impl Into<String>, param_types: Vec<DataType>, return_type: DataType) -> Self {
        Self {
            name: name.into(),
            param_types,
            return_type,
        }
    }
}

/// Central catalog for managing stream metadata
#[derive(Debug, Clone, Default)]
pub struct Catalog {
    streams: HashMap<String, StreamDefinition>,
    views: HashMap<String, ViewDefinition>,
    udfs: HashMap<String, Vec<UdfSignature>>,
}

impl Catalog {
    pub fn new() -> Self {
        Self::default()
    }

    // Stream operations
    pub fn register_stream(&mut self, stream: StreamDefinition) -> Result<()> {
        if self.streams.contains_key(&stream.name) {
            return Err(StormFlowError::CatalogError(
                format!("stream '{}' already exists", stream.name),
            ));
        }
        self.streams.insert(stream.name.clone(), stream);
        Ok(())
    }

    pub fn get_stream(&self, name: &str) -> Option<&StreamDefinition> {
        self.streams.get(name)
    }

    pub fn remove_stream(&mut self, name: &str) -> Option<StreamDefinition> {
        self.streams.remove(name)
    }

    pub fn list_streams(&self) -> Vec<&str> {
        self.streams.keys().map(|s| s.as_str()).collect()
    }

    // View operations
    pub fn register_view(&mut self, view: ViewDefinition) -> Result<()> {
        if self.views.contains_key(&view.name) {
            return Err(StormFlowError::CatalogError(
                format!("view '{}' already exists", view.name),
            ));
        }
        self.views.insert(view.name.clone(), view);
        Ok(())
    }

    pub fn get_view(&self, name: &str) -> Option<&ViewDefinition> {
        self.views.get(name)
    }

    pub fn remove_view(&mut self, name: &str) -> Option<ViewDefinition> {
        self.views.remove(name)
    }

    pub fn list_views(&self) -> Vec<&str> {
        self.views.keys().map(|s| s.as_str()).collect()
    }

    // UDF operations
    pub fn register_udf(&mut self, udf: UdfSignature) -> Result<()> {
        self.udfs
            .entry(udf.name.clone())
            .or_default()
            .push(udf);
        Ok(())
    }

    pub fn get_udf(&self, name: &str) -> Option<&Vec<UdfSignature>> {
        self.udfs.get(name)
    }

    /// Resolve a UDF by name and argument types (finds matching overload)
    pub fn resolve_udf(&self, name: &str, arg_types: &[DataType]) -> Option<&UdfSignature> {
        self.udfs.get(name)?.iter().find(|sig| sig.param_types == arg_types)
    }

    pub fn list_udfs(&self) -> Vec<&str> {
        self.udfs.keys().map(|s| s.as_str()).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{DataType, Schema};

    fn test_schema() -> Schema {
        Schema::new(vec![
            ("id".to_string(), DataType::Int),
            ("name".to_string(), DataType::String),
        ])
    }

    #[test]
    fn test_register_stream() {
        let mut catalog = Catalog::new();
        let stream = StreamDefinition::new("users", test_schema(), "kafka");
        assert!(catalog.register_stream(stream).is_ok());
    }

    #[test]
    fn test_register_duplicate_stream() {
        let mut catalog = Catalog::new();
        let s1 = StreamDefinition::new("users", test_schema(), "kafka");
        let s2 = StreamDefinition::new("users", test_schema(), "kafka");
        catalog.register_stream(s1).unwrap();
        assert!(catalog.register_stream(s2).is_err());
    }

    #[test]
    fn test_get_stream() {
        let mut catalog = Catalog::new();
        catalog.register_stream(StreamDefinition::new("users", test_schema(), "kafka")).unwrap();
        let stream = catalog.get_stream("users");
        assert!(stream.is_some());
        assert_eq!(stream.unwrap().name, "users");
    }

    #[test]
    fn test_get_missing_stream() {
        let catalog = Catalog::new();
        assert!(catalog.get_stream("nonexistent").is_none());
    }

    #[test]
    fn test_remove_stream() {
        let mut catalog = Catalog::new();
        catalog.register_stream(StreamDefinition::new("users", test_schema(), "kafka")).unwrap();
        let removed = catalog.remove_stream("users");
        assert!(removed.is_some());
        assert!(catalog.get_stream("users").is_none());
    }

    #[test]
    fn test_list_streams() {
        let mut catalog = Catalog::new();
        catalog.register_stream(StreamDefinition::new("users", test_schema(), "kafka")).unwrap();
        catalog.register_stream(StreamDefinition::new("orders", test_schema(), "kafka")).unwrap();
        let streams = catalog.list_streams();
        assert_eq!(streams.len(), 2);
    }

    #[test]
    fn test_register_view() {
        let mut catalog = Catalog::new();
        let view = ViewDefinition::new("active_users", test_schema(), "SELECT * FROM users WHERE active = true");
        assert!(catalog.register_view(view).is_ok());
    }

    #[test]
    fn test_register_duplicate_view() {
        let mut catalog = Catalog::new();
        let v1 = ViewDefinition::new("v", test_schema(), "SELECT 1");
        let v2 = ViewDefinition::new("v", test_schema(), "SELECT 2");
        catalog.register_view(v1).unwrap();
        assert!(catalog.register_view(v2).is_err());
    }

    #[test]
    fn test_register_udf() {
        let mut catalog = Catalog::new();
        let udf = UdfSignature::new("my_add", vec![DataType::Int, DataType::Int], DataType::Int);
        assert!(catalog.register_udf(udf).is_ok());
    }

    #[test]
    fn test_resolve_udf() {
        let mut catalog = Catalog::new();
        let udf = UdfSignature::new("add", vec![DataType::Int, DataType::Int], DataType::Int);
        catalog.register_udf(udf).unwrap();
        let resolved = catalog.resolve_udf("add", &[DataType::Int, DataType::Int]);
        assert!(resolved.is_some());
        assert_eq!(resolved.unwrap().return_type, DataType::Int);
    }

    #[test]
    fn test_resolve_udf_wrong_types() {
        let mut catalog = Catalog::new();
        let udf = UdfSignature::new("add", vec![DataType::Int, DataType::Int], DataType::Int);
        catalog.register_udf(udf).unwrap();
        assert!(catalog.resolve_udf("add", &[DataType::String]).is_none());
    }

    #[test]
    fn test_resolve_udf_overload() {
        let mut catalog = Catalog::new();
        let udf_int = UdfSignature::new("add", vec![DataType::Int, DataType::Int], DataType::Int);
        let udf_double = UdfSignature::new("add", vec![DataType::Double, DataType::Double], DataType::Double);
        catalog.register_udf(udf_int).unwrap();
        catalog.register_udf(udf_double).unwrap();
        let resolved = catalog.resolve_udf("add", &[DataType::Double, DataType::Double]);
        assert!(resolved.is_some());
        assert_eq!(resolved.unwrap().return_type, DataType::Double);
    }

    #[test]
    fn test_stream_with_property() {
        let stream = StreamDefinition::new("orders", test_schema(), "kafka")
            .with_property("bootstrap.servers", "localhost:9092")
            .with_property("topic", "orders");
        assert_eq!(stream.properties.len(), 2);
        assert_eq!(stream.properties.get("topic").unwrap(), "orders");
    }
}
