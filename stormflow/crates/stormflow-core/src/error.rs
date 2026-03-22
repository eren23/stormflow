use thiserror::Error;

#[derive(Debug, Clone, Error)]
pub enum StormFlowError {
    #[error("type error: {0}")]
    TypeError(String),
    #[error("parse error: {0}")]
    ParseError(String),
    #[error("catalog error: {0}")]
    CatalogError(String),
    #[error("window error: {0}")]
    WindowError(String),
    #[error("state error: {0}")]
    StateError(String),
    #[error("source error: {0}")]
    SourceError(String),
    #[error("sink error: {0}")]
    SinkError(String),
    #[error("config error: {0}")]
    ConfigError(String),
    #[error("io error: {0}")]
    IoError(String),
    #[error("internal error: {0}")]
    InternalError(String),
}

pub type Result<T> = std::result::Result<T, StormFlowError>;
