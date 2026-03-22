pub mod filter;
pub mod project;
pub mod flatmap;
pub mod aggregate;
pub mod join;
pub mod union_op;
pub mod watermark_gen;

/// Strategy for emitting aggregation results.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EmitStrategy {
    /// Emit only when the window fires (default).
    OnWindowClose,
    /// Emit an updated result on every incoming element.
    OnEveryElement,
}
