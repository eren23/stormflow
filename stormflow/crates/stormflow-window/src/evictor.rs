/// Evictor trait for removing elements from a window before or after firing.
///
/// Evictors allow fine-grained control over which elements remain in a window
/// pane. Common use cases include time-based eviction (remove elements older
/// than a threshold) and count-based eviction (keep only the N most recent).
///
/// This module is a stub for future implementation.

use stormflow_core::WindowId;

/// Result of an eviction decision for a single element.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EvictDecision {
    /// Keep the element in the window.
    Keep,
    /// Remove the element from the window.
    Evict,
}

/// Trait for evicting elements from window panes.
pub trait Evictor: Send + Sync {
    /// Called before the window function is applied.
    fn evict_before(
        &self,
        _window_id: &WindowId,
        _element_count: u64,
        _element_timestamp: i64,
    ) -> EvictDecision {
        EvictDecision::Keep
    }

    /// Called after the window function is applied.
    fn evict_after(
        &self,
        _window_id: &WindowId,
        _element_count: u64,
        _element_timestamp: i64,
    ) -> EvictDecision {
        EvictDecision::Keep
    }
}

/// No-op evictor that keeps all elements.
#[derive(Debug, Clone)]
pub struct NoOpEvictor;

impl Evictor for NoOpEvictor {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_noop_evictor_keeps_all() {
        let evictor = NoOpEvictor;
        let wid = "t_0_1000".to_string();
        assert_eq!(evictor.evict_before(&wid, 10, 500), EvictDecision::Keep);
        assert_eq!(evictor.evict_after(&wid, 10, 500), EvictDecision::Keep);
    }
}
