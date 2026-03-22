use std::collections::HashMap;

/// Tracks per-source watermarks and computes the global minimum watermark.
///
/// In a distributed stream processing system, each source emits watermarks
/// independently. The global watermark is the minimum across all sources,
/// representing the guaranteed event-time progress of the entire system.
#[derive(Debug)]
pub struct WatermarkTracker {
    source_watermarks: HashMap<String, i64>,
    global_watermark: i64,
}

impl WatermarkTracker {
    pub fn new() -> Self {
        Self {
            source_watermarks: HashMap::new(),
            global_watermark: i64::MIN,
        }
    }

    /// Update the watermark for a specific source and recompute the global watermark.
    /// Returns the new global watermark.
    pub fn update(&mut self, source_id: &str, watermark: i64) -> i64 {
        let entry = self.source_watermarks.entry(source_id.to_string()).or_insert(i64::MIN);
        // Watermarks should only advance forward
        if watermark > *entry {
            *entry = watermark;
        }
        self.recompute_global();
        self.global_watermark
    }

    /// Returns the current global watermark (minimum across all sources).
    pub fn global_watermark(&self) -> i64 {
        self.global_watermark
    }

    /// Returns the watermark for a specific source, or None if unknown.
    pub fn source_watermark(&self, source_id: &str) -> Option<i64> {
        self.source_watermarks.get(source_id).copied()
    }

    /// Returns the number of tracked sources.
    pub fn source_count(&self) -> usize {
        self.source_watermarks.len()
    }

    /// Remove a source from tracking and recompute the global watermark.
    pub fn remove_source(&mut self, source_id: &str) {
        self.source_watermarks.remove(source_id);
        self.recompute_global();
    }

    fn recompute_global(&mut self) {
        self.global_watermark = self
            .source_watermarks
            .values()
            .copied()
            .min()
            .unwrap_or(i64::MIN);
    }
}

impl Default for WatermarkTracker {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_new_tracker() {
        let tracker = WatermarkTracker::new();
        assert_eq!(tracker.global_watermark(), i64::MIN);
        assert_eq!(tracker.source_count(), 0);
    }

    #[test]
    fn test_single_source_update() {
        let mut tracker = WatermarkTracker::new();
        let wm = tracker.update("src1", 1000);
        assert_eq!(wm, 1000);
        assert_eq!(tracker.global_watermark(), 1000);
    }

    #[test]
    fn test_multiple_sources_global_is_min() {
        let mut tracker = WatermarkTracker::new();
        tracker.update("src1", 5000);
        tracker.update("src2", 3000);
        assert_eq!(tracker.global_watermark(), 3000);
    }

    #[test]
    fn test_watermark_only_advances_forward() {
        let mut tracker = WatermarkTracker::new();
        tracker.update("src1", 5000);
        tracker.update("src1", 3000); // should not regress
        assert_eq!(tracker.source_watermark("src1"), Some(5000));
    }

    #[test]
    fn test_global_advances_with_lagging_source() {
        let mut tracker = WatermarkTracker::new();
        tracker.update("src1", 1000);
        tracker.update("src2", 5000);
        assert_eq!(tracker.global_watermark(), 1000);
        tracker.update("src1", 4000);
        assert_eq!(tracker.global_watermark(), 4000);
    }

    #[test]
    fn test_remove_source() {
        let mut tracker = WatermarkTracker::new();
        tracker.update("src1", 1000);
        tracker.update("src2", 5000);
        assert_eq!(tracker.global_watermark(), 1000);
        tracker.remove_source("src1");
        assert_eq!(tracker.global_watermark(), 5000);
        assert_eq!(tracker.source_count(), 1);
    }

    #[test]
    fn test_source_watermark_unknown() {
        let tracker = WatermarkTracker::new();
        assert_eq!(tracker.source_watermark("unknown"), None);
    }

    #[test]
    fn test_remove_all_sources() {
        let mut tracker = WatermarkTracker::new();
        tracker.update("src1", 1000);
        tracker.remove_source("src1");
        assert_eq!(tracker.global_watermark(), i64::MIN);
        assert_eq!(tracker.source_count(), 0);
    }
}
