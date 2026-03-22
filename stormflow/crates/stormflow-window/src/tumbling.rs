use stormflow_core::{WindowAssigner, WindowId, Trigger, TriggerResult};

/// Tumbling window assigner that assigns each event to exactly one fixed-size window.
///
/// Windows are aligned to the epoch (timestamp 0) and do not overlap.
/// Window assignment is O(1): `window_start = floor(timestamp / size_ms) * size_ms`.
#[derive(Debug, Clone)]
pub struct TumblingWindowAssigner {
    size_ms: u64,
}

impl TumblingWindowAssigner {
    pub fn new(size_ms: u64) -> Self {
        assert!(size_ms > 0, "Window size must be positive");
        Self { size_ms }
    }

    pub fn size_ms(&self) -> u64 {
        self.size_ms
    }

    /// Returns (window_start, window_end) for a given window ID.
    /// Returns None if the ID doesn't match the expected format.
    pub fn get_window_bounds(window_id: &str) -> Option<(i64, i64)> {
        let parts: Vec<&str> = window_id.strip_prefix("t_")?.split('_').collect();
        if parts.len() != 2 {
            return None;
        }
        let start: i64 = parts[0].parse().ok()?;
        let end: i64 = parts[1].parse().ok()?;
        Some((start, end))
    }

    fn compute_window_start(&self, timestamp: i64) -> i64 {
        let size = self.size_ms as i64;
        // Use Euclidean division for correct floor behavior with negative timestamps
        timestamp.div_euclid(size) * size
    }

    fn make_window_id(&self, window_start: i64) -> WindowId {
        let window_end = window_start + self.size_ms as i64;
        format!("t_{}_{}", window_start, window_end)
    }
}

impl WindowAssigner for TumblingWindowAssigner {
    fn assign_windows(&self, timestamp: i64) -> Vec<WindowId> {
        let start = self.compute_window_start(timestamp);
        vec![self.make_window_id(start)]
    }

    fn default_trigger(&self) -> Box<dyn Trigger> {
        Box::new(TumblingDefaultTrigger {
            window_end_ms: 0,
            fired: false,
        })
    }
}

/// Default trigger for tumbling windows: fires on watermark passing window end.
#[derive(Debug)]
struct TumblingDefaultTrigger {
    window_end_ms: i64,
    fired: bool,
}

impl Trigger for TumblingDefaultTrigger {
    fn on_element(&mut self, _timestamp: i64) -> TriggerResult {
        TriggerResult::Continue
    }

    fn on_processing_time(&mut self, _time: i64) -> TriggerResult {
        TriggerResult::Continue
    }

    fn on_event_time(&mut self, watermark: i64) -> TriggerResult {
        if !self.fired && watermark >= self.window_end_ms {
            self.fired = true;
            TriggerResult::Fire
        } else {
            TriggerResult::Continue
        }
    }

    fn clear(&mut self) {
        self.fired = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_new_valid_size() {
        let assigner = TumblingWindowAssigner::new(1000);
        assert_eq!(assigner.size_ms(), 1000);
    }

    #[test]
    #[should_panic(expected = "Window size must be positive")]
    fn test_new_zero_size_panics() {
        TumblingWindowAssigner::new(0);
    }

    #[test]
    fn test_assign_single_window() {
        let assigner = TumblingWindowAssigner::new(1000);
        let windows = assigner.assign_windows(500);
        assert_eq!(windows.len(), 1);
        assert_eq!(windows[0], "t_0_1000");
    }

    #[test]
    fn test_assign_at_window_boundary() {
        let assigner = TumblingWindowAssigner::new(1000);
        let windows = assigner.assign_windows(1000);
        assert_eq!(windows[0], "t_1000_2000");
    }

    #[test]
    fn test_assign_at_zero() {
        let assigner = TumblingWindowAssigner::new(1000);
        let windows = assigner.assign_windows(0);
        assert_eq!(windows[0], "t_0_1000");
    }

    #[test]
    fn test_assign_negative_timestamp() {
        let assigner = TumblingWindowAssigner::new(1000);
        let windows = assigner.assign_windows(-1);
        assert_eq!(windows[0], "t_-1000_0");
    }

    #[test]
    fn test_assign_negative_exact_boundary() {
        let assigner = TumblingWindowAssigner::new(1000);
        let windows = assigner.assign_windows(-1000);
        assert_eq!(windows[0], "t_-1000_0");
    }

    #[test]
    fn test_assign_large_negative() {
        let assigner = TumblingWindowAssigner::new(1000);
        let windows = assigner.assign_windows(-2500);
        assert_eq!(windows[0], "t_-3000_-2000");
    }

    #[test]
    fn test_same_window_for_range() {
        let assigner = TumblingWindowAssigner::new(5000);
        let w1 = assigner.assign_windows(0);
        let w2 = assigner.assign_windows(2500);
        let w3 = assigner.assign_windows(4999);
        assert_eq!(w1[0], w2[0]);
        assert_eq!(w2[0], w3[0]);
    }

    #[test]
    fn test_different_windows_across_boundary() {
        let assigner = TumblingWindowAssigner::new(5000);
        let w1 = assigner.assign_windows(4999);
        let w2 = assigner.assign_windows(5000);
        assert_ne!(w1[0], w2[0]);
    }

    #[test]
    fn test_exactly_one_window_per_event() {
        let assigner = TumblingWindowAssigner::new(100);
        for ts in [0, 50, 99, 100, 150, 1000, -1, -100, -150] {
            let windows = assigner.assign_windows(ts);
            assert_eq!(windows.len(), 1, "Expected exactly 1 window for ts={}", ts);
        }
    }

    #[test]
    fn test_get_window_bounds_valid() {
        let bounds = TumblingWindowAssigner::get_window_bounds("t_0_1000");
        assert_eq!(bounds, Some((0, 1000)));
    }

    #[test]
    fn test_get_window_bounds_negative() {
        let bounds = TumblingWindowAssigner::get_window_bounds("t_-1000_0");
        assert_eq!(bounds, Some((-1000, 0)));
    }

    #[test]
    fn test_get_window_bounds_invalid_prefix() {
        assert_eq!(TumblingWindowAssigner::get_window_bounds("s_0_1000"), None);
    }

    #[test]
    fn test_get_window_bounds_invalid_format() {
        assert_eq!(TumblingWindowAssigner::get_window_bounds("t_abc"), None);
    }

    #[test]
    fn test_small_window_size() {
        let assigner = TumblingWindowAssigner::new(1);
        let windows = assigner.assign_windows(42);
        assert_eq!(windows[0], "t_42_43");
    }

    #[test]
    fn test_large_window_size() {
        let assigner = TumblingWindowAssigner::new(86_400_000); // 1 day
        let windows = assigner.assign_windows(43_200_000); // noon
        assert_eq!(windows[0], "t_0_86400000");
    }

    #[test]
    fn test_window_id_round_trip() {
        let assigner = TumblingWindowAssigner::new(1000);
        let windows = assigner.assign_windows(1500);
        let bounds = TumblingWindowAssigner::get_window_bounds(&windows[0]).unwrap();
        assert_eq!(bounds, (1000, 2000));
    }

    #[test]
    fn test_default_trigger() {
        let assigner = TumblingWindowAssigner::new(1000);
        let mut trigger = assigner.default_trigger();
        assert_eq!(trigger.on_element(500), TriggerResult::Continue);
        assert_eq!(trigger.on_processing_time(500), TriggerResult::Continue);
    }

    #[test]
    fn test_consecutive_windows_no_gaps() {
        let assigner = TumblingWindowAssigner::new(100);
        for i in 0..10 {
            let ts = i * 100;
            let windows = assigner.assign_windows(ts);
            let bounds = TumblingWindowAssigner::get_window_bounds(&windows[0]).unwrap();
            assert_eq!(bounds.0, ts);
            assert_eq!(bounds.1, ts + 100);
        }
    }
}
