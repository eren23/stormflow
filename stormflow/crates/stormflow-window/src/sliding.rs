use stormflow_core::{WindowAssigner, WindowId, Trigger, TriggerResult};

/// Sliding window assigner that assigns each event to multiple overlapping windows.
///
/// Each event belongs to `ceil(size_ms / slide_ms)` windows.
/// Windows start at multiples of `slide_ms` aligned to the epoch.
#[derive(Debug, Clone)]
pub struct SlidingWindowAssigner {
    size_ms: u64,
    slide_ms: u64,
}

impl SlidingWindowAssigner {
    pub fn new(size_ms: u64, slide_ms: u64) -> Self {
        assert!(size_ms > 0, "Window size must be positive");
        assert!(slide_ms > 0, "Slide interval must be positive");
        assert!(
            size_ms >= slide_ms,
            "Window size must be >= slide interval"
        );
        Self { size_ms, slide_ms }
    }

    pub fn size_ms(&self) -> u64 {
        self.size_ms
    }

    pub fn slide_ms(&self) -> u64 {
        self.slide_ms
    }

    /// Number of windows each element is assigned to: ceil(size / slide).
    pub fn windows_per_element(&self) -> usize {
        ((self.size_ms + self.slide_ms - 1) / self.slide_ms) as usize
    }

    /// Returns (window_start, window_end) for a given window ID.
    pub fn get_window_bounds(window_id: &str) -> Option<(i64, i64)> {
        let parts: Vec<&str> = window_id.strip_prefix("sl_")?.split('_').collect();
        if parts.len() != 2 {
            return None;
        }
        let start: i64 = parts[0].parse().ok()?;
        let end: i64 = parts[1].parse().ok()?;
        Some((start, end))
    }

    fn make_window_id(start: i64, end: i64) -> WindowId {
        format!("sl_{}_{}", start, end)
    }
}

impl WindowAssigner for SlidingWindowAssigner {
    fn assign_windows(&self, timestamp: i64) -> Vec<WindowId> {
        let size = self.size_ms as i64;
        let slide = self.slide_ms as i64;

        // The last window start <= timestamp is floor(timestamp / slide) * slide
        let last_start = timestamp.div_euclid(slide) * slide;

        let num_windows = self.windows_per_element();
        let mut windows = Vec::with_capacity(num_windows);

        for i in 0..num_windows {
            let start = last_start - (i as i64) * slide;
            let end = start + size;
            // Only include if the timestamp actually falls within [start, end)
            if timestamp >= start && timestamp < end {
                windows.push(Self::make_window_id(start, end));
            }
        }

        windows
    }

    fn default_trigger(&self) -> Box<dyn Trigger> {
        Box::new(SlidingDefaultTrigger {
            fired: false,
        })
    }
}

#[derive(Debug)]
struct SlidingDefaultTrigger {
    fired: bool,
}

impl Trigger for SlidingDefaultTrigger {
    fn on_element(&mut self, _timestamp: i64) -> TriggerResult {
        TriggerResult::Continue
    }

    fn on_processing_time(&mut self, _time: i64) -> TriggerResult {
        TriggerResult::Continue
    }

    fn on_event_time(&mut self, _watermark: i64) -> TriggerResult {
        if !self.fired {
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
    fn test_new_valid() {
        let assigner = SlidingWindowAssigner::new(1000, 500);
        assert_eq!(assigner.size_ms(), 1000);
        assert_eq!(assigner.slide_ms(), 500);
    }

    #[test]
    #[should_panic(expected = "Window size must be positive")]
    fn test_zero_size_panics() {
        SlidingWindowAssigner::new(0, 500);
    }

    #[test]
    #[should_panic(expected = "Slide interval must be positive")]
    fn test_zero_slide_panics() {
        SlidingWindowAssigner::new(1000, 0);
    }

    #[test]
    #[should_panic(expected = "Window size must be >= slide interval")]
    fn test_slide_larger_than_size_panics() {
        SlidingWindowAssigner::new(500, 1000);
    }

    #[test]
    fn test_windows_per_element_exact() {
        let assigner = SlidingWindowAssigner::new(1000, 500);
        assert_eq!(assigner.windows_per_element(), 2);
    }

    #[test]
    fn test_windows_per_element_ceil() {
        let assigner = SlidingWindowAssigner::new(1000, 300);
        // ceil(1000/300) = 4
        assert_eq!(assigner.windows_per_element(), 4);
    }

    #[test]
    fn test_windows_per_element_equal_size_slide() {
        let assigner = SlidingWindowAssigner::new(1000, 1000);
        assert_eq!(assigner.windows_per_element(), 1);
    }

    #[test]
    fn test_assign_basic() {
        let assigner = SlidingWindowAssigner::new(1000, 500);
        let windows = assigner.assign_windows(750);
        assert_eq!(windows.len(), 2);
        // Windows: [500, 1500) and [0, 1000)
        assert!(windows.contains(&"sl_500_1500".to_string()));
        assert!(windows.contains(&"sl_0_1000".to_string()));
    }

    #[test]
    fn test_assign_at_zero() {
        let assigner = SlidingWindowAssigner::new(1000, 500);
        let windows = assigner.assign_windows(0);
        // ts=0 is in [0, 1000) and [-500, 500)
        assert_eq!(windows.len(), 2);
        assert!(windows.contains(&"sl_0_1000".to_string()));
        assert!(windows.contains(&"sl_-500_500".to_string()));
    }

    #[test]
    fn test_assign_at_slide_boundary() {
        let assigner = SlidingWindowAssigner::new(1000, 500);
        let windows = assigner.assign_windows(500);
        assert_eq!(windows.len(), 2);
        assert!(windows.contains(&"sl_500_1500".to_string()));
        assert!(windows.contains(&"sl_0_1000".to_string()));
    }

    #[test]
    fn test_assign_negative_timestamp() {
        let assigner = SlidingWindowAssigner::new(1000, 500);
        let windows = assigner.assign_windows(-250);
        assert_eq!(windows.len(), 2);
        assert!(windows.contains(&"sl_-500_500".to_string()));
        assert!(windows.contains(&"sl_-1000_0".to_string()));
    }

    #[test]
    fn test_equal_size_and_slide_is_tumbling() {
        let assigner = SlidingWindowAssigner::new(1000, 1000);
        let windows = assigner.assign_windows(500);
        assert_eq!(windows.len(), 1);
        assert_eq!(windows[0], "sl_0_1000");
    }

    #[test]
    fn test_three_windows_per_element() {
        let assigner = SlidingWindowAssigner::new(3000, 1000);
        assert_eq!(assigner.windows_per_element(), 3);
        let windows = assigner.assign_windows(1500);
        assert_eq!(windows.len(), 3);
        assert!(windows.contains(&"sl_1000_4000".to_string()));
        assert!(windows.contains(&"sl_0_3000".to_string()));
        assert!(windows.contains(&"sl_-1000_2000".to_string()));
    }

    #[test]
    fn test_get_window_bounds_valid() {
        let bounds = SlidingWindowAssigner::get_window_bounds("sl_500_1500");
        assert_eq!(bounds, Some((500, 1500)));
    }

    #[test]
    fn test_get_window_bounds_negative() {
        let bounds = SlidingWindowAssigner::get_window_bounds("sl_-500_500");
        assert_eq!(bounds, Some((-500, 500)));
    }

    #[test]
    fn test_get_window_bounds_invalid() {
        assert_eq!(SlidingWindowAssigner::get_window_bounds("t_0_1000"), None);
        assert_eq!(SlidingWindowAssigner::get_window_bounds("sl_abc"), None);
    }

    #[test]
    fn test_window_id_round_trip() {
        let assigner = SlidingWindowAssigner::new(1000, 500);
        let windows = assigner.assign_windows(750);
        for wid in &windows {
            let bounds = SlidingWindowAssigner::get_window_bounds(wid);
            assert!(bounds.is_some());
            let (start, end) = bounds.unwrap();
            assert!(750 >= start && 750 < end);
        }
    }

    #[test]
    fn test_default_trigger() {
        let assigner = SlidingWindowAssigner::new(1000, 500);
        let mut trigger = assigner.default_trigger();
        assert_eq!(trigger.on_element(100), TriggerResult::Continue);
    }

    #[test]
    fn test_all_windows_contain_timestamp() {
        let assigner = SlidingWindowAssigner::new(2000, 700);
        let ts = 3456;
        let windows = assigner.assign_windows(ts);
        for wid in &windows {
            let (start, end) = SlidingWindowAssigner::get_window_bounds(wid).unwrap();
            assert!(
                ts >= start && ts < end,
                "ts {} not in [{}, {})",
                ts, start, end
            );
        }
    }

    #[test]
    fn test_large_slide_ratio() {
        let assigner = SlidingWindowAssigner::new(10000, 1000);
        assert_eq!(assigner.windows_per_element(), 10);
        let windows = assigner.assign_windows(5500);
        assert_eq!(windows.len(), 10);
    }
}
