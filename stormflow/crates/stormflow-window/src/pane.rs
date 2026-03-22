use stormflow_core::WindowId;

/// A pane tracks the state of elements within a single window instance.
///
/// It records element counts, timestamp bounds, and whether the window has fired.
#[derive(Debug, Clone)]
pub struct Pane {
    window_id: WindowId,
    element_count: u64,
    min_timestamp: i64,
    max_timestamp: i64,
    fired: bool,
}

impl Pane {
    pub fn new(window_id: WindowId) -> Self {
        Self {
            window_id,
            element_count: 0,
            min_timestamp: i64::MAX,
            max_timestamp: i64::MIN,
            fired: false,
        }
    }

    pub fn window_id(&self) -> &str {
        &self.window_id
    }

    pub fn element_count(&self) -> u64 {
        self.element_count
    }

    pub fn min_timestamp(&self) -> Option<i64> {
        if self.element_count == 0 {
            None
        } else {
            Some(self.min_timestamp)
        }
    }

    pub fn max_timestamp(&self) -> Option<i64> {
        if self.element_count == 0 {
            None
        } else {
            Some(self.max_timestamp)
        }
    }

    pub fn is_fired(&self) -> bool {
        self.fired
    }

    pub fn is_empty(&self) -> bool {
        self.element_count == 0
    }

    /// Add an element with the given event timestamp.
    pub fn add_element(&mut self, timestamp: i64) {
        self.element_count += 1;
        self.min_timestamp = self.min_timestamp.min(timestamp);
        self.max_timestamp = self.max_timestamp.max(timestamp);
    }

    /// Mark this pane as fired.
    pub fn mark_fired(&mut self) {
        self.fired = true;
    }

    /// Reset fire state (for re-triggering, e.g., late data).
    pub fn reset_fired(&mut self) {
        self.fired = false;
    }

    /// Clear all state in this pane.
    pub fn clear(&mut self) {
        self.element_count = 0;
        self.min_timestamp = i64::MAX;
        self.max_timestamp = i64::MIN;
        self.fired = false;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_new_pane() {
        let pane = Pane::new("t_0_1000".to_string());
        assert_eq!(pane.window_id(), "t_0_1000");
        assert_eq!(pane.element_count(), 0);
        assert!(pane.is_empty());
        assert!(!pane.is_fired());
        assert_eq!(pane.min_timestamp(), None);
        assert_eq!(pane.max_timestamp(), None);
    }

    #[test]
    fn test_add_element() {
        let mut pane = Pane::new("t_0_1000".to_string());
        pane.add_element(500);
        assert_eq!(pane.element_count(), 1);
        assert!(!pane.is_empty());
        assert_eq!(pane.min_timestamp(), Some(500));
        assert_eq!(pane.max_timestamp(), Some(500));
    }

    #[test]
    fn test_add_multiple_elements() {
        let mut pane = Pane::new("t_0_1000".to_string());
        pane.add_element(100);
        pane.add_element(900);
        pane.add_element(500);
        assert_eq!(pane.element_count(), 3);
        assert_eq!(pane.min_timestamp(), Some(100));
        assert_eq!(pane.max_timestamp(), Some(900));
    }

    #[test]
    fn test_fire_state() {
        let mut pane = Pane::new("t_0_1000".to_string());
        assert!(!pane.is_fired());
        pane.mark_fired();
        assert!(pane.is_fired());
        pane.reset_fired();
        assert!(!pane.is_fired());
    }

    #[test]
    fn test_clear() {
        let mut pane = Pane::new("t_0_1000".to_string());
        pane.add_element(500);
        pane.mark_fired();
        pane.clear();
        assert!(pane.is_empty());
        assert!(!pane.is_fired());
        assert_eq!(pane.min_timestamp(), None);
    }

    #[test]
    fn test_negative_timestamps() {
        let mut pane = Pane::new("t_-1000_0".to_string());
        pane.add_element(-500);
        pane.add_element(-100);
        assert_eq!(pane.min_timestamp(), Some(-500));
        assert_eq!(pane.max_timestamp(), Some(-100));
    }

    #[test]
    fn test_clone() {
        let mut pane = Pane::new("t_0_1000".to_string());
        pane.add_element(500);
        let cloned = pane.clone();
        assert_eq!(cloned.element_count(), 1);
        assert_eq!(cloned.window_id(), "t_0_1000");
    }
}
