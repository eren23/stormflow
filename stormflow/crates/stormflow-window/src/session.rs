use std::sync::Mutex;

use stormflow_core::{WindowAssigner, WindowId, Trigger, TriggerResult};

/// A tracked session with start and end (exclusive) timestamps.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Session {
    start: i64,
    end: i64, // exclusive: last_event_timestamp + gap_ms
}

/// Session window assigner that groups events into sessions based on activity gaps.
///
/// Events within `gap_ms` of each other belong to the same session.
/// When a new event arrives:
/// 1. A candidate session `[timestamp, timestamp + gap_ms)` is created.
/// 2. All existing sessions overlapping the candidate are found and merged.
/// 3. The merged session ID is returned.
///
/// Uses interior mutability (`Mutex`) since the `WindowAssigner` trait takes `&self`.
pub struct SessionWindowAssigner {
    gap_ms: u64,
    sessions: Mutex<Vec<Session>>,
}

impl std::fmt::Debug for SessionWindowAssigner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionWindowAssigner")
            .field("gap_ms", &self.gap_ms)
            .finish()
    }
}

impl SessionWindowAssigner {
    pub fn new(gap_ms: u64) -> Self {
        assert!(gap_ms > 0, "Session gap must be positive");
        Self {
            gap_ms,
            sessions: Mutex::new(Vec::new()),
        }
    }

    pub fn gap_ms(&self) -> u64 {
        self.gap_ms
    }

    /// Returns the number of currently active sessions.
    pub fn session_count(&self) -> usize {
        self.sessions.lock().unwrap().len()
    }

    /// Returns a snapshot of all current session window IDs.
    pub fn active_sessions(&self) -> Vec<WindowId> {
        self.sessions
            .lock()
            .unwrap()
            .iter()
            .map(|s| Self::make_window_id(s))
            .collect()
    }

    /// Clears all tracked sessions.
    pub fn clear_sessions(&self) {
        self.sessions.lock().unwrap().clear();
    }

    /// Parse a session window ID back to (start, end).
    pub fn get_window_bounds(window_id: &str) -> Option<(i64, i64)> {
        let parts: Vec<&str> = window_id.strip_prefix("s_")?.split('_').collect();
        if parts.len() != 2 {
            return None;
        }
        let start: i64 = parts[0].parse().ok()?;
        let end: i64 = parts[1].parse().ok()?;
        Some((start, end))
    }

    fn make_window_id(session: &Session) -> WindowId {
        format!("s_{}_{}", session.start, session.end)
    }

    /// Merge a new event into the session list and return the resulting session.
    fn merge_into(&self, timestamp: i64) -> Session {
        let gap = self.gap_ms as i64;
        let candidate = Session {
            start: timestamp,
            end: timestamp + gap,
        };

        let mut sessions = self.sessions.lock().unwrap();

        // Find all sessions that overlap with the candidate.
        // Two sessions [a_start, a_end) and [b_start, b_end) overlap if:
        //   a_start < b_end AND b_start < a_end
        let mut merged = candidate;
        let mut remaining = Vec::with_capacity(sessions.len());

        for session in sessions.drain(..) {
            if session.start < merged.end && merged.start < session.end {
                // Overlapping — merge
                merged.start = merged.start.min(session.start);
                merged.end = merged.end.max(session.end);
            } else {
                remaining.push(session);
            }
        }

        remaining.push(merged.clone());
        *sessions = remaining;
        merged
    }
}

impl WindowAssigner for SessionWindowAssigner {
    fn assign_windows(&self, timestamp: i64) -> Vec<WindowId> {
        let merged = self.merge_into(timestamp);
        vec![Self::make_window_id(&merged)]
    }

    fn default_trigger(&self) -> Box<dyn Trigger> {
        Box::new(SessionDefaultTrigger { fired: false })
    }
}

#[derive(Debug)]
struct SessionDefaultTrigger {
    fired: bool,
}

impl Trigger for SessionDefaultTrigger {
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
        let assigner = SessionWindowAssigner::new(5000);
        assert_eq!(assigner.gap_ms(), 5000);
    }

    #[test]
    #[should_panic(expected = "Session gap must be positive")]
    fn test_zero_gap_panics() {
        SessionWindowAssigner::new(0);
    }

    #[test]
    fn test_single_event_creates_session() {
        let assigner = SessionWindowAssigner::new(5000);
        let windows = assigner.assign_windows(1000);
        assert_eq!(windows.len(), 1);
        assert_eq!(windows[0], "s_1000_6000");
        assert_eq!(assigner.session_count(), 1);
    }

    #[test]
    fn test_two_events_within_gap_merge() {
        let assigner = SessionWindowAssigner::new(5000);
        assigner.assign_windows(1000);
        let windows = assigner.assign_windows(3000);
        assert_eq!(windows.len(), 1);
        assert_eq!(windows[0], "s_1000_8000");
        assert_eq!(assigner.session_count(), 1);
    }

    #[test]
    fn test_two_events_outside_gap_separate() {
        let assigner = SessionWindowAssigner::new(5000);
        assigner.assign_windows(1000);
        let windows = assigner.assign_windows(10000);
        assert_eq!(windows.len(), 1);
        assert_eq!(windows[0], "s_10000_15000");
        assert_eq!(assigner.session_count(), 2);
    }

    #[test]
    fn test_event_exactly_at_gap_boundary_merges() {
        let assigner = SessionWindowAssigner::new(5000);
        assigner.assign_windows(1000); // session [1000, 6000)
        // Event at 5999 — within [1000, 6000), so overlaps
        let windows = assigner.assign_windows(5999);
        assert_eq!(assigner.session_count(), 1);
        assert_eq!(windows[0], "s_1000_10999");
    }

    #[test]
    fn test_event_at_gap_end_does_not_merge() {
        let assigner = SessionWindowAssigner::new(5000);
        assigner.assign_windows(1000); // session [1000, 6000)
        // Event at 6000 — [6000, 11000) overlaps with [1000, 6000) since 6000 < 6000 is false
        // Wait: 6000 < 6000 is false, so they don't overlap. Let me check:
        // session [1000, 6000), candidate [6000, 11000)
        // session.start < candidate.end: 1000 < 11000 = true
        // candidate.start < session.end: 6000 < 6000 = false
        // So no overlap — separate sessions.
        let windows = assigner.assign_windows(6000);
        assert_eq!(assigner.session_count(), 2);
        assert_eq!(windows[0], "s_6000_11000");
    }

    #[test]
    fn test_three_events_progressive_merge() {
        let assigner = SessionWindowAssigner::new(5000);
        assigner.assign_windows(1000);   // [1000, 6000)
        assigner.assign_windows(4000);   // merges → [1000, 9000)
        let windows = assigner.assign_windows(7000); // merges → [1000, 12000)
        assert_eq!(assigner.session_count(), 1);
        assert_eq!(windows[0], "s_1000_12000");
    }

    #[test]
    fn test_bridge_merge() {
        let assigner = SessionWindowAssigner::new(5000);
        assigner.assign_windows(1000);   // [1000, 6000)
        assigner.assign_windows(10000);  // [10000, 15000) — separate
        assert_eq!(assigner.session_count(), 2);

        // Event at 5000 creates [5000, 10000) which overlaps both:
        // [1000, 6000) and [5000, 10000): 1000 < 10000 && 5000 < 6000 = true
        // [10000, 15000) and [5000, 10000): 10000 < 10000 = false — no overlap!
        // Hmm, [5000, 10000) doesn't overlap with [10000, 15000).
        // Let's use 5500 instead: [5500, 10500) overlaps [1000, 6000) and [10000, 15000)?
        // [1000, 6000) & [5500, 10500): 1000 < 10500 && 5500 < 6000 = true
        // [10000, 15000) & [5500, 10500): 10000 < 10500 && 5500 < 15000 = true
        // Yes! Event at 5500 bridges both sessions.
        let windows = assigner.assign_windows(5500);
        assert_eq!(assigner.session_count(), 1);
        assert_eq!(windows[0], "s_1000_15000");
    }

    #[test]
    fn test_negative_timestamp() {
        let assigner = SessionWindowAssigner::new(5000);
        let windows = assigner.assign_windows(-3000);
        assert_eq!(windows[0], "s_-3000_2000");
    }

    #[test]
    fn test_negative_events_merge() {
        let assigner = SessionWindowAssigner::new(5000);
        assigner.assign_windows(-3000); // [-3000, 2000)
        let windows = assigner.assign_windows(0);   // [0, 5000) overlaps
        assert_eq!(assigner.session_count(), 1);
        assert_eq!(windows[0], "s_-3000_5000");
    }

    #[test]
    fn test_clear_sessions() {
        let assigner = SessionWindowAssigner::new(5000);
        assigner.assign_windows(1000);
        assigner.assign_windows(10000);
        assert_eq!(assigner.session_count(), 2);
        assigner.clear_sessions();
        assert_eq!(assigner.session_count(), 0);
    }

    #[test]
    fn test_active_sessions() {
        let assigner = SessionWindowAssigner::new(5000);
        assigner.assign_windows(1000);
        assigner.assign_windows(10000);
        let active = assigner.active_sessions();
        assert_eq!(active.len(), 2);
        assert!(active.contains(&"s_1000_6000".to_string()));
        assert!(active.contains(&"s_10000_15000".to_string()));
    }

    #[test]
    fn test_get_window_bounds_valid() {
        assert_eq!(
            SessionWindowAssigner::get_window_bounds("s_1000_6000"),
            Some((1000, 6000))
        );
    }

    #[test]
    fn test_get_window_bounds_negative() {
        assert_eq!(
            SessionWindowAssigner::get_window_bounds("s_-3000_2000"),
            Some((-3000, 2000))
        );
    }

    #[test]
    fn test_get_window_bounds_invalid() {
        assert_eq!(SessionWindowAssigner::get_window_bounds("t_0_1000"), None);
    }

    #[test]
    fn test_out_of_order_events() {
        let assigner = SessionWindowAssigner::new(5000);
        assigner.assign_windows(10000); // [10000, 15000)
        assigner.assign_windows(1000);  // [1000, 6000) — separate
        assert_eq!(assigner.session_count(), 2);
        // Late event bridges
        let windows = assigner.assign_windows(5500); // [5500, 10500)
        assert_eq!(assigner.session_count(), 1);
        assert_eq!(windows[0], "s_1000_15000");
    }

    #[test]
    fn test_many_separate_sessions() {
        let assigner = SessionWindowAssigner::new(100);
        for i in 0..10 {
            assigner.assign_windows(i * 1000);
        }
        assert_eq!(assigner.session_count(), 10);
    }

    #[test]
    fn test_default_trigger() {
        let assigner = SessionWindowAssigner::new(5000);
        let mut trigger = assigner.default_trigger();
        assert_eq!(trigger.on_element(100), TriggerResult::Continue);
        assert_eq!(trigger.on_event_time(5000), TriggerResult::Fire);
        assert_eq!(trigger.on_event_time(6000), TriggerResult::Continue);
    }
}
