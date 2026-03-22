/// Policy for handling late-arriving data based on allowed lateness.
///
/// Given a watermark (current event-time progress) and an event timestamp:
/// - **On time**: `event_time >= watermark`
/// - **Late but within lateness**: `watermark - allowed_lateness <= event_time < watermark`
/// - **Too late (dropped)**: `event_time < watermark - allowed_lateness`
#[derive(Debug, Clone)]
pub struct AllowedLatenessPolicy {
    allowed_lateness_ms: u64,
}

impl AllowedLatenessPolicy {
    pub fn new(allowed_lateness_ms: u64) -> Self {
        Self { allowed_lateness_ms }
    }

    /// Zero lateness — all late data is dropped.
    pub fn none() -> Self {
        Self { allowed_lateness_ms: 0 }
    }

    pub fn allowed_lateness_ms(&self) -> u64 {
        self.allowed_lateness_ms
    }

    /// Returns true if the event is late (event_time < watermark).
    pub fn is_late(&self, event_time: i64, watermark: i64) -> bool {
        event_time < watermark
    }

    /// Returns true if the event is late but still within the allowed lateness window.
    /// These events should be processed (updating the window result).
    pub fn is_within_lateness(&self, event_time: i64, watermark: i64) -> bool {
        let lateness_bound = watermark - self.allowed_lateness_ms as i64;
        event_time < watermark && event_time >= lateness_bound
    }

    /// Returns true if the event is too late — beyond the allowed lateness window.
    /// These events should be dropped.
    pub fn is_too_late(&self, event_time: i64, watermark: i64) -> bool {
        let lateness_bound = watermark - self.allowed_lateness_ms as i64;
        event_time < lateness_bound
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_on_time_event() {
        let policy = AllowedLatenessPolicy::new(5000);
        assert!(!policy.is_late(10000, 10000)); // exactly at watermark
        assert!(!policy.is_late(11000, 10000)); // ahead of watermark
    }

    #[test]
    fn test_late_event_within_lateness() {
        let policy = AllowedLatenessPolicy::new(5000);
        // watermark=10000, event=7000, lateness_bound=5000
        assert!(policy.is_late(7000, 10000));
        assert!(policy.is_within_lateness(7000, 10000));
        assert!(!policy.is_too_late(7000, 10000));
    }

    #[test]
    fn test_too_late_event() {
        let policy = AllowedLatenessPolicy::new(5000);
        // watermark=10000, event=4000, lateness_bound=5000
        assert!(policy.is_late(4000, 10000));
        assert!(!policy.is_within_lateness(4000, 10000));
        assert!(policy.is_too_late(4000, 10000));
    }

    #[test]
    fn test_exactly_at_lateness_bound() {
        let policy = AllowedLatenessPolicy::new(5000);
        // watermark=10000, event=5000, lateness_bound=5000
        assert!(policy.is_late(5000, 10000));
        assert!(policy.is_within_lateness(5000, 10000)); // event >= bound
        assert!(!policy.is_too_late(5000, 10000));
    }

    #[test]
    fn test_zero_lateness_policy() {
        let policy = AllowedLatenessPolicy::none();
        assert_eq!(policy.allowed_lateness_ms(), 0);
        // Any late event is too late
        assert!(policy.is_late(9999, 10000));
        assert!(!policy.is_within_lateness(9999, 10000));
        assert!(policy.is_too_late(9999, 10000));
    }

    #[test]
    fn test_on_time_not_within_lateness() {
        let policy = AllowedLatenessPolicy::new(5000);
        // On-time events are not "within lateness" (they're not late at all)
        assert!(!policy.is_within_lateness(10000, 10000));
    }

    #[test]
    fn test_large_lateness() {
        let policy = AllowedLatenessPolicy::new(1_000_000);
        // watermark=500000, event=0
        assert!(policy.is_late(0, 500_000));
        assert!(policy.is_within_lateness(0, 500_000));
        assert!(!policy.is_too_late(0, 500_000));
    }

    #[test]
    fn test_negative_timestamps() {
        let policy = AllowedLatenessPolicy::new(5000);
        // watermark=0, event=-3000, bound=-5000
        assert!(policy.is_late(-3000, 0));
        assert!(policy.is_within_lateness(-3000, 0));
        assert!(!policy.is_too_late(-3000, 0));
    }
}
