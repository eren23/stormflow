use stormflow_core::{Trigger, TriggerResult};

// ---------------------------------------------------------------------------
// OnWatermarkTrigger
// ---------------------------------------------------------------------------

/// Fires once when the watermark passes the configured window end time.
#[derive(Debug)]
pub struct OnWatermarkTrigger {
    window_end_ms: i64,
    fired: bool,
}

impl OnWatermarkTrigger {
    pub fn new(window_end_ms: i64) -> Self {
        Self {
            window_end_ms,
            fired: false,
        }
    }
}

impl Trigger for OnWatermarkTrigger {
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

// ---------------------------------------------------------------------------
// OnCountTrigger
// ---------------------------------------------------------------------------

/// Fires when the element count reaches the configured threshold.
#[derive(Debug)]
pub struct OnCountTrigger {
    max_count: u64,
    current_count: u64,
}

impl OnCountTrigger {
    pub fn new(max_count: u64) -> Self {
        assert!(max_count > 0, "Count threshold must be positive");
        Self {
            max_count,
            current_count: 0,
        }
    }
}

impl Trigger for OnCountTrigger {
    fn on_element(&mut self, _timestamp: i64) -> TriggerResult {
        self.current_count += 1;
        if self.current_count >= self.max_count {
            self.current_count = 0;
            TriggerResult::FireAndPurge
        } else {
            TriggerResult::Continue
        }
    }

    fn on_processing_time(&mut self, _time: i64) -> TriggerResult {
        TriggerResult::Continue
    }

    fn on_event_time(&mut self, _watermark: i64) -> TriggerResult {
        TriggerResult::Continue
    }

    fn clear(&mut self) {
        self.current_count = 0;
    }
}

// ---------------------------------------------------------------------------
// OnProcessingTimeTrigger
// ---------------------------------------------------------------------------

/// Fires once when processing time reaches or passes the configured time.
#[derive(Debug)]
pub struct OnProcessingTimeTrigger {
    trigger_time_ms: i64,
    fired: bool,
}

impl OnProcessingTimeTrigger {
    pub fn new(trigger_time_ms: i64) -> Self {
        Self {
            trigger_time_ms,
            fired: false,
        }
    }
}

impl Trigger for OnProcessingTimeTrigger {
    fn on_element(&mut self, _timestamp: i64) -> TriggerResult {
        TriggerResult::Continue
    }

    fn on_processing_time(&mut self, time: i64) -> TriggerResult {
        if !self.fired && time >= self.trigger_time_ms {
            self.fired = true;
            TriggerResult::Fire
        } else {
            TriggerResult::Continue
        }
    }

    fn on_event_time(&mut self, _watermark: i64) -> TriggerResult {
        TriggerResult::Continue
    }

    fn clear(&mut self) {
        self.fired = false;
    }
}

// ---------------------------------------------------------------------------
// EarlyLateTrigger
// ---------------------------------------------------------------------------

/// Combines an early trigger (speculative results before watermark) with a late
/// trigger (corrections after watermark). Implements EMIT EARLY / EMIT LATE semantics.
///
/// Before the watermark passes `window_end_ms`, the early trigger is consulted.
/// After the watermark passes, the late trigger is consulted.
pub struct EarlyLateTrigger {
    early_trigger: Box<dyn Trigger>,
    late_trigger: Box<dyn Trigger>,
    window_end_ms: i64,
    watermark_passed: bool,
}

impl EarlyLateTrigger {
    pub fn new(
        early_trigger: Box<dyn Trigger>,
        late_trigger: Box<dyn Trigger>,
        window_end_ms: i64,
    ) -> Self {
        Self {
            early_trigger,
            late_trigger,
            window_end_ms,
            watermark_passed: false,
        }
    }
}

impl std::fmt::Debug for EarlyLateTrigger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EarlyLateTrigger")
            .field("window_end_ms", &self.window_end_ms)
            .field("watermark_passed", &self.watermark_passed)
            .finish()
    }
}

impl Trigger for EarlyLateTrigger {
    fn on_element(&mut self, timestamp: i64) -> TriggerResult {
        if self.watermark_passed {
            self.late_trigger.on_element(timestamp)
        } else {
            self.early_trigger.on_element(timestamp)
        }
    }

    fn on_processing_time(&mut self, time: i64) -> TriggerResult {
        if self.watermark_passed {
            self.late_trigger.on_processing_time(time)
        } else {
            self.early_trigger.on_processing_time(time)
        }
    }

    fn on_event_time(&mut self, watermark: i64) -> TriggerResult {
        if !self.watermark_passed && watermark >= self.window_end_ms {
            self.watermark_passed = true;
            // Fire on the watermark crossing
            TriggerResult::Fire
        } else if self.watermark_passed {
            self.late_trigger.on_event_time(watermark)
        } else {
            self.early_trigger.on_event_time(watermark)
        }
    }

    fn clear(&mut self) {
        self.watermark_passed = false;
        self.early_trigger.clear();
        self.late_trigger.clear();
    }
}

// ---------------------------------------------------------------------------
// CompositeTrigger
// ---------------------------------------------------------------------------

/// OR-combination of multiple triggers. Fires when ANY sub-trigger fires.
/// Returns the first non-Continue result found.
pub struct CompositeTrigger {
    triggers: Vec<Box<dyn Trigger>>,
}

impl CompositeTrigger {
    pub fn new(triggers: Vec<Box<dyn Trigger>>) -> Self {
        assert!(!triggers.is_empty(), "CompositeTrigger needs at least one trigger");
        Self { triggers }
    }
}

impl std::fmt::Debug for CompositeTrigger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompositeTrigger")
            .field("count", &self.triggers.len())
            .finish()
    }
}

impl Trigger for CompositeTrigger {
    fn on_element(&mut self, timestamp: i64) -> TriggerResult {
        let mut result = TriggerResult::Continue;
        for trigger in &mut self.triggers {
            let r = trigger.on_element(timestamp);
            if r != TriggerResult::Continue {
                result = r;
            }
        }
        result
    }

    fn on_processing_time(&mut self, time: i64) -> TriggerResult {
        let mut result = TriggerResult::Continue;
        for trigger in &mut self.triggers {
            let r = trigger.on_processing_time(time);
            if r != TriggerResult::Continue {
                result = r;
            }
        }
        result
    }

    fn on_event_time(&mut self, watermark: i64) -> TriggerResult {
        let mut result = TriggerResult::Continue;
        for trigger in &mut self.triggers {
            let r = trigger.on_event_time(watermark);
            if r != TriggerResult::Continue {
                result = r;
            }
        }
        result
    }

    fn clear(&mut self) {
        for trigger in &mut self.triggers {
            trigger.clear();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // -- OnWatermarkTrigger --

    #[test]
    fn test_watermark_trigger_fires_at_end() {
        let mut trigger = OnWatermarkTrigger::new(5000);
        assert_eq!(trigger.on_event_time(4999), TriggerResult::Continue);
        assert_eq!(trigger.on_event_time(5000), TriggerResult::Fire);
    }

    #[test]
    fn test_watermark_trigger_fires_once() {
        let mut trigger = OnWatermarkTrigger::new(5000);
        assert_eq!(trigger.on_event_time(5000), TriggerResult::Fire);
        assert_eq!(trigger.on_event_time(6000), TriggerResult::Continue);
    }

    #[test]
    fn test_watermark_trigger_clear_resets() {
        let mut trigger = OnWatermarkTrigger::new(5000);
        trigger.on_event_time(5000);
        trigger.clear();
        assert_eq!(trigger.on_event_time(5000), TriggerResult::Fire);
    }

    #[test]
    fn test_watermark_trigger_ignores_elements() {
        let mut trigger = OnWatermarkTrigger::new(5000);
        assert_eq!(trigger.on_element(6000), TriggerResult::Continue);
    }

    // -- OnCountTrigger --

    #[test]
    fn test_count_trigger_fires_at_threshold() {
        let mut trigger = OnCountTrigger::new(3);
        assert_eq!(trigger.on_element(100), TriggerResult::Continue);
        assert_eq!(trigger.on_element(200), TriggerResult::Continue);
        assert_eq!(trigger.on_element(300), TriggerResult::FireAndPurge);
    }

    #[test]
    fn test_count_trigger_resets_after_fire() {
        let mut trigger = OnCountTrigger::new(2);
        trigger.on_element(100);
        assert_eq!(trigger.on_element(200), TriggerResult::FireAndPurge);
        assert_eq!(trigger.on_element(300), TriggerResult::Continue);
        assert_eq!(trigger.on_element(400), TriggerResult::FireAndPurge);
    }

    #[test]
    fn test_count_trigger_clear() {
        let mut trigger = OnCountTrigger::new(3);
        trigger.on_element(100);
        trigger.clear();
        assert_eq!(trigger.on_element(200), TriggerResult::Continue);
        assert_eq!(trigger.on_element(300), TriggerResult::Continue);
        assert_eq!(trigger.on_element(400), TriggerResult::FireAndPurge);
    }

    #[test]
    #[should_panic(expected = "Count threshold must be positive")]
    fn test_count_trigger_zero_panics() {
        OnCountTrigger::new(0);
    }

    // -- OnProcessingTimeTrigger --

    #[test]
    fn test_processing_time_trigger_fires() {
        let mut trigger = OnProcessingTimeTrigger::new(10000);
        assert_eq!(trigger.on_processing_time(9999), TriggerResult::Continue);
        assert_eq!(trigger.on_processing_time(10000), TriggerResult::Fire);
    }

    #[test]
    fn test_processing_time_trigger_fires_once() {
        let mut trigger = OnProcessingTimeTrigger::new(10000);
        assert_eq!(trigger.on_processing_time(10000), TriggerResult::Fire);
        assert_eq!(trigger.on_processing_time(20000), TriggerResult::Continue);
    }

    // -- EarlyLateTrigger --

    #[test]
    fn test_early_late_early_phase() {
        let early = Box::new(OnCountTrigger::new(2));
        let late = Box::new(OnCountTrigger::new(1));
        let mut trigger = EarlyLateTrigger::new(early, late, 5000);
        // Before watermark: early trigger (count=2)
        assert_eq!(trigger.on_element(100), TriggerResult::Continue);
        assert_eq!(trigger.on_element(200), TriggerResult::FireAndPurge);
    }

    #[test]
    fn test_early_late_watermark_crossing() {
        let early = Box::new(OnCountTrigger::new(100));
        let late = Box::new(OnCountTrigger::new(1));
        let mut trigger = EarlyLateTrigger::new(early, late, 5000);
        assert_eq!(trigger.on_event_time(5000), TriggerResult::Fire);
    }

    #[test]
    fn test_early_late_late_phase() {
        let early = Box::new(OnCountTrigger::new(100));
        let late = Box::new(OnCountTrigger::new(1));
        let mut trigger = EarlyLateTrigger::new(early, late, 5000);
        trigger.on_event_time(5000); // cross watermark
        // Now late trigger (count=1) is active
        assert_eq!(trigger.on_element(300), TriggerResult::FireAndPurge);
    }

    #[test]
    fn test_early_late_clear() {
        let early = Box::new(OnCountTrigger::new(2));
        let late = Box::new(OnCountTrigger::new(1));
        let mut trigger = EarlyLateTrigger::new(early, late, 5000);
        trigger.on_event_time(5000);
        trigger.clear();
        // After clear, back to early phase
        assert_eq!(trigger.on_element(100), TriggerResult::Continue);
    }

    // -- CompositeTrigger --

    #[test]
    fn test_composite_or_fires_on_any() {
        let count = Box::new(OnCountTrigger::new(2));
        let watermark = Box::new(OnWatermarkTrigger::new(5000));
        let mut trigger = CompositeTrigger::new(vec![count, watermark]);
        // Watermark fires first
        assert_eq!(trigger.on_event_time(5000), TriggerResult::Fire);
    }

    #[test]
    fn test_composite_count_fires() {
        let count = Box::new(OnCountTrigger::new(1));
        let watermark = Box::new(OnWatermarkTrigger::new(99999));
        let mut trigger = CompositeTrigger::new(vec![count, watermark]);
        assert_eq!(trigger.on_element(100), TriggerResult::FireAndPurge);
    }

    #[test]
    fn test_composite_clear_all() {
        let count = Box::new(OnCountTrigger::new(2));
        let watermark = Box::new(OnWatermarkTrigger::new(5000));
        let mut trigger = CompositeTrigger::new(vec![count, watermark]);
        trigger.on_element(100);
        trigger.on_event_time(5000);
        trigger.clear();
        // Count reset, watermark reset
        assert_eq!(trigger.on_element(200), TriggerResult::Continue);
        assert_eq!(trigger.on_event_time(5000), TriggerResult::Fire);
    }

    #[test]
    #[should_panic(expected = "CompositeTrigger needs at least one trigger")]
    fn test_composite_empty_panics() {
        CompositeTrigger::new(vec![]);
    }
}
