//! End-to-end windowing integration tests.
//!
//! Tests window assigners, triggers, watermark tracking, late data handling,
//! and session merging using the stormflow-window crate APIs.

use stormflow_core::{WindowAssigner, Trigger, TriggerResult};
use stormflow_window::{
    TumblingWindowAssigner, SlidingWindowAssigner, SessionWindowAssigner,
    WatermarkTracker, AllowedLatenessPolicy,
    OnWatermarkTrigger, OnCountTrigger, EarlyLateTrigger,
};

// ---------------------------------------------------------------------------
// Tumbling window tests
// ---------------------------------------------------------------------------

#[test]
fn test_tumbling_5min_window_assignment() {
    let five_min_ms = 5 * 60 * 1000; // 300_000
    let assigner = TumblingWindowAssigner::new(five_min_ms);

    // Events spread across two 5-minute windows
    let w1 = assigner.assign_windows(0);
    let w2 = assigner.assign_windows(150_000); // 2.5 min
    let w3 = assigner.assign_windows(299_999); // just before boundary
    let w4 = assigner.assign_windows(300_000); // start of next window

    // First three should be in the same window
    assert_eq!(w1[0], w2[0]);
    assert_eq!(w2[0], w3[0]);

    // Fourth is in a different window
    assert_ne!(w3[0], w4[0]);

    // Verify bounds
    let (start, end) = TumblingWindowAssigner::get_window_bounds(&w1[0]).unwrap();
    assert_eq!(start, 0);
    assert_eq!(end, five_min_ms as i64);
}

// ---------------------------------------------------------------------------
// Sliding window tests
// ---------------------------------------------------------------------------

#[test]
fn test_sliding_1h_5m_window_assignment() {
    let one_hour = 3_600_000u64;
    let five_min = 300_000u64;
    let assigner = SlidingWindowAssigner::new(one_hour, five_min);

    // Each event should be in ceil(3600000/300000) = 12 windows
    assert_eq!(assigner.windows_per_element(), 12);

    let windows = assigner.assign_windows(1_800_000); // 30 min mark
    assert_eq!(windows.len(), 12);

    // All windows should contain the timestamp
    for wid in &windows {
        let (start, end) = SlidingWindowAssigner::get_window_bounds(wid).unwrap();
        assert!(1_800_000 >= start && 1_800_000 < end);
    }
}

// ---------------------------------------------------------------------------
// Session window tests
// ---------------------------------------------------------------------------

#[test]
fn test_session_gap_creates_separate_sessions() {
    let gap_ms = 30_000; // 30 seconds
    let assigner = SessionWindowAssigner::new(gap_ms);

    // Two events within gap
    assigner.assign_windows(1000);
    let w = assigner.assign_windows(20_000); // within 30s gap
    assert_eq!(assigner.session_count(), 1);
    let (start, _end) = SessionWindowAssigner::get_window_bounds(&w[0]).unwrap();
    assert_eq!(start, 1000);

    // Event outside gap — new session
    assigner.assign_windows(60_000);
    assert_eq!(assigner.session_count(), 2);
}

#[test]
fn test_session_merge_bridges_two_sessions() {
    let gap_ms = 10_000;
    let assigner = SessionWindowAssigner::new(gap_ms);

    // Create two separate sessions that are close enough to be bridged
    assigner.assign_windows(1000);   // [1000, 11000)
    assigner.assign_windows(15_000); // [15000, 25000)
    assert_eq!(assigner.session_count(), 2);

    // Bridge event at 5500: candidate [5500, 15500) overlaps both:
    //   overlaps [1000, 11000): 5500 < 11000 && 1000 < 15500 = true
    //   overlaps [15000, 25000): 15000 < 15500 && 5500 < 25000 = true
    let w = assigner.assign_windows(5500);
    assert_eq!(assigner.session_count(), 1);
    let (start, end) = SessionWindowAssigner::get_window_bounds(&w[0]).unwrap();
    assert_eq!(start, 1000);
    assert_eq!(end, 25_000);
}

// ---------------------------------------------------------------------------
// Late data handling
// ---------------------------------------------------------------------------

#[test]
fn test_late_data_within_allowed_lateness() {
    let policy = AllowedLatenessPolicy::new(10_000); // 10 second lateness

    // Watermark at 50000, event at 45000 — late by 5s, within 10s window
    assert!(policy.is_late(45_000, 50_000));
    assert!(policy.is_within_lateness(45_000, 50_000));
    assert!(!policy.is_too_late(45_000, 50_000));
}

#[test]
fn test_late_data_beyond_allowed_lateness() {
    let policy = AllowedLatenessPolicy::new(10_000);

    // Watermark at 50000, event at 30000 — late by 20s, beyond 10s window
    assert!(policy.is_late(30_000, 50_000));
    assert!(!policy.is_within_lateness(30_000, 50_000));
    assert!(policy.is_too_late(30_000, 50_000));
}

// ---------------------------------------------------------------------------
// Emit strategies (via triggers)
// ---------------------------------------------------------------------------

#[test]
fn test_emit_early_via_count_trigger() {
    // Simulate EMIT EARLY by using a count trigger as the early trigger
    let early = Box::new(OnCountTrigger::new(3));
    let late = Box::new(OnCountTrigger::new(1));
    let mut trigger = EarlyLateTrigger::new(early, late, 60_000);

    // Before watermark: early trigger fires every 3 elements
    assert_eq!(trigger.on_element(1000), TriggerResult::Continue);
    assert_eq!(trigger.on_element(2000), TriggerResult::Continue);
    assert_eq!(trigger.on_element(3000), TriggerResult::FireAndPurge);
}

#[test]
fn test_emit_final_via_watermark_trigger() {
    let mut trigger = OnWatermarkTrigger::new(60_000);

    // No fire before window end
    assert_eq!(trigger.on_event_time(30_000), TriggerResult::Continue);
    assert_eq!(trigger.on_event_time(59_999), TriggerResult::Continue);

    // Fire exactly at window end
    assert_eq!(trigger.on_event_time(60_000), TriggerResult::Fire);

    // Does not fire again
    assert_eq!(trigger.on_event_time(70_000), TriggerResult::Continue);
}

// ---------------------------------------------------------------------------
// Watermark progression
// ---------------------------------------------------------------------------

#[test]
fn test_watermark_progression_multi_source() {
    let mut tracker = WatermarkTracker::new();

    // Two sources start at different positions
    tracker.update("src_a", 10_000);
    tracker.update("src_b", 5_000);
    assert_eq!(tracker.global_watermark(), 5_000); // min

    // Source B advances past A
    tracker.update("src_b", 15_000);
    assert_eq!(tracker.global_watermark(), 10_000); // A is lagging

    // Source A catches up
    tracker.update("src_a", 20_000);
    assert_eq!(tracker.global_watermark(), 15_000); // B is lagging

    // Both advance
    tracker.update("src_a", 25_000);
    tracker.update("src_b", 25_000);
    assert_eq!(tracker.global_watermark(), 25_000);
}

#[test]
fn test_watermark_does_not_regress() {
    let mut tracker = WatermarkTracker::new();
    tracker.update("src", 10_000);
    tracker.update("src", 5_000); // attempt regression
    assert_eq!(tracker.source_watermark("src"), Some(10_000));
    assert_eq!(tracker.global_watermark(), 10_000);
}

// ---------------------------------------------------------------------------
// Multiple group keys with windows
// ---------------------------------------------------------------------------

#[test]
fn test_multiple_group_keys_tumbling() {
    let assigner = TumblingWindowAssigner::new(60_000); // 1 min windows

    // Events for different "groups" at different times
    let w_a1 = assigner.assign_windows(10_000);  // group A event
    let w_b1 = assigner.assign_windows(20_000);  // group B event
    let w_a2 = assigner.assign_windows(50_000);  // group A event

    // All in same window
    assert_eq!(w_a1[0], w_b1[0]);
    assert_eq!(w_b1[0], w_a2[0]);

    // Event in next window
    let w_a3 = assigner.assign_windows(70_000);
    assert_ne!(w_a2[0], w_a3[0]);
}

// ---------------------------------------------------------------------------
// Combined watermark + late data + trigger flow
// ---------------------------------------------------------------------------

#[test]
fn test_full_windowing_flow() {
    // Setup: 1-minute tumbling window with 5s allowed lateness
    let assigner = TumblingWindowAssigner::new(60_000);
    let policy = AllowedLatenessPolicy::new(5_000);
    let mut trigger = OnWatermarkTrigger::new(60_000);
    let mut tracker = WatermarkTracker::new();

    // Events arrive in the [0, 60000) window
    let w1 = assigner.assign_windows(10_000);
    let w2 = assigner.assign_windows(30_000);
    assert_eq!(w1[0], w2[0]); // same window

    // Watermark advances but hasn't reached window end
    tracker.update("src", 50_000);
    assert_eq!(trigger.on_event_time(50_000), TriggerResult::Continue);

    // Watermark reaches window end — trigger fires
    tracker.update("src", 60_000);
    assert_eq!(trigger.on_event_time(60_000), TriggerResult::Fire);

    // Late event at 58000 — within 5s lateness (watermark=60000, bound=55000)
    assert!(policy.is_late(58_000, 60_000));
    assert!(policy.is_within_lateness(58_000, 60_000));

    // Very late event at 50000 — beyond lateness
    assert!(policy.is_too_late(50_000, 60_000));
}

#[test]
fn test_session_out_of_order_events() {
    let assigner = SessionWindowAssigner::new(5_000);

    // Events arrive out of order
    assigner.assign_windows(10_000); // [10000, 15000)
    assigner.assign_windows(1_000);  // [1000, 6000)
    assert_eq!(assigner.session_count(), 2); // separate

    // Middle event at 5500: candidate [5500, 10500) overlaps both:
    //   overlaps [1000, 6000): 5500 < 6000 && 1000 < 10500 = true
    //   overlaps [10000, 15000): 10000 < 10500 && 5500 < 15000 = true
    let w = assigner.assign_windows(5_500);
    assert_eq!(assigner.session_count(), 1);
    let (start, end) = SessionWindowAssigner::get_window_bounds(&w[0]).unwrap();
    assert_eq!(start, 1_000);
    assert_eq!(end, 15_000);
}

#[test]
fn test_sliding_window_overlap_correctness() {
    // 10s window, 5s slide
    let assigner = SlidingWindowAssigner::new(10_000, 5_000);

    // At ts=7500, should be in 2 windows: [5000, 15000) and [0, 10000)
    let windows = assigner.assign_windows(7_500);
    assert_eq!(windows.len(), 2);

    let mut bounds: Vec<(i64, i64)> = windows
        .iter()
        .map(|w| SlidingWindowAssigner::get_window_bounds(w).unwrap())
        .collect();
    bounds.sort_by_key(|b| b.0);

    assert_eq!(bounds[0], (0, 10_000));
    assert_eq!(bounds[1], (5_000, 15_000));
}
