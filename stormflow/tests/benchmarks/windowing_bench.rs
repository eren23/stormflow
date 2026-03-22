//! Windowing benchmarks for StormFlow.
//!
//! Measures window assignment, trigger evaluation, watermark tracking,
//! and late data policy performance.

use criterion::{black_box, criterion_group, criterion_main, Criterion};

use stormflow_core::{WindowAssigner, Trigger};
use stormflow_window::{
    TumblingWindowAssigner, SlidingWindowAssigner, SessionWindowAssigner,
    WatermarkTracker, AllowedLatenessPolicy,
    OnWatermarkTrigger, OnCountTrigger, EarlyLateTrigger, CompositeTrigger,
};

// ---------------------------------------------------------------------------
// Window assignment benchmarks
// ---------------------------------------------------------------------------

fn bench_tumbling_assignment(c: &mut Criterion) {
    let assigner = TumblingWindowAssigner::new(60_000);

    c.bench_function("window/tumbling_assign", |b| {
        b.iter(|| {
            let w = assigner.assign_windows(black_box(45_000));
            black_box(w);
        })
    });
}

fn bench_sliding_assignment(c: &mut Criterion) {
    let assigner = SlidingWindowAssigner::new(3_600_000, 300_000); // 1h / 5min

    c.bench_function("window/sliding_assign_12_windows", |b| {
        b.iter(|| {
            let w = assigner.assign_windows(black_box(1_800_000));
            black_box(w);
        })
    });
}

fn bench_session_assignment_sequential(c: &mut Criterion) {
    c.bench_function("window/session_assign_100_events", |b| {
        b.iter(|| {
            let assigner = SessionWindowAssigner::new(5_000);
            for i in 0..100 {
                let w = assigner.assign_windows(black_box(i * 3_000));
                black_box(w);
            }
        })
    });
}

fn bench_session_merge_burst(c: &mut Criterion) {
    c.bench_function("window/session_merge_50_events", |b| {
        b.iter(|| {
            let assigner = SessionWindowAssigner::new(10_000);
            // Create separate sessions first
            for i in 0..10 {
                assigner.assign_windows(black_box(i * 100_000));
            }
            // Bridge them with overlapping events
            for i in 0..50 {
                let ts = i * 20_000 + 5_000;
                assigner.assign_windows(black_box(ts));
            }
        })
    });
}

// ---------------------------------------------------------------------------
// Trigger benchmarks
// ---------------------------------------------------------------------------

fn bench_watermark_trigger(c: &mut Criterion) {
    c.bench_function("trigger/watermark_evaluate_1000", |b| {
        b.iter(|| {
            let mut trigger = OnWatermarkTrigger::new(60_000);
            for i in 0..1000 {
                let r = trigger.on_event_time(black_box(i * 100));
                black_box(r);
            }
        })
    });
}

fn bench_count_trigger(c: &mut Criterion) {
    c.bench_function("trigger/count_evaluate_1000", |b| {
        b.iter(|| {
            let mut trigger = OnCountTrigger::new(10);
            for i in 0..1000 {
                let r = trigger.on_element(black_box(i));
                black_box(r);
            }
        })
    });
}

fn bench_early_late_trigger(c: &mut Criterion) {
    c.bench_function("trigger/early_late_1000_events", |b| {
        b.iter(|| {
            let early = Box::new(OnCountTrigger::new(5));
            let late = Box::new(OnCountTrigger::new(1));
            let mut trigger = EarlyLateTrigger::new(early, late, 50_000);
            for i in 0..500 {
                let r = trigger.on_element(black_box(i * 100));
                black_box(r);
            }
            trigger.on_event_time(50_000);
            for i in 500..1000 {
                let r = trigger.on_element(black_box(i * 100));
                black_box(r);
            }
        })
    });
}

fn bench_composite_trigger(c: &mut Criterion) {
    c.bench_function("trigger/composite_3_triggers", |b| {
        b.iter(|| {
            let triggers: Vec<Box<dyn Trigger>> = vec![
                Box::new(OnCountTrigger::new(100)),
                Box::new(OnWatermarkTrigger::new(60_000)),
                Box::new(OnCountTrigger::new(50)),
            ];
            let mut trigger = CompositeTrigger::new(triggers);
            for i in 0..500 {
                let r = trigger.on_element(black_box(i * 100));
                black_box(r);
            }
        })
    });
}

// ---------------------------------------------------------------------------
// Watermark tracker benchmarks
// ---------------------------------------------------------------------------

fn bench_watermark_tracker_update(c: &mut Criterion) {
    c.bench_function("watermark/tracker_update_10_sources", |b| {
        b.iter(|| {
            let mut tracker = WatermarkTracker::new();
            for round in 0..100 {
                for src in 0..10 {
                    let name = format!("src_{}", src);
                    let wm = (round * 10 + src) * 1000;
                    tracker.update(&name, black_box(wm));
                }
            }
            black_box(tracker.global_watermark());
        })
    });
}

fn bench_watermark_tracker_global(c: &mut Criterion) {
    let mut tracker = WatermarkTracker::new();
    for i in 0..100 {
        tracker.update(&format!("src_{}", i), i * 1000);
    }

    c.bench_function("watermark/global_query_100_sources", |b| {
        b.iter(|| {
            black_box(tracker.global_watermark());
        })
    });
}

// ---------------------------------------------------------------------------
// Late data policy benchmarks
// ---------------------------------------------------------------------------

fn bench_late_data_policy(c: &mut Criterion) {
    let policy = AllowedLatenessPolicy::new(30_000);

    c.bench_function("late_data/policy_check_1000", |b| {
        b.iter(|| {
            let watermark = 100_000i64;
            for i in 0..1000 {
                let event_time = watermark - (i * 50);
                let is_late = policy.is_late(black_box(event_time), black_box(watermark));
                let within = policy.is_within_lateness(black_box(event_time), black_box(watermark));
                let too_late = policy.is_too_late(black_box(event_time), black_box(watermark));
                black_box((is_late, within, too_late));
            }
        })
    });
}

// ---------------------------------------------------------------------------
// Window bounds parsing
// ---------------------------------------------------------------------------

fn bench_window_bounds_parsing(c: &mut Criterion) {
    c.bench_function("window/tumbling_parse_bounds", |b| {
        b.iter(|| {
            let bounds = TumblingWindowAssigner::get_window_bounds(black_box("t_300000_360000"));
            black_box(bounds);
        })
    });

    c.bench_function("window/sliding_parse_bounds", |b| {
        b.iter(|| {
            let bounds = SlidingWindowAssigner::get_window_bounds(black_box("sl_300000_3900000"));
            black_box(bounds);
        })
    });

    c.bench_function("window/session_parse_bounds", |b| {
        b.iter(|| {
            let bounds = SessionWindowAssigner::get_window_bounds(black_box("s_1000_6000"));
            black_box(bounds);
        })
    });
}

criterion_group!(
    benches,
    bench_tumbling_assignment,
    bench_sliding_assignment,
    bench_session_assignment_sequential,
    bench_session_merge_burst,
    bench_watermark_trigger,
    bench_count_trigger,
    bench_early_late_trigger,
    bench_composite_trigger,
    bench_watermark_tracker_update,
    bench_watermark_tracker_global,
    bench_late_data_policy,
    bench_window_bounds_parsing,
);
criterion_main!(benches);
