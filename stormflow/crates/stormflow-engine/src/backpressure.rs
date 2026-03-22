use std::sync::atomic::Ordering;
use std::sync::Arc;

use crate::channel::ChannelMetrics;

/// A snapshot of backpressure state for a single channel.
#[derive(Debug, Clone)]
pub struct ChannelBackpressureReport {
    pub name: String,
    pub events_sent: u64,
    pub events_received: u64,
    pub backpressure_count: u64,
    pub is_under_pressure: bool,
}

/// Monitors backpressure across all channels in an execution DAG.
pub struct BackpressureMonitor {
    channels: Vec<(String, Arc<ChannelMetrics>)>,
}

impl BackpressureMonitor {
    pub fn new() -> Self {
        Self {
            channels: Vec::new(),
        }
    }

    /// Register a channel for monitoring.
    pub fn register_channel(&mut self, name: impl Into<String>, metrics: Arc<ChannelMetrics>) {
        self.channels.push((name.into(), metrics));
    }

    /// Produce a report for every registered channel.
    pub fn report(&self) -> Vec<ChannelBackpressureReport> {
        self.channels
            .iter()
            .map(|(name, metrics)| {
                let sent = metrics.events_sent.load(Ordering::Relaxed);
                let received = metrics.events_received.load(Ordering::Relaxed);
                let bp_count = metrics.backpressure_count.load(Ordering::Relaxed);

                ChannelBackpressureReport {
                    name: name.clone(),
                    events_sent: sent,
                    events_received: received,
                    backpressure_count: bp_count,
                    is_under_pressure: bp_count > 0 && sent > received,
                }
            })
            .collect()
    }

    /// Sum of backpressure counts across all channels.
    pub fn total_backpressure_count(&self) -> u64 {
        self.channels
            .iter()
            .map(|(_, m)| m.backpressure_count.load(Ordering::Relaxed))
            .sum()
    }

    /// True if any channel is currently experiencing backpressure.
    pub fn any_under_pressure(&self) -> bool {
        self.report().iter().any(|r| r.is_under_pressure)
    }

    /// Number of channels being monitored.
    pub fn channel_count(&self) -> usize {
        self.channels.len()
    }
}

impl Default for BackpressureMonitor {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::channel::bounded_channel;
    use stormflow_core::event::{Row, StreamEvent};
    use stormflow_core::types::Value;

    fn data_event(val: i32) -> StreamEvent {
        StreamEvent::data(Row::new(vec![Value::Int(val)]), 0)
    }

    #[test]
    fn test_monitor_empty() {
        let monitor = BackpressureMonitor::new();
        assert_eq!(monitor.channel_count(), 0);
        assert_eq!(monitor.total_backpressure_count(), 0);
        assert!(!monitor.any_under_pressure());
    }

    #[test]
    fn test_monitor_register_channel() {
        let mut monitor = BackpressureMonitor::new();
        let (tx, _rx) = bounded_channel(16);
        monitor.register_channel("ch0", tx.metrics().clone());
        assert_eq!(monitor.channel_count(), 1);
    }

    #[test]
    fn test_monitor_report_no_pressure() {
        let mut monitor = BackpressureMonitor::new();
        let (tx, rx) = bounded_channel(16);
        monitor.register_channel("ch0", tx.metrics().clone());

        tx.send(data_event(1)).unwrap();
        rx.recv().unwrap();

        let reports = monitor.report();
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].events_sent, 1);
        assert_eq!(reports[0].events_received, 1);
        assert!(!reports[0].is_under_pressure);
    }

    #[test]
    fn test_monitor_detects_backpressure() {
        let mut monitor = BackpressureMonitor::new();
        let (tx, rx) = bounded_channel(1);
        monitor.register_channel("ch0", tx.metrics().clone());

        tx.send(data_event(1)).unwrap();

        // Second send will encounter backpressure (capacity = 1)
        let handle = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(10));
            rx.recv().unwrap();
            rx.recv().unwrap();
        });

        tx.send(data_event(2)).unwrap();
        handle.join().unwrap();

        assert!(monitor.total_backpressure_count() >= 1);
    }

    #[test]
    fn test_monitor_multiple_channels() {
        let mut monitor = BackpressureMonitor::new();
        let (tx1, _rx1) = bounded_channel(16);
        let (tx2, _rx2) = bounded_channel(16);
        monitor.register_channel("ch0", tx1.metrics().clone());
        monitor.register_channel("ch1", tx2.metrics().clone());

        assert_eq!(monitor.channel_count(), 2);
        let reports = monitor.report();
        assert_eq!(reports.len(), 2);
        assert_eq!(reports[0].name, "ch0");
        assert_eq!(reports[1].name, "ch1");
    }
}
