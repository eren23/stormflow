use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use crossbeam_channel::{self, Receiver, Sender, TrySendError};
use stormflow_core::event::StreamEvent;

/// Metrics tracked for a single channel.
pub struct ChannelMetrics {
    pub events_sent: AtomicU64,
    pub events_received: AtomicU64,
    pub backpressure_count: AtomicU64,
}

impl ChannelMetrics {
    pub fn new() -> Self {
        Self {
            events_sent: AtomicU64::new(0),
            events_received: AtomicU64::new(0),
            backpressure_count: AtomicU64::new(0),
        }
    }
}

impl Default for ChannelMetrics {
    fn default() -> Self {
        Self::new()
    }
}

/// Instrumented sender wrapper around a crossbeam bounded channel.
pub struct ChannelSender {
    inner: Sender<StreamEvent>,
    metrics: Arc<ChannelMetrics>,
}

impl ChannelSender {
    /// Send an event, blocking if the channel is full. Tracks backpressure.
    pub fn send(&self, event: StreamEvent) -> Result<(), crossbeam_channel::SendError<StreamEvent>> {
        match self.inner.try_send(event) {
            Ok(()) => {
                self.metrics.events_sent.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            Err(TrySendError::Full(event)) => {
                self.metrics
                    .backpressure_count
                    .fetch_add(1, Ordering::Relaxed);
                self.inner.send(event)?;
                self.metrics.events_sent.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
            Err(TrySendError::Disconnected(event)) => {
                Err(crossbeam_channel::SendError(event))
            }
        }
    }

    pub fn metrics(&self) -> &Arc<ChannelMetrics> {
        &self.metrics
    }
}

impl Clone for ChannelSender {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            metrics: self.metrics.clone(),
        }
    }
}

/// Instrumented receiver wrapper around a crossbeam bounded channel.
pub struct ChannelReceiver {
    inner: Receiver<StreamEvent>,
    metrics: Arc<ChannelMetrics>,
}

impl ChannelReceiver {
    /// Blocking receive. Returns `Err` when all senders have been dropped.
    pub fn recv(&self) -> Result<StreamEvent, crossbeam_channel::RecvError> {
        let event = self.inner.recv()?;
        self.metrics
            .events_received
            .fetch_add(1, Ordering::Relaxed);
        Ok(event)
    }

    /// Non-blocking receive attempt.
    pub fn try_recv(&self) -> Result<StreamEvent, crossbeam_channel::TryRecvError> {
        let event = self.inner.try_recv()?;
        self.metrics
            .events_received
            .fetch_add(1, Ordering::Relaxed);
        Ok(event)
    }

    /// Access the underlying crossbeam receiver (for use with `crossbeam_channel::Select`).
    pub fn inner(&self) -> &Receiver<StreamEvent> {
        &self.inner
    }

    pub fn metrics(&self) -> &Arc<ChannelMetrics> {
        &self.metrics
    }
}

/// Create a bounded channel pair with shared metrics.
pub fn bounded_channel(capacity: usize) -> (ChannelSender, ChannelReceiver) {
    let (tx, rx) = crossbeam_channel::bounded(capacity);
    let metrics = Arc::new(ChannelMetrics::new());
    (
        ChannelSender {
            inner: tx,
            metrics: metrics.clone(),
        },
        ChannelReceiver {
            inner: rx,
            metrics,
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use stormflow_core::event::Row;
    use stormflow_core::types::Value;

    fn data_event(val: i32, ts: i64) -> StreamEvent {
        StreamEvent::data(Row::new(vec![Value::Int(val)]), ts)
    }

    #[test]
    fn test_bounded_channel_send_recv() {
        let (tx, rx) = bounded_channel(16);
        tx.send(data_event(1, 100)).unwrap();
        let event = rx.recv().unwrap();
        assert!(event.is_data());
    }

    #[test]
    fn test_channel_metrics_send() {
        let (tx, _rx) = bounded_channel(16);
        tx.send(data_event(1, 100)).unwrap();
        tx.send(data_event(2, 200)).unwrap();
        assert_eq!(tx.metrics().events_sent.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn test_channel_metrics_recv() {
        let (tx, rx) = bounded_channel(16);
        tx.send(data_event(1, 100)).unwrap();
        tx.send(data_event(2, 200)).unwrap();
        rx.recv().unwrap();
        rx.recv().unwrap();
        assert_eq!(rx.metrics().events_received.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn test_channel_backpressure_metric() {
        // Capacity of 1: second send should block and record backpressure
        let (tx, rx) = bounded_channel(1);
        tx.send(data_event(1, 100)).unwrap();

        // Spawn a thread to consume, unblocking the sender
        let handle = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(10));
            rx.recv().unwrap();
            rx.recv().unwrap();
            rx.metrics().events_received.load(Ordering::Relaxed)
        });

        tx.send(data_event(2, 200)).unwrap();
        let received = handle.join().unwrap();
        assert_eq!(received, 2);
        assert!(tx.metrics().backpressure_count.load(Ordering::Relaxed) >= 1);
    }

    #[test]
    fn test_channel_disconnect_on_drop() {
        let (tx, rx) = bounded_channel(16);
        drop(tx);
        assert!(rx.recv().is_err());
    }

    #[test]
    fn test_channel_try_recv_empty() {
        let (_tx, rx) = bounded_channel(16);
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn test_channel_sender_clone() {
        let (tx, rx) = bounded_channel(16);
        let tx2 = tx.clone();
        tx.send(data_event(1, 100)).unwrap();
        tx2.send(data_event(2, 200)).unwrap();
        // Both share the same metrics
        assert_eq!(tx.metrics().events_sent.load(Ordering::Relaxed), 2);
        assert!(rx.recv().is_ok());
        assert!(rx.recv().is_ok());
    }

    #[test]
    fn test_channel_passes_watermark() {
        let (tx, rx) = bounded_channel(16);
        tx.send(StreamEvent::watermark(5000)).unwrap();
        let event = rx.recv().unwrap();
        assert!(event.is_watermark());
    }

    #[test]
    fn test_channel_passes_checkpoint() {
        let (tx, rx) = bounded_channel(16);
        tx.send(StreamEvent::checkpoint(1, 1000)).unwrap();
        let event = rx.recv().unwrap();
        assert!(event.is_checkpoint());
    }
}
