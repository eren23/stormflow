use stormflow_core::error::Result;
use stormflow_core::event::StreamEvent;
use stormflow_core::operator::{Operator, OperatorId};

/// Watermark generator that tracks max event time and periodically emits watermarks.
///
/// Emits a watermark whenever the max observed event time advances by at least
/// `emit_interval_ms` since the last emitted watermark. The emitted watermark
/// is `max_event_time - max_out_of_orderness_ms` to account for late data.
pub struct WatermarkGenerator {
    id: OperatorId,
    max_event_time: i64,
    max_out_of_orderness_ms: i64,
    emit_interval_ms: i64,
    last_emitted_at: i64,
}

impl WatermarkGenerator {
    pub fn new(
        id: impl Into<OperatorId>,
        max_out_of_orderness_ms: i64,
        emit_interval_ms: i64,
    ) -> Self {
        Self {
            id: id.into(),
            max_event_time: i64::MIN,
            max_out_of_orderness_ms,
            emit_interval_ms,
            last_emitted_at: i64::MIN,
        }
    }

    /// Get the current max observed event time.
    pub fn max_event_time(&self) -> i64 {
        self.max_event_time
    }
}

impl Operator for WatermarkGenerator {
    fn id(&self) -> &OperatorId {
        &self.id
    }

    fn process(&mut self, event: StreamEvent) -> Result<Vec<StreamEvent>> {
        match &event {
            StreamEvent::Data { timestamp, .. } => {
                self.max_event_time = self.max_event_time.max(*timestamp);

                let wm_time = self.max_event_time - self.max_out_of_orderness_ms;

                // Check if we should emit a new watermark
                if self.last_emitted_at == i64::MIN
                    || self.max_event_time - self.last_emitted_at >= self.emit_interval_ms
                {
                    self.last_emitted_at = self.max_event_time;
                    Ok(vec![event, StreamEvent::watermark(wm_time)])
                } else {
                    Ok(vec![event])
                }
            }
            StreamEvent::Watermark(_) | StreamEvent::Checkpoint(_) => Ok(vec![event]),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use stormflow_core::event::Row;
    use stormflow_core::types::Value;

    fn make_data(ts: i64) -> StreamEvent {
        StreamEvent::data(Row::new(vec![Value::Int(1)]), ts)
    }

    #[test]
    fn test_watermark_gen_first_event_emits() {
        let mut wg = WatermarkGenerator::new("wg1", 100, 500);
        let result = wg.process(make_data(1000)).unwrap();
        assert_eq!(result.len(), 2);
        assert!(result[0].is_data());
        assert!(result[1].is_watermark());
        if let StreamEvent::Watermark(wm) = &result[1] {
            assert_eq!(wm.timestamp, 900); // 1000 - 100
        }
    }

    #[test]
    fn test_watermark_gen_no_emit_within_interval() {
        let mut wg = WatermarkGenerator::new("wg1", 100, 500);
        wg.process(make_data(1000)).unwrap();
        // ts=1200, only 200ms since last emit -> no watermark
        let result = wg.process(make_data(1200)).unwrap();
        assert_eq!(result.len(), 1);
        assert!(result[0].is_data());
    }

    #[test]
    fn test_watermark_gen_emits_after_interval() {
        let mut wg = WatermarkGenerator::new("wg1", 100, 500);
        wg.process(make_data(1000)).unwrap();
        // ts=1500, 500ms since last emit -> emit
        let result = wg.process(make_data(1500)).unwrap();
        assert_eq!(result.len(), 2);
        if let StreamEvent::Watermark(wm) = &result[1] {
            assert_eq!(wm.timestamp, 1400); // 1500 - 100
        }
    }

    #[test]
    fn test_watermark_gen_out_of_order_no_regress() {
        let mut wg = WatermarkGenerator::new("wg1", 100, 500);
        wg.process(make_data(2000)).unwrap();
        // Out-of-order event at 1500 should not regress max
        wg.process(make_data(1500)).unwrap();
        assert_eq!(wg.max_event_time(), 2000);
    }

    #[test]
    fn test_watermark_gen_passes_watermark() {
        let mut wg = WatermarkGenerator::new("wg1", 100, 500);
        let event = StreamEvent::watermark(5000);
        let result = wg.process(event).unwrap();
        assert_eq!(result.len(), 1);
        assert!(result[0].is_watermark());
    }

    #[test]
    fn test_watermark_gen_passes_checkpoint() {
        let mut wg = WatermarkGenerator::new("wg1", 100, 500);
        let event = StreamEvent::checkpoint(1, 5000);
        let result = wg.process(event).unwrap();
        assert_eq!(result.len(), 1);
        assert!(result[0].is_checkpoint());
    }

    #[test]
    fn test_watermark_gen_max_event_time() {
        let mut wg = WatermarkGenerator::new("wg1", 100, 500);
        wg.process(make_data(1000)).unwrap();
        wg.process(make_data(2000)).unwrap();
        wg.process(make_data(1500)).unwrap();
        assert_eq!(wg.max_event_time(), 2000);
    }

    #[test]
    fn test_watermark_gen_zero_out_of_orderness() {
        let mut wg = WatermarkGenerator::new("wg1", 0, 500);
        let result = wg.process(make_data(1000)).unwrap();
        if let StreamEvent::Watermark(wm) = &result[1] {
            assert_eq!(wm.timestamp, 1000);
        }
    }

    #[test]
    fn test_watermark_gen_small_interval() {
        let mut wg = WatermarkGenerator::new("wg1", 100, 1);
        // Every event beyond the first should emit a watermark
        let r1 = wg.process(make_data(1000)).unwrap();
        assert_eq!(r1.len(), 2);
        let r2 = wg.process(make_data(1001)).unwrap();
        assert_eq!(r2.len(), 2);
    }

    #[test]
    fn test_watermark_gen_large_gap() {
        let mut wg = WatermarkGenerator::new("wg1", 100, 500);
        wg.process(make_data(1000)).unwrap();
        // Large gap should emit
        let result = wg.process(make_data(10000)).unwrap();
        assert_eq!(result.len(), 2);
        if let StreamEvent::Watermark(wm) = &result[1] {
            assert_eq!(wm.timestamp, 9900);
        }
    }

    #[test]
    fn test_watermark_gen_preserves_data() {
        let mut wg = WatermarkGenerator::new("wg1", 100, 500);
        let event = StreamEvent::data(
            Row::new(vec![Value::Int(42), Value::String("hello".into())]),
            1000,
        );
        let result = wg.process(event).unwrap();
        if let StreamEvent::Data { row, timestamp } = &result[0] {
            assert_eq!(*timestamp, 1000);
            assert_eq!(row.get(0).unwrap().clone(), Value::Int(42));
        }
    }

    #[test]
    fn test_watermark_gen_id() {
        let wg = WatermarkGenerator::new("my_wg", 100, 500);
        assert_eq!(wg.id(), "my_wg");
    }
}
