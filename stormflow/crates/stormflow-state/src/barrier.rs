use std::collections::HashSet;

use stormflow_core::event::StreamEvent;

/// Aligns checkpoint barriers across multiple inputs for a single operator.
///
/// In the Chandy-Lamport protocol, an operator with multiple inputs must wait
/// until it has received a barrier from every input before taking its snapshot.
/// Events arriving on inputs that have already sent their barrier are buffered
/// and released once all barriers are received.
pub struct BarrierAligner {
    num_inputs: usize,
    barriers_received: HashSet<usize>,
    current_checkpoint_id: Option<u64>,
    buffered: Vec<Vec<StreamEvent>>,
}

impl BarrierAligner {
    /// Create a new barrier aligner for the given number of inputs.
    pub fn new(num_inputs: usize) -> Self {
        BarrierAligner {
            num_inputs,
            barriers_received: HashSet::new(),
            current_checkpoint_id: None,
            buffered: (0..num_inputs).map(|_| Vec::new()).collect(),
        }
    }

    /// Process an event from a specific input channel.
    ///
    /// Returns events that should be forwarded downstream:
    /// - Data/Watermark from an unaligned input: passed through immediately.
    /// - Data/Watermark from an aligned input (barrier already received): buffered.
    /// - Checkpoint barrier: when all inputs have received their barrier, the
    ///   checkpoint event and all buffered events are released.
    pub fn process(&mut self, input_idx: usize, event: StreamEvent) -> Vec<StreamEvent> {
        match &event {
            StreamEvent::Checkpoint(barrier) => {
                self.handle_barrier(input_idx, barrier.checkpoint_id, barrier.timestamp)
            }
            _ => {
                if self.barriers_received.contains(&input_idx) {
                    // This input already sent its barrier; buffer until alignment completes
                    self.buffered[input_idx].push(event);
                    Vec::new()
                } else {
                    // Not aligning on this input yet — pass through
                    vec![event]
                }
            }
        }
    }

    fn handle_barrier(
        &mut self,
        input_idx: usize,
        checkpoint_id: u64,
        timestamp: i64,
    ) -> Vec<StreamEvent> {
        if self.current_checkpoint_id.is_none() {
            self.current_checkpoint_id = Some(checkpoint_id);
        }

        self.barriers_received.insert(input_idx);

        if self.barriers_received.len() == self.num_inputs {
            // All inputs aligned — emit checkpoint + buffered events
            let mut output = vec![StreamEvent::checkpoint(checkpoint_id, timestamp)];

            for buf in &mut self.buffered {
                output.append(buf);
            }

            // Reset alignment state
            self.barriers_received.clear();
            self.current_checkpoint_id = None;

            output
        } else {
            Vec::new()
        }
    }

    /// Returns true if alignment is in progress (at least one barrier received
    /// but not all).
    pub fn is_aligning(&self) -> bool {
        !self.barriers_received.is_empty() && self.barriers_received.len() < self.num_inputs
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use stormflow_core::event::Row;
    use stormflow_core::types::Value;

    fn data_event(val: i32, ts: i64) -> StreamEvent {
        StreamEvent::data(Row::new(vec![Value::Int(val)]), ts)
    }

    fn barrier_event(id: u64, ts: i64) -> StreamEvent {
        StreamEvent::checkpoint(id, ts)
    }

    #[test]
    fn test_single_input_passthrough() {
        let mut aligner = BarrierAligner::new(1);

        let out = aligner.process(0, data_event(1, 100));
        assert_eq!(out.len(), 1);
        assert!(out[0].is_data());

        // Barrier should complete immediately with 1 input
        let out = aligner.process(0, barrier_event(1, 200));
        assert_eq!(out.len(), 1);
        assert!(out[0].is_checkpoint());
    }

    #[test]
    fn test_two_inputs_data_before_barrier() {
        let mut aligner = BarrierAligner::new(2);

        // Data on both inputs passes through before any barrier
        let out = aligner.process(0, data_event(1, 100));
        assert_eq!(out.len(), 1);
        assert!(out[0].is_data());

        let out = aligner.process(1, data_event(2, 100));
        assert_eq!(out.len(), 1);
        assert!(out[0].is_data());
    }

    #[test]
    fn test_two_inputs_first_barrier_buffers() {
        let mut aligner = BarrierAligner::new(2);

        // Barrier on input 0
        let out = aligner.process(0, barrier_event(1, 200));
        assert!(out.is_empty());
        assert!(aligner.is_aligning());

        // Data on input 0 should be buffered (barrier already received)
        let out = aligner.process(0, data_event(10, 201));
        assert!(out.is_empty());

        // Data on input 1 should pass through (no barrier yet)
        let out = aligner.process(1, data_event(20, 202));
        assert_eq!(out.len(), 1);
        assert!(out[0].is_data());
    }

    #[test]
    fn test_two_inputs_second_barrier_releases() {
        let mut aligner = BarrierAligner::new(2);

        // Barrier on input 0
        aligner.process(0, barrier_event(1, 200));

        // Buffer some data on input 0
        aligner.process(0, data_event(10, 201));
        aligner.process(0, data_event(11, 202));

        // Barrier on input 1 completes alignment
        let out = aligner.process(1, barrier_event(1, 203));

        // Should get: checkpoint + 2 buffered events
        assert_eq!(out.len(), 3);
        assert!(out[0].is_checkpoint());
        assert!(out[1].is_data());
        assert!(out[2].is_data());
    }

    #[test]
    fn test_two_inputs_buffer_order() {
        let mut aligner = BarrierAligner::new(2);

        aligner.process(0, barrier_event(1, 200));

        // Buffer events on input 0
        aligner.process(0, data_event(10, 201));
        aligner.process(0, data_event(11, 202));

        // Complete alignment
        let out = aligner.process(1, barrier_event(1, 203));

        // Buffered events should maintain original order
        assert!(out[0].is_checkpoint());
        if let StreamEvent::Data { row, .. } = &out[1] {
            assert!(matches!(row.get(0), Some(Value::Int(10))));
        } else {
            panic!("expected data event");
        }
        if let StreamEvent::Data { row, .. } = &out[2] {
            assert!(matches!(row.get(0), Some(Value::Int(11))));
        } else {
            panic!("expected data event");
        }
    }

    #[test]
    fn test_three_inputs_alignment() {
        let mut aligner = BarrierAligner::new(3);

        // Barrier on input 0
        let out = aligner.process(0, barrier_event(1, 100));
        assert!(out.is_empty());
        assert!(aligner.is_aligning());

        // Buffer data on input 0
        aligner.process(0, data_event(10, 101));

        // Barrier on input 1
        let out = aligner.process(1, barrier_event(1, 102));
        assert!(out.is_empty());
        assert!(aligner.is_aligning());

        // Buffer data on input 1
        aligner.process(1, data_event(20, 103));

        // Data on input 2 passes through (no barrier yet)
        let out = aligner.process(2, data_event(30, 104));
        assert_eq!(out.len(), 1);

        // Barrier on input 2 completes alignment
        let out = aligner.process(2, barrier_event(1, 105));

        // checkpoint + buffered from input 0 + buffered from input 1
        assert_eq!(out.len(), 3);
        assert!(out[0].is_checkpoint());
        assert!(out[1].is_data());
        assert!(out[2].is_data());
        assert!(!aligner.is_aligning());
    }

    #[test]
    fn test_is_aligning_false_initially() {
        let aligner = BarrierAligner::new(2);
        assert!(!aligner.is_aligning());
    }

    #[test]
    fn test_is_aligning_true_partial() {
        let mut aligner = BarrierAligner::new(3);

        aligner.process(0, barrier_event(1, 100));
        assert!(aligner.is_aligning());

        aligner.process(1, barrier_event(1, 101));
        assert!(aligner.is_aligning());
    }

    #[test]
    fn test_is_aligning_false_after_all() {
        let mut aligner = BarrierAligner::new(2);

        aligner.process(0, barrier_event(1, 100));
        aligner.process(1, barrier_event(1, 101));

        assert!(!aligner.is_aligning());
    }

    #[test]
    fn test_watermark_buffered() {
        let mut aligner = BarrierAligner::new(2);

        aligner.process(0, barrier_event(1, 100));

        // Watermark on input 0 (already aligned) should be buffered
        let out = aligner.process(0, StreamEvent::watermark(150));
        assert!(out.is_empty());

        // Watermark on input 1 (not yet aligned) should pass through
        let out = aligner.process(1, StreamEvent::watermark(160));
        assert_eq!(out.len(), 1);
        assert!(out[0].is_watermark());

        // Complete alignment
        let out = aligner.process(1, barrier_event(1, 170));

        // checkpoint + buffered watermark
        assert_eq!(out.len(), 2);
        assert!(out[0].is_checkpoint());
        assert!(out[1].is_watermark());
    }

    #[test]
    fn test_consecutive_checkpoints() {
        let mut aligner = BarrierAligner::new(2);

        // First checkpoint
        aligner.process(0, barrier_event(1, 100));
        aligner.process(0, data_event(10, 101));
        let out = aligner.process(1, barrier_event(1, 102));
        assert_eq!(out.len(), 2); // checkpoint + 1 buffered
        assert!(out[0].is_checkpoint());

        // Data flows normally between checkpoints
        let out = aligner.process(0, data_event(20, 200));
        assert_eq!(out.len(), 1);

        // Second checkpoint
        aligner.process(0, barrier_event(2, 300));
        aligner.process(0, data_event(30, 301));
        let out = aligner.process(1, barrier_event(2, 302));
        assert_eq!(out.len(), 2);
        assert!(out[0].is_checkpoint());
        if let StreamEvent::Checkpoint(b) = &out[0] {
            assert_eq!(b.checkpoint_id, 2);
        }
    }
}
