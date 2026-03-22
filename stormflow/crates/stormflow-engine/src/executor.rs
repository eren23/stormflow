use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use stormflow_core::error::{Result, StormFlowError};
use stormflow_state::barrier::BarrierAligner;

use crate::backpressure::BackpressureMonitor;
use crate::channel::{bounded_channel, ChannelReceiver, ChannelSender};
use crate::dag::{DagNodeState, ExecutionDag, NodeKind};

/// Default channel capacity when none is specified.
const DEFAULT_CHANNEL_CAPACITY: usize = 1024;

/// Result of executing a DAG.
#[derive(Debug)]
pub struct ExecutionResult {
    pub nodes_executed: usize,
    pub events_processed: u64,
}

/// Executes an `ExecutionDag` by spawning one tokio task per node.
pub struct DagExecutor {
    channel_capacity: usize,
}

impl DagExecutor {
    pub fn new() -> Self {
        Self {
            channel_capacity: DEFAULT_CHANNEL_CAPACITY,
        }
    }

    pub fn with_channel_capacity(mut self, capacity: usize) -> Self {
        self.channel_capacity = capacity;
        self
    }

    /// Run the DAG to completion. Spawns one blocking task per node.
    pub async fn run(&self, mut dag: ExecutionDag) -> Result<ExecutionResult> {
        dag.validate()
            .map_err(|e| StormFlowError::InternalError(e))?;

        let mut monitor = BackpressureMonitor::new();

        // Create channels for every edge.
        // Map: channel_id -> (sender, receiver)
        let mut channel_senders: HashMap<usize, ChannelSender> = HashMap::new();
        let mut channel_receivers: HashMap<usize, ChannelReceiver> = HashMap::new();

        for edge in &dag.edges {
            let (tx, rx) = bounded_channel(self.channel_capacity);
            monitor.register_channel(
                format!("ch_{}_to_{}", edge.from, edge.to),
                tx.metrics().clone(),
            );
            channel_senders.insert(edge.channel_id, tx);
            channel_receivers.insert(edge.channel_id, rx);
        }

        // Build per-node input/output maps.
        // node_id -> Vec<(input_index, channel_id)>  (for ordering multi-input)
        let mut node_input_channels: HashMap<usize, Vec<usize>> = HashMap::new();
        let mut node_output_channels: HashMap<usize, Vec<usize>> = HashMap::new();

        for edge in &dag.edges {
            node_output_channels
                .entry(edge.from)
                .or_default()
                .push(edge.channel_id);
            node_input_channels
                .entry(edge.to)
                .or_default()
                .push(edge.channel_id);
        }

        let total_nodes = dag.nodes.len();
        let mut handles = Vec::with_capacity(total_nodes);

        // Take ownership of nodes.
        let nodes = std::mem::take(&mut dag.nodes);

        for node in nodes {
            let output_senders: Vec<ChannelSender> = node_output_channels
                .get(&node.id)
                .map(|ids| {
                    ids.iter()
                        .map(|id| channel_senders.remove(id).unwrap())
                        .collect()
                })
                .unwrap_or_default();

            let input_receivers: Vec<ChannelReceiver> = node_input_channels
                .get(&node.id)
                .map(|ids| {
                    ids.iter()
                        .map(|id| channel_receivers.remove(id).unwrap())
                        .collect()
                })
                .unwrap_or_default();

            let node_name = node.name.clone();
            let node_state = Arc::new(Mutex::new(node.state));

            match node.kind {
                NodeKind::Source(source) => {
                    let state = node_state.clone();
                    let handle = tokio::task::spawn_blocking(move || {
                        *state.lock().unwrap() = DagNodeState::Running;
                        let result = run_source(source, output_senders);
                        *state.lock().unwrap() = if result.is_ok() {
                            DagNodeState::Finished
                        } else {
                            DagNodeState::Failed
                        };
                        result
                    });
                    handles.push((node_name, handle));
                }

                NodeKind::Operator(operator) => {
                    let state = node_state.clone();
                    let handle = tokio::task::spawn_blocking(move || {
                        *state.lock().unwrap() = DagNodeState::Running;
                        let result =
                            run_operator(operator, input_receivers, output_senders);
                        *state.lock().unwrap() = if result.is_ok() {
                            DagNodeState::Finished
                        } else {
                            DagNodeState::Failed
                        };
                        result
                    });
                    handles.push((node_name, handle));
                }

                NodeKind::Sink(sink) => {
                    let state = node_state.clone();
                    let handle = tokio::task::spawn_blocking(move || {
                        *state.lock().unwrap() = DagNodeState::Running;
                        let result = run_sink(sink, input_receivers);
                        *state.lock().unwrap() = if result.is_ok() {
                            DagNodeState::Finished
                        } else {
                            DagNodeState::Failed
                        };
                        result
                    });
                    handles.push((node_name, handle));
                }
            }
        }

        // Await all tasks.
        let mut total_events: u64 = 0;
        for (name, handle) in handles {
            match handle.await {
                Ok(Ok(count)) => {
                    total_events += count;
                }
                Ok(Err(e)) => {
                    return Err(StormFlowError::InternalError(format!(
                        "Node '{}' failed: {}",
                        name, e
                    )));
                }
                Err(e) => {
                    return Err(StormFlowError::InternalError(format!(
                        "Node '{}' panicked: {}",
                        name, e
                    )));
                }
            }
        }

        Ok(ExecutionResult {
            nodes_executed: total_nodes,
            events_processed: total_events,
        })
    }
}

impl Default for DagExecutor {
    fn default() -> Self {
        Self::new()
    }
}

/// Run a source node: pull events and fan them out to all output channels.
fn run_source(
    mut source: Box<dyn stormflow_core::source::Source>,
    outputs: Vec<ChannelSender>,
) -> Result<u64> {
    source.open()?;
    let mut count: u64 = 0;
    loop {
        match source.next()? {
            Some(event) => {
                count += 1;
                for (i, tx) in outputs.iter().enumerate() {
                    let evt = if i == outputs.len() - 1 {
                        event.clone()
                    } else {
                        event.clone()
                    };
                    tx.send(evt).map_err(|_| {
                        StormFlowError::InternalError("Output channel disconnected".into())
                    })?;
                }
            }
            None => break,
        }
    }
    source.close()?;
    // Drop outputs to signal end to downstream
    drop(outputs);
    Ok(count)
}

/// Run an operator node: read from inputs, process, send to outputs.
/// Handles single-input and multi-input (with barrier alignment) cases.
fn run_operator(
    mut operator: Box<dyn stormflow_core::operator::Operator>,
    inputs: Vec<ChannelReceiver>,
    outputs: Vec<ChannelSender>,
) -> Result<u64> {
    operator.open()?;
    let mut count: u64 = 0;

    if inputs.len() == 1 {
        // Single-input: simple loop
        let rx = &inputs[0];
        while let Ok(event) = rx.recv() {
            let is_checkpoint = event.is_checkpoint();
            let results = operator.process(event)?;
            count += 1;

            // For checkpoint events, if the operator returned a checkpoint,
            // forward it downstream (snapshot + forward pattern)
            for out_event in results {
                for tx in &outputs {
                    tx.send(out_event.clone()).map_err(|_| {
                        StormFlowError::InternalError("Output channel disconnected".into())
                    })?;
                }
            }

            let _ = is_checkpoint; // used for documentation clarity
        }
    } else {
        // Multi-input: use crossbeam Select with BarrierAligner
        let mut aligner = BarrierAligner::new(inputs.len());

        // Build a selector over all input receivers
        loop {
            let mut sel = crossbeam_channel::Select::new();
            for rx in &inputs {
                sel.recv(rx.inner());
            }

            let oper = sel.select();
            let input_idx = oper.index();
            let event = match oper.recv(inputs[input_idx].inner()) {
                Ok(event) => {
                    // Manually update metrics since we bypassed ChannelReceiver::recv
                    inputs[input_idx]
                        .metrics()
                        .events_received
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    event
                }
                Err(_) => {
                    // This input channel is closed. Check if all are closed.
                    let all_closed = inputs.iter().all(|rx| rx.inner().is_empty() && {
                        // Try recv to check if disconnected
                        matches!(
                            rx.inner().try_recv(),
                            Err(crossbeam_channel::TryRecvError::Disconnected)
                        )
                    });
                    if all_closed {
                        break;
                    }
                    continue;
                }
            };

            // Run through barrier aligner
            let aligned_events = aligner.process(input_idx, event);
            for aligned_event in aligned_events {
                let results = operator.process(aligned_event)?;
                count += 1;
                for out_event in results {
                    for tx in &outputs {
                        tx.send(out_event.clone()).map_err(|_| {
                            StormFlowError::InternalError(
                                "Output channel disconnected".into(),
                            )
                        })?;
                    }
                }
            }
        }
    }

    operator.close()?;
    drop(outputs);
    Ok(count)
}

/// Run a sink node: read from input channels and write events.
fn run_sink(
    mut sink: Box<dyn stormflow_core::sink::Sink>,
    inputs: Vec<ChannelReceiver>,
) -> Result<u64> {
    sink.open()?;
    let mut count: u64 = 0;

    if inputs.len() == 1 {
        let rx = &inputs[0];
        while let Ok(event) = rx.recv() {
            sink.write(event)?;
            count += 1;
        }
    } else {
        // Multi-input sink: select across all inputs
        loop {
            let mut sel = crossbeam_channel::Select::new();
            for rx in &inputs {
                sel.recv(rx.inner());
            }

            let oper = sel.select();
            let idx = oper.index();
            match oper.recv(inputs[idx].inner()) {
                Ok(event) => {
                    inputs[idx]
                        .metrics()
                        .events_received
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    sink.write(event)?;
                    count += 1;
                }
                Err(_) => {
                    let all_closed = inputs.iter().all(|rx| {
                        matches!(
                            rx.inner().try_recv(),
                            Err(crossbeam_channel::TryRecvError::Disconnected)
                        )
                    });
                    if all_closed {
                        break;
                    }
                    continue;
                }
            }
        }
    }

    sink.flush()?;
    sink.close()?;
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dag::ExecutionDag;
    use stormflow_core::event::{Row, StreamEvent};
    use stormflow_core::operator::{Operator, OperatorId};
    use stormflow_core::types::Value;
    use std::sync::atomic::{AtomicU64, Ordering};

    // -- Stubs ---------------------------------------------------------------

    struct VecSource {
        events: Vec<StreamEvent>,
        pos: usize,
    }
    impl VecSource {
        fn new(events: Vec<StreamEvent>) -> Self {
            Self { events, pos: 0 }
        }
    }
    impl stormflow_core::source::Source for VecSource {
        fn open(&mut self) -> Result<()> {
            Ok(())
        }
        fn next(&mut self) -> Result<Option<StreamEvent>> {
            if self.pos < self.events.len() {
                let e = self.events[self.pos].clone();
                self.pos += 1;
                Ok(Some(e))
            } else {
                Ok(None)
            }
        }
        fn close(&mut self) -> Result<()> {
            Ok(())
        }
    }

    struct PassthroughOperator(String);
    impl Operator for PassthroughOperator {
        fn id(&self) -> &OperatorId {
            &self.0
        }
        fn process(&mut self, event: StreamEvent) -> Result<Vec<StreamEvent>> {
            Ok(vec![event])
        }
    }

    struct DoubleOperator(String);
    impl Operator for DoubleOperator {
        fn id(&self) -> &OperatorId {
            &self.0
        }
        fn process(&mut self, event: StreamEvent) -> Result<Vec<StreamEvent>> {
            match &event {
                StreamEvent::Data { row, timestamp } => {
                    if let Some(Value::Int(v)) = row.get(0) {
                        Ok(vec![StreamEvent::data(
                            Row::new(vec![Value::Int(v * 2)]),
                            *timestamp,
                        )])
                    } else {
                        Ok(vec![event])
                    }
                }
                _ => Ok(vec![event]),
            }
        }
    }

    struct CollectorSink {
        collected: Arc<Mutex<Vec<StreamEvent>>>,
    }
    impl CollectorSink {
        fn new(collected: Arc<Mutex<Vec<StreamEvent>>>) -> Self {
            Self { collected }
        }
    }
    impl stormflow_core::sink::Sink for CollectorSink {
        fn open(&mut self) -> Result<()> {
            Ok(())
        }
        fn write(&mut self, event: StreamEvent) -> Result<()> {
            self.collected.lock().unwrap().push(event);
            Ok(())
        }
        fn close(&mut self) -> Result<()> {
            Ok(())
        }
    }

    struct CountingSink {
        count: Arc<AtomicU64>,
    }
    impl CountingSink {
        fn new(count: Arc<AtomicU64>) -> Self {
            Self { count }
        }
    }
    impl stormflow_core::sink::Sink for CountingSink {
        fn open(&mut self) -> Result<()> {
            Ok(())
        }
        fn write(&mut self, _event: StreamEvent) -> Result<()> {
            self.count.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
        fn close(&mut self) -> Result<()> {
            Ok(())
        }
    }

    fn data_event(val: i32, ts: i64) -> StreamEvent {
        StreamEvent::data(Row::new(vec![Value::Int(val)]), ts)
    }

    // -- Pipeline execution tests --------------------------------------------

    #[tokio::test]
    async fn test_execute_source_to_sink() {
        let collected = Arc::new(Mutex::new(Vec::new()));

        let mut dag = ExecutionDag::new();
        let src = dag.add_source(
            "src",
            Box::new(VecSource::new(vec![
                data_event(1, 100),
                data_event(2, 200),
                data_event(3, 300),
            ])),
        );
        let sink = dag.add_sink("sink", Box::new(CollectorSink::new(collected.clone())));
        dag.add_edge(src, sink);

        let executor = DagExecutor::new();
        let result = executor.run(dag).await.unwrap();

        assert_eq!(result.nodes_executed, 2);
        assert_eq!(collected.lock().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn test_execute_source_operator_sink() {
        let collected = Arc::new(Mutex::new(Vec::new()));

        let mut dag = ExecutionDag::new();
        let src = dag.add_source(
            "src",
            Box::new(VecSource::new(vec![data_event(5, 100)])),
        );
        let op = dag.add_operator("double", Box::new(DoubleOperator("d1".into())));
        let sink = dag.add_sink("sink", Box::new(CollectorSink::new(collected.clone())));
        dag.add_edge(src, op);
        dag.add_edge(op, sink);

        let executor = DagExecutor::new();
        executor.run(dag).await.unwrap();

        let events = collected.lock().unwrap();
        assert_eq!(events.len(), 1);
        if let StreamEvent::Data { row, .. } = &events[0] {
            assert_eq!(row.get(0).unwrap().clone(), Value::Int(10));
        } else {
            panic!("expected data event");
        }
    }

    #[tokio::test]
    async fn test_execute_multi_operator_pipeline() {
        let collected = Arc::new(Mutex::new(Vec::new()));

        let mut dag = ExecutionDag::new();
        let src = dag.add_source(
            "src",
            Box::new(VecSource::new(vec![data_event(3, 100)])),
        );
        let op1 = dag.add_operator("double1", Box::new(DoubleOperator("d1".into())));
        let op2 = dag.add_operator("double2", Box::new(DoubleOperator("d2".into())));
        let sink = dag.add_sink("sink", Box::new(CollectorSink::new(collected.clone())));
        dag.add_edge(src, op1);
        dag.add_edge(op1, op2);
        dag.add_edge(op2, sink);

        let executor = DagExecutor::new();
        executor.run(dag).await.unwrap();

        let events = collected.lock().unwrap();
        assert_eq!(events.len(), 1);
        // 3 * 2 * 2 = 12
        if let StreamEvent::Data { row, .. } = &events[0] {
            assert_eq!(row.get(0).unwrap().clone(), Value::Int(12));
        } else {
            panic!("expected data event");
        }
    }

    #[tokio::test]
    async fn test_execute_empty_source() {
        let collected = Arc::new(Mutex::new(Vec::new()));

        let mut dag = ExecutionDag::new();
        let src = dag.add_source("src", Box::new(VecSource::new(vec![])));
        let sink = dag.add_sink("sink", Box::new(CollectorSink::new(collected.clone())));
        dag.add_edge(src, sink);

        let executor = DagExecutor::new();
        let result = executor.run(dag).await.unwrap();

        assert_eq!(result.nodes_executed, 2);
        assert!(collected.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn test_execute_many_events() {
        let count = Arc::new(AtomicU64::new(0));
        let events: Vec<StreamEvent> = (0..100).map(|i| data_event(i, i as i64)).collect();

        let mut dag = ExecutionDag::new();
        let src = dag.add_source("src", Box::new(VecSource::new(events)));
        let sink = dag.add_sink("sink", Box::new(CountingSink::new(count.clone())));
        dag.add_edge(src, sink);

        let executor = DagExecutor::new();
        executor.run(dag).await.unwrap();

        assert_eq!(count.load(Ordering::Relaxed), 100);
    }

    #[tokio::test]
    async fn test_execute_watermark_passthrough() {
        let collected = Arc::new(Mutex::new(Vec::new()));

        let mut dag = ExecutionDag::new();
        let src = dag.add_source(
            "src",
            Box::new(VecSource::new(vec![
                data_event(1, 100),
                StreamEvent::watermark(500),
                data_event(2, 600),
            ])),
        );
        let op = dag.add_operator("pass", Box::new(PassthroughOperator("p1".into())));
        let sink = dag.add_sink("sink", Box::new(CollectorSink::new(collected.clone())));
        dag.add_edge(src, op);
        dag.add_edge(op, sink);

        let executor = DagExecutor::new();
        executor.run(dag).await.unwrap();

        let events = collected.lock().unwrap();
        assert_eq!(events.len(), 3);
        assert!(events[0].is_data());
        assert!(events[1].is_watermark());
        assert!(events[2].is_data());
    }

    #[tokio::test]
    async fn test_execute_preserves_event_order() {
        let collected = Arc::new(Mutex::new(Vec::new()));
        let events: Vec<StreamEvent> = (0..10).map(|i| data_event(i, i as i64)).collect();

        let mut dag = ExecutionDag::new();
        let src = dag.add_source("src", Box::new(VecSource::new(events)));
        let op = dag.add_operator("pass", Box::new(PassthroughOperator("p1".into())));
        let sink = dag.add_sink("sink", Box::new(CollectorSink::new(collected.clone())));
        dag.add_edge(src, op);
        dag.add_edge(op, sink);

        let executor = DagExecutor::new();
        executor.run(dag).await.unwrap();

        let events = collected.lock().unwrap();
        for (i, event) in events.iter().enumerate() {
            if let StreamEvent::Data { row, .. } = event {
                assert_eq!(row.get(0).unwrap().clone(), Value::Int(i as i32));
            }
        }
    }

    #[tokio::test]
    async fn test_execute_custom_channel_capacity() {
        let collected = Arc::new(Mutex::new(Vec::new()));

        let mut dag = ExecutionDag::new();
        let src = dag.add_source(
            "src",
            Box::new(VecSource::new(vec![data_event(1, 100)])),
        );
        let sink = dag.add_sink("sink", Box::new(CollectorSink::new(collected.clone())));
        dag.add_edge(src, sink);

        let executor = DagExecutor::new().with_channel_capacity(4);
        executor.run(dag).await.unwrap();

        assert_eq!(collected.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn test_execute_passthrough_operator() {
        let collected = Arc::new(Mutex::new(Vec::new()));

        let mut dag = ExecutionDag::new();
        let src = dag.add_source(
            "src",
            Box::new(VecSource::new(vec![
                data_event(10, 1),
                data_event(20, 2),
            ])),
        );
        let op = dag.add_operator("pass", Box::new(PassthroughOperator("p1".into())));
        let sink = dag.add_sink("sink", Box::new(CollectorSink::new(collected.clone())));
        dag.add_edge(src, op);
        dag.add_edge(op, sink);

        let executor = DagExecutor::new();
        executor.run(dag).await.unwrap();

        let events = collected.lock().unwrap();
        assert_eq!(events.len(), 2);
    }

    // -- Checkpoint tests ----------------------------------------------------

    #[tokio::test]
    async fn test_execute_checkpoint_forwarded() {
        let collected = Arc::new(Mutex::new(Vec::new()));

        let mut dag = ExecutionDag::new();
        let src = dag.add_source(
            "src",
            Box::new(VecSource::new(vec![
                data_event(1, 100),
                StreamEvent::checkpoint(1, 200),
                data_event(2, 300),
            ])),
        );
        let op = dag.add_operator("pass", Box::new(PassthroughOperator("p1".into())));
        let sink = dag.add_sink("sink", Box::new(CollectorSink::new(collected.clone())));
        dag.add_edge(src, op);
        dag.add_edge(op, sink);

        let executor = DagExecutor::new();
        executor.run(dag).await.unwrap();

        let events = collected.lock().unwrap();
        assert_eq!(events.len(), 3);
        assert!(events[0].is_data());
        assert!(events[1].is_checkpoint());
        assert!(events[2].is_data());

        if let StreamEvent::Checkpoint(barrier) = &events[1] {
            assert_eq!(barrier.checkpoint_id, 1);
        } else {
            panic!("expected checkpoint");
        }
    }

    #[tokio::test]
    async fn test_execute_multiple_checkpoints() {
        let collected = Arc::new(Mutex::new(Vec::new()));

        let mut dag = ExecutionDag::new();
        let src = dag.add_source(
            "src",
            Box::new(VecSource::new(vec![
                data_event(1, 100),
                StreamEvent::checkpoint(1, 200),
                data_event(2, 300),
                StreamEvent::checkpoint(2, 400),
                data_event(3, 500),
            ])),
        );
        let op = dag.add_operator("pass", Box::new(PassthroughOperator("p1".into())));
        let sink = dag.add_sink("sink", Box::new(CollectorSink::new(collected.clone())));
        dag.add_edge(src, op);
        dag.add_edge(op, sink);

        let executor = DagExecutor::new();
        executor.run(dag).await.unwrap();

        let events = collected.lock().unwrap();
        let checkpoints: Vec<_> = events.iter().filter(|e| e.is_checkpoint()).collect();
        assert_eq!(checkpoints.len(), 2);
    }

    #[tokio::test]
    async fn test_execute_checkpoint_through_chain() {
        let collected = Arc::new(Mutex::new(Vec::new()));

        let mut dag = ExecutionDag::new();
        let src = dag.add_source(
            "src",
            Box::new(VecSource::new(vec![
                StreamEvent::checkpoint(42, 1000),
            ])),
        );
        let op1 = dag.add_operator("op1", Box::new(PassthroughOperator("p1".into())));
        let op2 = dag.add_operator("op2", Box::new(PassthroughOperator("p2".into())));
        let sink = dag.add_sink("sink", Box::new(CollectorSink::new(collected.clone())));
        dag.add_edge(src, op1);
        dag.add_edge(op1, op2);
        dag.add_edge(op2, sink);

        let executor = DagExecutor::new();
        executor.run(dag).await.unwrap();

        let events = collected.lock().unwrap();
        assert_eq!(events.len(), 1);
        assert!(events[0].is_checkpoint());
        if let StreamEvent::Checkpoint(barrier) = &events[0] {
            assert_eq!(barrier.checkpoint_id, 42);
        }
    }

    #[tokio::test]
    async fn test_execute_checkpoint_preserves_data_around_it() {
        let collected = Arc::new(Mutex::new(Vec::new()));

        let mut dag = ExecutionDag::new();
        let src = dag.add_source(
            "src",
            Box::new(VecSource::new(vec![
                data_event(10, 100),
                data_event(20, 200),
                StreamEvent::checkpoint(1, 250),
                data_event(30, 300),
                data_event(40, 400),
            ])),
        );
        let op = dag.add_operator("double", Box::new(DoubleOperator("d1".into())));
        let sink = dag.add_sink("sink", Box::new(CollectorSink::new(collected.clone())));
        dag.add_edge(src, op);
        dag.add_edge(op, sink);

        let executor = DagExecutor::new();
        executor.run(dag).await.unwrap();

        let events = collected.lock().unwrap();
        assert_eq!(events.len(), 5);

        // Data before checkpoint should be doubled
        if let StreamEvent::Data { row, .. } = &events[0] {
            assert_eq!(row.get(0).unwrap().clone(), Value::Int(20));
        }
        if let StreamEvent::Data { row, .. } = &events[1] {
            assert_eq!(row.get(0).unwrap().clone(), Value::Int(40));
        }
        assert!(events[2].is_checkpoint());
        // Data after checkpoint should also be doubled
        if let StreamEvent::Data { row, .. } = &events[3] {
            assert_eq!(row.get(0).unwrap().clone(), Value::Int(60));
        }
        if let StreamEvent::Data { row, .. } = &events[4] {
            assert_eq!(row.get(0).unwrap().clone(), Value::Int(80));
        }
    }

    // -- Backpressure tests --------------------------------------------------

    #[tokio::test]
    async fn test_execute_with_small_channel_capacity() {
        // With capacity=1, we should see backpressure for many events
        let count = Arc::new(AtomicU64::new(0));
        let events: Vec<StreamEvent> = (0..50).map(|i| data_event(i, i as i64)).collect();

        let mut dag = ExecutionDag::new();
        let src = dag.add_source("src", Box::new(VecSource::new(events)));
        let sink = dag.add_sink("sink", Box::new(CountingSink::new(count.clone())));
        dag.add_edge(src, sink);

        let executor = DagExecutor::new().with_channel_capacity(1);
        executor.run(dag).await.unwrap();

        // All events should still be delivered despite backpressure
        assert_eq!(count.load(Ordering::Relaxed), 50);
    }

    #[tokio::test]
    async fn test_execute_backpressure_does_not_lose_events() {
        let collected = Arc::new(Mutex::new(Vec::new()));
        let events: Vec<StreamEvent> = (0..20).map(|i| data_event(i, i as i64)).collect();

        let mut dag = ExecutionDag::new();
        let src = dag.add_source("src", Box::new(VecSource::new(events)));
        let op = dag.add_operator("pass", Box::new(PassthroughOperator("p1".into())));
        let sink = dag.add_sink("sink", Box::new(CollectorSink::new(collected.clone())));
        dag.add_edge(src, op);
        dag.add_edge(op, sink);

        let executor = DagExecutor::new().with_channel_capacity(2);
        executor.run(dag).await.unwrap();

        let events = collected.lock().unwrap();
        assert_eq!(events.len(), 20);
    }

    #[tokio::test]
    async fn test_execute_backpressure_with_slow_operator() {
        // Operator that adds a small delay to simulate slow processing
        struct SlowOperator(String);
        impl Operator for SlowOperator {
            fn id(&self) -> &OperatorId {
                &self.0
            }
            fn process(&mut self, event: StreamEvent) -> Result<Vec<StreamEvent>> {
                std::thread::sleep(std::time::Duration::from_millis(1));
                Ok(vec![event])
            }
        }

        let count = Arc::new(AtomicU64::new(0));
        let events: Vec<StreamEvent> = (0..10).map(|i| data_event(i, i as i64)).collect();

        let mut dag = ExecutionDag::new();
        let src = dag.add_source("src", Box::new(VecSource::new(events)));
        let op = dag.add_operator("slow", Box::new(SlowOperator("s1".into())));
        let sink = dag.add_sink("sink", Box::new(CountingSink::new(count.clone())));
        dag.add_edge(src, op);
        dag.add_edge(op, sink);

        let executor = DagExecutor::new().with_channel_capacity(2);
        executor.run(dag).await.unwrap();

        assert_eq!(count.load(Ordering::Relaxed), 10);
    }
}
