use stormflow_core::operator::Operator;
use stormflow_core::sink::Sink;
use stormflow_core::source::Source;

/// Execution state of a DAG node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DagNodeState {
    Created,
    Running,
    Finished,
    Failed,
}

/// The kind of processing element held by a DAG node.
pub enum NodeKind {
    Source(Box<dyn Source>),
    Operator(Box<dyn Operator>),
    Sink(Box<dyn Sink>),
}

/// A node in the execution DAG.
pub struct DagNode {
    pub id: usize,
    pub kind: NodeKind,
    pub state: DagNodeState,
    pub name: String,
}

/// A directed edge in the execution DAG, representing a channel between two nodes.
#[derive(Debug, Clone)]
pub struct DagEdge {
    pub from: usize,
    pub to: usize,
    pub channel_id: usize,
}

/// The physical execution DAG built from a logical plan.
pub struct ExecutionDag {
    pub nodes: Vec<DagNode>,
    pub edges: Vec<DagEdge>,
    pub source_indices: Vec<usize>,
    pub sink_indices: Vec<usize>,
    next_channel_id: usize,
}

impl ExecutionDag {
    pub fn new() -> Self {
        Self {
            nodes: Vec::new(),
            edges: Vec::new(),
            source_indices: Vec::new(),
            sink_indices: Vec::new(),
            next_channel_id: 0,
        }
    }

    /// Add a source node. Returns its node id.
    pub fn add_source(&mut self, name: impl Into<String>, source: Box<dyn Source>) -> usize {
        let id = self.nodes.len();
        self.nodes.push(DagNode {
            id,
            kind: NodeKind::Source(source),
            state: DagNodeState::Created,
            name: name.into(),
        });
        self.source_indices.push(id);
        id
    }

    /// Add an operator node. Returns its node id.
    pub fn add_operator(&mut self, name: impl Into<String>, operator: Box<dyn Operator>) -> usize {
        let id = self.nodes.len();
        self.nodes.push(DagNode {
            id,
            kind: NodeKind::Operator(operator),
            state: DagNodeState::Created,
            name: name.into(),
        });
        id
    }

    /// Add a sink node. Returns its node id.
    pub fn add_sink(&mut self, name: impl Into<String>, sink: Box<dyn Sink>) -> usize {
        let id = self.nodes.len();
        self.nodes.push(DagNode {
            id,
            kind: NodeKind::Sink(sink),
            state: DagNodeState::Created,
            name: name.into(),
        });
        self.sink_indices.push(id);
        id
    }

    /// Wire an edge from node `from` to node `to`. Returns the channel id.
    pub fn add_edge(&mut self, from: usize, to: usize) -> usize {
        let channel_id = self.next_channel_id;
        self.next_channel_id += 1;
        self.edges.push(DagEdge {
            from,
            to,
            channel_id,
        });
        channel_id
    }

    pub fn node_count(&self) -> usize {
        self.nodes.len()
    }

    pub fn edge_count(&self) -> usize {
        self.edges.len()
    }

    /// Edges whose target is `node_id`.
    pub fn inputs_for(&self, node_id: usize) -> Vec<&DagEdge> {
        self.edges.iter().filter(|e| e.to == node_id).collect()
    }

    /// Edges whose source is `node_id`.
    pub fn outputs_for(&self, node_id: usize) -> Vec<&DagEdge> {
        self.edges.iter().filter(|e| e.from == node_id).collect()
    }

    /// Validate structural invariants.
    pub fn validate(&self) -> Result<(), String> {
        for edge in &self.edges {
            if edge.from >= self.nodes.len() {
                return Err(format!(
                    "Edge references invalid source node {}",
                    edge.from
                ));
            }
            if edge.to >= self.nodes.len() {
                return Err(format!(
                    "Edge references invalid target node {}",
                    edge.to
                ));
            }
        }

        // Sources must have no input edges
        for &src_idx in &self.source_indices {
            if !self.inputs_for(src_idx).is_empty() {
                return Err(format!("Source node {} has input edges", src_idx));
            }
        }

        // Sinks must have no output edges
        for &sink_idx in &self.sink_indices {
            if !self.outputs_for(sink_idx).is_empty() {
                return Err(format!("Sink node {} has output edges", sink_idx));
            }
        }

        Ok(())
    }
}

impl Default for ExecutionDag {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use stormflow_core::error::Result;
    use stormflow_core::event::StreamEvent;
    use stormflow_core::operator::OperatorId;

    // -- Stub implementations for testing ------------------------------------

    struct StubSource;
    impl Source for StubSource {
        fn open(&mut self) -> Result<()> {
            Ok(())
        }
        fn next(&mut self) -> Result<Option<StreamEvent>> {
            Ok(None)
        }
        fn close(&mut self) -> Result<()> {
            Ok(())
        }
    }

    struct StubOperator(String);
    impl Operator for StubOperator {
        fn id(&self) -> &OperatorId {
            &self.0
        }
        fn process(&mut self, event: StreamEvent) -> Result<Vec<StreamEvent>> {
            Ok(vec![event])
        }
    }

    struct StubSink;
    impl Sink for StubSink {
        fn open(&mut self) -> Result<()> {
            Ok(())
        }
        fn write(&mut self, _event: StreamEvent) -> Result<()> {
            Ok(())
        }
        fn close(&mut self) -> Result<()> {
            Ok(())
        }
    }

    // -- Tests ---------------------------------------------------------------

    #[test]
    fn test_dag_empty() {
        let dag = ExecutionDag::new();
        assert_eq!(dag.node_count(), 0);
        assert_eq!(dag.edge_count(), 0);
        assert!(dag.validate().is_ok());
    }

    #[test]
    fn test_dag_add_source() {
        let mut dag = ExecutionDag::new();
        let id = dag.add_source("src", Box::new(StubSource));
        assert_eq!(id, 0);
        assert_eq!(dag.node_count(), 1);
        assert_eq!(dag.source_indices, vec![0]);
    }

    #[test]
    fn test_dag_add_operator() {
        let mut dag = ExecutionDag::new();
        let id = dag.add_operator("op", Box::new(StubOperator("op1".into())));
        assert_eq!(id, 0);
        assert_eq!(dag.node_count(), 1);
        assert!(dag.source_indices.is_empty());
        assert!(dag.sink_indices.is_empty());
    }

    #[test]
    fn test_dag_add_sink() {
        let mut dag = ExecutionDag::new();
        let id = dag.add_sink("sink", Box::new(StubSink));
        assert_eq!(id, 0);
        assert_eq!(dag.sink_indices, vec![0]);
    }

    #[test]
    fn test_dag_add_edge() {
        let mut dag = ExecutionDag::new();
        let src = dag.add_source("src", Box::new(StubSource));
        let sink = dag.add_sink("sink", Box::new(StubSink));
        let ch = dag.add_edge(src, sink);
        assert_eq!(ch, 0);
        assert_eq!(dag.edge_count(), 1);
    }

    #[test]
    fn test_dag_linear_pipeline() {
        let mut dag = ExecutionDag::new();
        let src = dag.add_source("src", Box::new(StubSource));
        let op = dag.add_operator("filter", Box::new(StubOperator("f1".into())));
        let sink = dag.add_sink("sink", Box::new(StubSink));
        dag.add_edge(src, op);
        dag.add_edge(op, sink);

        assert_eq!(dag.node_count(), 3);
        assert_eq!(dag.edge_count(), 2);
        assert!(dag.validate().is_ok());
    }

    #[test]
    fn test_dag_inputs_for() {
        let mut dag = ExecutionDag::new();
        let src = dag.add_source("src", Box::new(StubSource));
        let op = dag.add_operator("op", Box::new(StubOperator("o1".into())));
        dag.add_edge(src, op);

        let inputs = dag.inputs_for(op);
        assert_eq!(inputs.len(), 1);
        assert_eq!(inputs[0].from, src);
    }

    #[test]
    fn test_dag_outputs_for() {
        let mut dag = ExecutionDag::new();
        let src = dag.add_source("src", Box::new(StubSource));
        let op = dag.add_operator("op", Box::new(StubOperator("o1".into())));
        dag.add_edge(src, op);

        let outputs = dag.outputs_for(src);
        assert_eq!(outputs.len(), 1);
        assert_eq!(outputs[0].to, op);
    }

    #[test]
    fn test_dag_multi_input() {
        let mut dag = ExecutionDag::new();
        let src1 = dag.add_source("src1", Box::new(StubSource));
        let src2 = dag.add_source("src2", Box::new(StubSource));
        let op = dag.add_operator("union", Box::new(StubOperator("u1".into())));
        let sink = dag.add_sink("sink", Box::new(StubSink));
        dag.add_edge(src1, op);
        dag.add_edge(src2, op);
        dag.add_edge(op, sink);

        assert_eq!(dag.inputs_for(op).len(), 2);
        assert!(dag.validate().is_ok());
    }

    #[test]
    fn test_dag_validate_source_with_input_fails() {
        let mut dag = ExecutionDag::new();
        let src = dag.add_source("src", Box::new(StubSource));
        let op = dag.add_operator("op", Box::new(StubOperator("o1".into())));
        // Erroneously wire an edge into the source
        dag.add_edge(op, src);

        assert!(dag.validate().is_err());
    }

    #[test]
    fn test_dag_validate_sink_with_output_fails() {
        let mut dag = ExecutionDag::new();
        let sink = dag.add_sink("sink", Box::new(StubSink));
        let op = dag.add_operator("op", Box::new(StubOperator("o1".into())));
        // Erroneously wire an edge out of the sink
        dag.add_edge(sink, op);

        assert!(dag.validate().is_err());
    }

    #[test]
    fn test_dag_channel_ids_increment() {
        let mut dag = ExecutionDag::new();
        let s = dag.add_source("s", Box::new(StubSource));
        let o1 = dag.add_operator("o1", Box::new(StubOperator("a".into())));
        let o2 = dag.add_operator("o2", Box::new(StubOperator("b".into())));
        let ch0 = dag.add_edge(s, o1);
        let ch1 = dag.add_edge(o1, o2);
        assert_eq!(ch0, 0);
        assert_eq!(ch1, 1);
    }

    #[test]
    fn test_dag_node_state_initial() {
        let mut dag = ExecutionDag::new();
        dag.add_source("src", Box::new(StubSource));
        assert_eq!(dag.nodes[0].state, DagNodeState::Created);
    }

    #[test]
    fn test_dag_node_name() {
        let mut dag = ExecutionDag::new();
        dag.add_source("my_source", Box::new(StubSource));
        assert_eq!(dag.nodes[0].name, "my_source");
    }
}
