use meridian_types::{
    BudgetEnvelope, BudgetUsage, CasHash, EdgeCondition, NodeId, NodeKind, TimestampMs, TurnId,
    WorkerState,
};
use serde::{Deserialize, Serialize};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, VecDeque};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskNodeRecord {
    pub node_id: NodeId,
    pub turn_id: TurnId,
    pub parent_node_id: Option<NodeId>,
    pub depth: u8,
    pub priority: u8,
    pub group_id: Option<String>,
    pub node_kind: NodeKind,
    pub state: WorkerState,
    /// Preserves the pre-reap terminal outcome (`Succeeded`, `Failed`, `TimedOut`, `Cancelled`, `Skipped`)
    /// so outgoing join conditions (`OnSuccess`, `OnFailure`, `OnAny`, `Quorum`) stay exact after `Reaped`.
    pub outcome_state: Option<WorkerState>,
    pub speculative: bool,
    pub promoted: bool,
    pub require_verification: bool,
    pub revision_count: u8,
    pub budget_lease: BudgetEnvelope,
    pub budget_spent: BudgetUsage,
    pub lease_carved: bool,
    pub worker_epoch: Option<String>,
    pub worker_pgid: Option<i64>,
    pub output_cas_hash: Option<CasHash>,
    pub output_preview: Option<String>,
    pub error_text: Option<String>,
    pub steering_directives: Vec<String>,
    pub updated_at_ms: TimestampMs,
}

impl TaskNodeRecord {
    pub fn effective_outcome(&self) -> WorkerState {
        if self.state == WorkerState::Reaped {
            self.outcome_state.unwrap_or(WorkerState::Reaped)
        } else {
            self.state
        }
    }

    pub fn is_active_execution(&self) -> bool {
        matches!(
            self.state,
            WorkerState::Provisioning | WorkerState::Running | WorkerState::Verifying
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskEdgeRecord {
    pub turn_id: TurnId,
    pub from_node_id: NodeId,
    pub to_node_id: NodeId,
    pub condition: EdgeCondition,
    pub satisfied: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadinessStatus {
    Ready,
    Waiting,
    Unsatisfiable,
}

/// Incremental reachability check: returns true if `target` is reachable from `start`
/// via existing directed edges. Adding edge `(u -> v)` creates a cycle iff `u == v || can_reach(v, u)`.
pub fn can_reach(
    edges: &BTreeMap<(NodeId, NodeId), TaskEdgeRecord>,
    turn_id: TurnId,
    start: NodeId,
    target: NodeId,
) -> bool {
    if start == target {
        return true;
    }
    let mut visited = BTreeSet::new();
    let mut queue = VecDeque::new();
    visited.insert(start);
    queue.push_back(start);

    while let Some(cur) = queue.pop_front() {
        for edge in edges.values() {
            if edge.turn_id != turn_id || edge.from_node_id != cur {
                continue;
            }
            if edge.to_node_id == target {
                return true;
            }
            if visited.insert(edge.to_node_id) {
                queue.push_back(edge.to_node_id);
            }
        }
    }
    false
}

/// Verifies strict global acyclicity of all Work Graph edges using Kahn's topological sort
/// (continuous invariant oracle `INV-5`).
pub fn is_graph_acyclic(
    nodes: &BTreeMap<NodeId, TaskNodeRecord>,
    edges: &BTreeMap<(NodeId, NodeId), TaskEdgeRecord>,
) -> bool {
    let mut in_deg: BTreeMap<NodeId, usize> = nodes.keys().map(|&id| (id, 0)).collect();
    let mut adj: BTreeMap<NodeId, Vec<NodeId>> = BTreeMap::new();

    for edge in edges.values() {
        if edge.from_node_id == edge.to_node_id {
            return false;
        }
        adj.entry(edge.from_node_id)
            .or_default()
            .push(edge.to_node_id);
        *in_deg.entry(edge.to_node_id).or_insert(0) += 1;
        in_deg.entry(edge.from_node_id).or_insert(0);
    }

    let mut queue: VecDeque<NodeId> = in_deg
        .iter()
        .filter_map(|(&id, &deg)| if deg == 0 { Some(id) } else { None })
        .collect();

    let mut visited = 0usize;
    while let Some(u) = queue.pop_front() {
        visited += 1;
        if let Some(neighbors) = adj.get(&u) {
            for &v in neighbors {
                if let Some(d) = in_deg.get_mut(&v) {
                    *d -= 1;
                    if *d == 0 {
                        queue.push_back(v);
                    }
                }
            }
        }
    }

    visited == in_deg.len()
}

/// Evaluates whether a single non-quorum incoming edge is satisfied or permanently unsatisfiable
/// given the source node's current state.
pub fn evaluate_single_edge(
    condition: &EdgeCondition,
    source_outcome: WorkerState,
) -> ReadinessStatus {
    if !source_outcome.is_finished_outcome() {
        return ReadinessStatus::Waiting;
    }
    match condition {
        EdgeCondition::OnSuccess => {
            if source_outcome == WorkerState::Succeeded {
                ReadinessStatus::Ready
            } else {
                ReadinessStatus::Unsatisfiable
            }
        }
        EdgeCondition::OnFailure => {
            if matches!(source_outcome, WorkerState::Failed | WorkerState::TimedOut) {
                ReadinessStatus::Ready
            } else {
                ReadinessStatus::Unsatisfiable
            }
        }
        EdgeCondition::OnAny => ReadinessStatus::Ready,
        EdgeCondition::Quorum { .. } => {
            if source_outcome == WorkerState::Succeeded {
                ReadinessStatus::Ready
            } else {
                ReadinessStatus::Unsatisfiable
            }
        }
    }
}

/// Evaluates exact join semantics for a `Pending` node across all its incoming edges,
/// supporting `OnSuccess`, `OnFailure`, `OnAny`, and `Quorum { group_id, min_succeeded }`.
pub fn evaluate_node_readiness(
    node_id: NodeId,
    nodes: &BTreeMap<NodeId, TaskNodeRecord>,
    edges: &BTreeMap<(NodeId, NodeId), TaskEdgeRecord>,
) -> ReadinessStatus {
    let incoming: Vec<&TaskEdgeRecord> =
        edges.values().filter(|e| e.to_node_id == node_id).collect();

    if incoming.is_empty() {
        return ReadinessStatus::Ready;
    }

    // Group quorum edges by group_id, and check non-quorum edges individually.
    let mut quorum_groups: BTreeMap<&str, (u16, usize, usize)> = BTreeMap::new(); // (min, succeeded, still_possible)
    let mut any_waiting = false;

    for edge in incoming {
        let Some(src) = nodes.get(&edge.from_node_id) else {
            return ReadinessStatus::Unsatisfiable;
        };
        let outcome = src.effective_outcome();

        match &edge.condition {
            EdgeCondition::Quorum {
                group_id,
                min_succeeded,
            } => {
                let entry =
                    quorum_groups
                        .entry(group_id.as_str())
                        .or_insert((*min_succeeded, 0, 0));
                entry.0 = entry.0.max(*min_succeeded);
                if outcome == WorkerState::Succeeded {
                    entry.1 += 1;
                } else if !outcome.is_finished_outcome() {
                    entry.2 += 1;
                }
            }
            other => match evaluate_single_edge(other, outcome) {
                ReadinessStatus::Ready => {}
                ReadinessStatus::Waiting => any_waiting = true,
                ReadinessStatus::Unsatisfiable => return ReadinessStatus::Unsatisfiable,
            },
        }
    }

    for (_group, (min_needed, succeeded, still_possible)) in quorum_groups {
        let min_usize = min_needed as usize;
        if succeeded >= min_usize {
            continue;
        }
        if succeeded + still_possible < min_usize {
            return ReadinessStatus::Unsatisfiable;
        }
        any_waiting = true;
    }

    if any_waiting {
        ReadinessStatus::Waiting
    } else {
        ReadinessStatus::Ready
    }
}

/// Computes longest downstream path length (critical path) for every node in `turn_id`
/// for deterministic priority ready-queue tie-breaking (docs/DESIGN.md §5.2).
pub fn critical_path_lengths(
    turn_id: TurnId,
    nodes: &BTreeMap<NodeId, TaskNodeRecord>,
    edges: &BTreeMap<(NodeId, NodeId), TaskEdgeRecord>,
) -> BTreeMap<NodeId, u32> {
    let mut memo: BTreeMap<NodeId, u32> = BTreeMap::new();
    let mut visiting: BTreeSet<NodeId> = BTreeSet::new();

    fn dfs(
        u: NodeId,
        turn_id: TurnId,
        edges: &BTreeMap<(NodeId, NodeId), TaskEdgeRecord>,
        memo: &mut BTreeMap<NodeId, u32>,
        visiting: &mut BTreeSet<NodeId>,
    ) -> u32 {
        if let Some(&v) = memo.get(&u) {
            return v;
        }
        if !visiting.insert(u) {
            return 0;
        }
        let mut best = 1u32;
        for edge in edges.values() {
            if edge.turn_id == turn_id && edge.from_node_id == u {
                let child_len = dfs(edge.to_node_id, turn_id, edges, memo, visiting);
                best = best.max(1 + child_len);
            }
        }
        visiting.remove(&u);
        memo.insert(u, best);
        best
    }

    for node in nodes.values().filter(|n| n.turn_id == turn_id) {
        dfs(node.node_id, turn_id, edges, &mut memo, &mut visiting);
    }
    memo
}

/// Selects the highest-priority `Ready` nodes up to available concurrency slots using a deterministic
/// `BinaryHeap<(priority, critical_path_len, Reverse(node_id))>` (docs/DESIGN.md §5.2).
pub fn select_ready_nodes_to_dispatch(
    turn_id: TurnId,
    nodes: &BTreeMap<NodeId, TaskNodeRecord>,
    edges: &BTreeMap<(NodeId, NodeId), TaskEdgeRecord>,
    max_concurrent: usize,
) -> Vec<NodeId> {
    let active_count = nodes
        .values()
        .filter(|n| n.turn_id == turn_id && n.is_active_execution())
        .count();
    let available = max_concurrent.saturating_sub(active_count);
    if available == 0 {
        return Vec::new();
    }

    let cpath = critical_path_lengths(turn_id, nodes, edges);
    let mut heap: BinaryHeap<(u8, u32, Reverse<NodeId>)> = BinaryHeap::new();

    for node in nodes.values() {
        if node.turn_id == turn_id && node.state == WorkerState::Ready {
            let eff_prio = if node.speculative {
                node.priority.saturating_sub(10)
            } else {
                node.priority
            };
            let cp = *cpath.get(&node.node_id).unwrap_or(&1);
            heap.push((eff_prio, cp, Reverse(node.node_id)));
        }
    }

    let mut selected = Vec::with_capacity(available);
    while selected.len() < available {
        if let Some((_, _, Reverse(nid))) = heap.pop() {
            selected.push(nid);
        } else {
            break;
        }
    }
    selected
}

/// Collects `root` plus all recursive descendant nodes (via `parent_node_id`) for structured-concurrency
/// subtree cancellation.
pub fn collect_subtree_nodes(
    root: NodeId,
    nodes: &BTreeMap<NodeId, TaskNodeRecord>,
) -> Vec<NodeId> {
    let mut out = Vec::new();
    let mut visited = BTreeSet::new();
    let mut queue = VecDeque::new();
    visited.insert(root);
    queue.push_back(root);

    while let Some(cur) = queue.pop_front() {
        out.push(cur);
        for node in nodes.values() {
            if node.parent_node_id == Some(cur) && visited.insert(node.node_id) {
                queue.push_back(node.node_id);
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use meridian_types::ModelTier;

    fn mk_node(turn_id: TurnId, id_lo: u128, state: WorkerState, prio: u8) -> TaskNodeRecord {
        TaskNodeRecord {
            node_id: NodeId::from_parts(1_000, id_lo),
            turn_id,
            parent_node_id: None,
            depth: 1,
            priority: prio,
            group_id: None,
            node_kind: NodeKind::LlmStep {
                tier: ModelTier::T1Balanced,
                prompt: "step".into(),
                model_family: None,
            },
            state,
            outcome_state: if state.is_finished_outcome() {
                Some(state)
            } else {
                None
            },
            speculative: false,
            promoted: false,
            require_verification: false,
            revision_count: 0,
            budget_lease: BudgetEnvelope::default(),
            budget_spent: BudgetUsage::default(),
            lease_carved: false,
            worker_epoch: None,
            worker_pgid: None,
            output_cas_hash: None,
            output_preview: None,
            error_text: None,
            steering_directives: Vec::new(),
            updated_at_ms: 1_000,
        }
    }

    #[test]
    fn detects_cycles_and_evaluates_quorum_and_priority_queue() {
        let tid = TurnId::from_parts(1_000, 1);
        let a = mk_node(tid, 1, WorkerState::Succeeded, 100);
        let b = mk_node(tid, 2, WorkerState::Failed, 100);
        let c = mk_node(tid, 3, WorkerState::Succeeded, 100);
        let join = mk_node(tid, 4, WorkerState::Pending, 120);

        let mut nodes = BTreeMap::new();
        for n in [&a, &b, &c, &join] {
            nodes.insert(n.node_id, n.clone());
        }
        let mut edges = BTreeMap::new();
        for src in [a.node_id, b.node_id, c.node_id] {
            edges.insert(
                (src, join.node_id),
                TaskEdgeRecord {
                    turn_id: tid,
                    from_node_id: src,
                    to_node_id: join.node_id,
                    condition: EdgeCondition::Quorum {
                        group_id: "fanout".into(),
                        min_succeeded: 2,
                    },
                    satisfied: false,
                },
            );
        }

        // Cycle check: join -> a would form a cycle!
        assert!(can_reach(&edges, tid, a.node_id, join.node_id));
        assert!(!can_reach(&edges, tid, join.node_id, a.node_id));
        assert!(is_graph_acyclic(&nodes, &edges));

        // 2 of 3 succeeded -> Quorum(2) is Ready!
        assert_eq!(
            evaluate_node_readiness(join.node_id, &nodes, &edges),
            ReadinessStatus::Ready
        );

        // If c also failed -> 1 of 3 succeeded, 0 remaining -> Unsatisfiable!
        nodes.get_mut(&c.node_id).unwrap().state = WorkerState::Failed;
        nodes.get_mut(&c.node_id).unwrap().outcome_state = Some(WorkerState::Failed);
        assert_eq!(
            evaluate_node_readiness(join.node_id, &nodes, &edges),
            ReadinessStatus::Unsatisfiable
        );
    }
}
