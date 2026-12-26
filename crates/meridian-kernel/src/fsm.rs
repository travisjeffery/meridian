use meridian_types::{
    ApprovalState, CallId, NodeId, OutboxIntentId, OutboxState, ToolState, TurnId, TurnState,
    WorkerState,
};
use std::marker::PhantomData;
use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum FsmError {
    #[error("illegal turn state transition from {from:?} to {to:?}")]
    IllegalTurnTransition { from: TurnState, to: TurnState },
    #[error("illegal tool call state transition from {from:?} to {to:?}")]
    IllegalToolTransition { from: ToolState, to: ToolState },
    #[error("illegal approval state transition from {from:?} to {to:?}")]
    IllegalApprovalTransition {
        from: ApprovalState,
        to: ApprovalState,
    },
    #[error("illegal outbox state transition from {from:?} to {to:?}")]
    IllegalOutboxTransition { from: OutboxState, to: OutboxState },
    #[error("illegal worker state transition from {from:?} to {to:?}")]
    IllegalWorkerTransition { from: WorkerState, to: WorkerState },
}

// ============================================================================
// Compile-time Typestate Turn FSM (docs/DESIGN.md §6.1)
// ============================================================================

pub mod turn_states {
    #[derive(Debug, Clone, Copy)]
    pub struct Queued;
    #[derive(Debug, Clone, Copy)]
    pub struct Planning;
    #[derive(Debug, Clone, Copy)]
    pub struct Running;
    #[derive(Debug, Clone, Copy)]
    pub struct Steering;
    #[derive(Debug, Clone, Copy)]
    pub struct WaitingWorkers;
    #[derive(Debug, Clone, Copy)]
    pub struct WaitingApproval;
    #[derive(Debug, Clone, Copy)]
    pub struct Verifying;
    #[derive(Debug, Clone, Copy)]
    pub struct Completed;
    #[derive(Debug, Clone, Copy)]
    pub struct Interrupted;
    #[derive(Debug, Clone, Copy)]
    pub struct BudgetExhausted;
    #[derive(Debug, Clone, Copy)]
    pub struct Failed;
}

/// Compile-time typestate handle proving valid Turn FSM transitions.
#[derive(Debug, Clone)]
pub struct TurnFsm<S> {
    pub turn_id: TurnId,
    _state: PhantomData<S>,
}

impl TurnFsm<turn_states::Queued> {
    pub fn new(turn_id: TurnId) -> Self {
        Self {
            turn_id,
            _state: PhantomData,
        }
    }

    pub fn dispatch(self) -> TurnFsm<turn_states::Planning> {
        TurnFsm {
            turn_id: self.turn_id,
            _state: PhantomData,
        }
    }

    pub fn interrupt(self) -> TurnFsm<turn_states::Interrupted> {
        TurnFsm {
            turn_id: self.turn_id,
            _state: PhantomData,
        }
    }
}

impl TurnFsm<turn_states::Planning> {
    pub fn plan_ready(self) -> TurnFsm<turn_states::Running> {
        TurnFsm {
            turn_id: self.turn_id,
            _state: PhantomData,
        }
    }

    pub fn fail(self) -> TurnFsm<turn_states::Failed> {
        TurnFsm {
            turn_id: self.turn_id,
            _state: PhantomData,
        }
    }

    pub fn interrupt(self) -> TurnFsm<turn_states::Interrupted> {
        TurnFsm {
            turn_id: self.turn_id,
            _state: PhantomData,
        }
    }
}

impl TurnFsm<turn_states::Running> {
    pub fn steer_soft(self) -> TurnFsm<turn_states::Steering> {
        TurnFsm {
            turn_id: self.turn_id,
            _state: PhantomData,
        }
    }

    pub fn spawn_workers(self) -> TurnFsm<turn_states::WaitingWorkers> {
        TurnFsm {
            turn_id: self.turn_id,
            _state: PhantomData,
        }
    }

    pub fn stage_approval(self) -> TurnFsm<turn_states::WaitingApproval> {
        TurnFsm {
            turn_id: self.turn_id,
            _state: PhantomData,
        }
    }

    pub fn verify(self) -> TurnFsm<turn_states::Verifying> {
        TurnFsm {
            turn_id: self.turn_id,
            _state: PhantomData,
        }
    }

    pub fn complete(self) -> TurnFsm<turn_states::Completed> {
        TurnFsm {
            turn_id: self.turn_id,
            _state: PhantomData,
        }
    }

    pub fn interrupt(self) -> TurnFsm<turn_states::Interrupted> {
        TurnFsm {
            turn_id: self.turn_id,
            _state: PhantomData,
        }
    }

    pub fn exhaust_budget(self) -> TurnFsm<turn_states::BudgetExhausted> {
        TurnFsm {
            turn_id: self.turn_id,
            _state: PhantomData,
        }
    }

    pub fn fail(self) -> TurnFsm<turn_states::Failed> {
        TurnFsm {
            turn_id: self.turn_id,
            _state: PhantomData,
        }
    }
}

impl TurnFsm<turn_states::Steering> {
    pub fn incorporate_steer(self) -> TurnFsm<turn_states::Running> {
        TurnFsm {
            turn_id: self.turn_id,
            _state: PhantomData,
        }
    }

    pub fn interrupt(self) -> TurnFsm<turn_states::Interrupted> {
        TurnFsm {
            turn_id: self.turn_id,
            _state: PhantomData,
        }
    }
}

impl TurnFsm<turn_states::WaitingWorkers> {
    pub fn workers_done(self) -> TurnFsm<turn_states::Running> {
        TurnFsm {
            turn_id: self.turn_id,
            _state: PhantomData,
        }
    }

    pub fn steer_soft(self) -> TurnFsm<turn_states::Steering> {
        TurnFsm {
            turn_id: self.turn_id,
            _state: PhantomData,
        }
    }

    pub fn interrupt(self) -> TurnFsm<turn_states::Interrupted> {
        TurnFsm {
            turn_id: self.turn_id,
            _state: PhantomData,
        }
    }
}

impl TurnFsm<turn_states::WaitingApproval> {
    pub fn resume(self) -> TurnFsm<turn_states::Running> {
        TurnFsm {
            turn_id: self.turn_id,
            _state: PhantomData,
        }
    }

    pub fn interrupt(self) -> TurnFsm<turn_states::Interrupted> {
        TurnFsm {
            turn_id: self.turn_id,
            _state: PhantomData,
        }
    }
}

impl TurnFsm<turn_states::Verifying> {
    pub fn pass(self) -> TurnFsm<turn_states::Completed> {
        TurnFsm {
            turn_id: self.turn_id,
            _state: PhantomData,
        }
    }

    pub fn revise(self) -> TurnFsm<turn_states::Running> {
        TurnFsm {
            turn_id: self.turn_id,
            _state: PhantomData,
        }
    }

    pub fn escalate(self) -> TurnFsm<turn_states::WaitingApproval> {
        TurnFsm {
            turn_id: self.turn_id,
            _state: PhantomData,
        }
    }
}

/// Runtime algebraic transition guard mirroring the Turn State Machine diagram in docs/DESIGN.md §6.1.
pub fn validate_turn_transition(from: TurnState, to: TurnState) -> Result<(), FsmError> {
    use TurnState::*;
    let allowed = matches!(
        (from, to),
        (Queued, Planning | Interrupted | Failed)
            | (Planning, Running | Failed | Interrupted | BudgetExhausted)
            | (
                Running,
                WaitingWorkers
                    | WaitingApproval
                    | Steering
                    | Verifying
                    | Completed
                    | Interrupted
                    | BudgetExhausted
                    | Failed
            )
            | (
                Steering,
                Running | WaitingWorkers | Interrupted | BudgetExhausted | Failed
            )
            | (
                WaitingWorkers,
                Running | Steering | WaitingApproval | Interrupted | BudgetExhausted | Failed
            )
            | (
                WaitingApproval,
                Running | WaitingWorkers | Completed | BudgetExhausted | Interrupted | Failed
            )
            | (
                Verifying,
                Completed | Running | WaitingApproval | BudgetExhausted | Interrupted | Failed
            )
    );
    if allowed {
        Ok(())
    } else {
        Err(FsmError::IllegalTurnTransition { from, to })
    }
}

// ============================================================================
// Compile-time Typestate Tool Call FSM (docs/DESIGN.md §6.3)
// ============================================================================

pub mod tool_states {
    #[derive(Debug, Clone, Copy)]
    pub struct PendingPolicy;
    #[derive(Debug, Clone, Copy)]
    pub struct Denied;
    #[derive(Debug, Clone, Copy)]
    pub struct AwaitingApproval;
    #[derive(Debug, Clone, Copy)]
    pub struct Dispatched;
    #[derive(Debug, Clone, Copy)]
    pub struct Streaming;
    #[derive(Debug, Clone, Copy)]
    pub struct RetryWait;
    #[derive(Debug, Clone, Copy)]
    pub struct AmbiguousOutcome;
    #[derive(Debug, Clone, Copy)]
    pub struct Succeeded;
    #[derive(Debug, Clone, Copy)]
    pub struct Failed;
    #[derive(Debug, Clone, Copy)]
    pub struct Cancelled;
}

#[derive(Debug, Clone)]
pub struct ToolCallFsm<S> {
    pub call_id: CallId,
    _state: PhantomData<S>,
}

impl ToolCallFsm<tool_states::PendingPolicy> {
    pub fn new(call_id: CallId) -> Self {
        Self {
            call_id,
            _state: PhantomData,
        }
    }

    pub fn deny(self) -> ToolCallFsm<tool_states::Denied> {
        ToolCallFsm {
            call_id: self.call_id,
            _state: PhantomData,
        }
    }

    pub fn require_approval(self) -> ToolCallFsm<tool_states::AwaitingApproval> {
        ToolCallFsm {
            call_id: self.call_id,
            _state: PhantomData,
        }
    }

    pub fn dispatch(self) -> ToolCallFsm<tool_states::Dispatched> {
        ToolCallFsm {
            call_id: self.call_id,
            _state: PhantomData,
        }
    }
}

impl ToolCallFsm<tool_states::AwaitingApproval> {
    pub fn approve_dispatch(self) -> ToolCallFsm<tool_states::Dispatched> {
        ToolCallFsm {
            call_id: self.call_id,
            _state: PhantomData,
        }
    }

    pub fn deny(self) -> ToolCallFsm<tool_states::Denied> {
        ToolCallFsm {
            call_id: self.call_id,
            _state: PhantomData,
        }
    }
}

impl ToolCallFsm<tool_states::Dispatched> {
    pub fn first_chunk(self) -> ToolCallFsm<tool_states::Streaming> {
        ToolCallFsm {
            call_id: self.call_id,
            _state: PhantomData,
        }
    }

    pub fn succeed(self) -> ToolCallFsm<tool_states::Succeeded> {
        ToolCallFsm {
            call_id: self.call_id,
            _state: PhantomData,
        }
    }

    pub fn retry_wait(self) -> ToolCallFsm<tool_states::RetryWait> {
        ToolCallFsm {
            call_id: self.call_id,
            _state: PhantomData,
        }
    }

    pub fn ambiguous(self) -> ToolCallFsm<tool_states::AmbiguousOutcome> {
        ToolCallFsm {
            call_id: self.call_id,
            _state: PhantomData,
        }
    }

    pub fn fail(self) -> ToolCallFsm<tool_states::Failed> {
        ToolCallFsm {
            call_id: self.call_id,
            _state: PhantomData,
        }
    }

    pub fn cancel(self) -> ToolCallFsm<tool_states::Cancelled> {
        ToolCallFsm {
            call_id: self.call_id,
            _state: PhantomData,
        }
    }
}

impl ToolCallFsm<tool_states::Streaming> {
    pub fn succeed(self) -> ToolCallFsm<tool_states::Succeeded> {
        ToolCallFsm {
            call_id: self.call_id,
            _state: PhantomData,
        }
    }

    pub fn fail(self) -> ToolCallFsm<tool_states::Failed> {
        ToolCallFsm {
            call_id: self.call_id,
            _state: PhantomData,
        }
    }

    pub fn cancel(self) -> ToolCallFsm<tool_states::Cancelled> {
        ToolCallFsm {
            call_id: self.call_id,
            _state: PhantomData,
        }
    }
}

impl ToolCallFsm<tool_states::RetryWait> {
    pub fn redispatch(self) -> ToolCallFsm<tool_states::Dispatched> {
        ToolCallFsm {
            call_id: self.call_id,
            _state: PhantomData,
        }
    }

    pub fn cancel(self) -> ToolCallFsm<tool_states::Cancelled> {
        ToolCallFsm {
            call_id: self.call_id,
            _state: PhantomData,
        }
    }
}

/// Runtime algebraic transition guard mirroring docs/DESIGN.md §6.3.
pub fn validate_tool_transition(from: ToolState, to: ToolState) -> Result<(), FsmError> {
    use ToolState::*;
    let allowed = matches!(
        (from, to),
        (PendingPolicy, Denied | AwaitingApproval | Dispatched)
            | (AwaitingApproval, Dispatched | Denied | Cancelled)
            | (
                Dispatched,
                Streaming | Succeeded | RetryWait | AmbiguousOutcome | Failed | Cancelled
            )
            | (Streaming, Succeeded | Failed | Cancelled)
            | (RetryWait, Dispatched | Cancelled | Failed)
            | (AmbiguousOutcome, Succeeded | Failed | Cancelled)
    );
    if allowed {
        Ok(())
    } else {
        Err(FsmError::IllegalToolTransition { from, to })
    }
}

// ============================================================================
// Compile-time Typestate Approval FSM (docs/DESIGN.md §6.4)
// ============================================================================

pub mod approval_states {
    #[derive(Debug, Clone, Copy)]
    pub struct Drafted;
    #[derive(Debug, Clone, Copy)]
    pub struct PendingReview;
    #[derive(Debug, Clone, Copy)]
    pub struct Edited;
    #[derive(Debug, Clone, Copy)]
    pub struct Approved;
    #[derive(Debug, Clone, Copy)]
    pub struct Rejected;
    #[derive(Debug, Clone, Copy)]
    pub struct Expired;
    #[derive(Debug, Clone, Copy)]
    pub struct Superseded;
}

#[derive(Debug, Clone)]
pub struct ApprovalFsm<S> {
    pub intent_id: OutboxIntentId,
    _state: PhantomData<S>,
}

impl ApprovalFsm<approval_states::Drafted> {
    pub fn new(intent_id: OutboxIntentId) -> Self {
        Self {
            intent_id,
            _state: PhantomData,
        }
    }

    pub fn render_preview(self) -> ApprovalFsm<approval_states::PendingReview> {
        ApprovalFsm {
            intent_id: self.intent_id,
            _state: PhantomData,
        }
    }
}

impl ApprovalFsm<approval_states::PendingReview> {
    pub fn edit(self) -> ApprovalFsm<approval_states::Edited> {
        ApprovalFsm {
            intent_id: self.intent_id,
            _state: PhantomData,
        }
    }

    pub fn approve(self) -> ApprovalFsm<approval_states::Approved> {
        ApprovalFsm {
            intent_id: self.intent_id,
            _state: PhantomData,
        }
    }

    pub fn reject(self) -> ApprovalFsm<approval_states::Rejected> {
        ApprovalFsm {
            intent_id: self.intent_id,
            _state: PhantomData,
        }
    }

    pub fn expire(self) -> ApprovalFsm<approval_states::Expired> {
        ApprovalFsm {
            intent_id: self.intent_id,
            _state: PhantomData,
        }
    }

    pub fn supersede(self) -> ApprovalFsm<approval_states::Superseded> {
        ApprovalFsm {
            intent_id: self.intent_id,
            _state: PhantomData,
        }
    }
}

impl ApprovalFsm<approval_states::Edited> {
    pub fn rehash_and_publish(self) -> ApprovalFsm<approval_states::PendingReview> {
        ApprovalFsm {
            intent_id: self.intent_id,
            _state: PhantomData,
        }
    }
}

/// Runtime algebraic transition guard mirroring docs/DESIGN.md §6.4.
pub fn validate_approval_transition(
    from: ApprovalState,
    to: ApprovalState,
) -> Result<(), FsmError> {
    use ApprovalState::*;
    let allowed = matches!(
        (from, to),
        (Drafted, PendingReview)
            | (
                PendingReview,
                Edited | Approved | Rejected | Expired | Superseded
            )
            | (Edited, PendingReview)
    );
    if allowed {
        Ok(())
    } else {
        Err(FsmError::IllegalApprovalTransition { from, to })
    }
}

// ============================================================================
// Compile-time Typestate Outbox & Saga FSM (docs/DESIGN.md §6.5)
// ============================================================================

pub mod outbox_states {
    #[derive(Debug, Clone, Copy)]
    pub struct Staged;
    #[derive(Debug, Clone, Copy)]
    pub struct Approved;
    #[derive(Debug, Clone, Copy)]
    pub struct LeaseAcquired;
    #[derive(Debug, Clone, Copy)]
    pub struct Executing;
    #[derive(Debug, Clone, Copy)]
    pub struct RetryBackoff;
    #[derive(Debug, Clone, Copy)]
    pub struct Uncertain;
    #[derive(Debug, Clone, Copy)]
    pub struct Reconciling;
    #[derive(Debug, Clone, Copy)]
    pub struct Compensating;
    #[derive(Debug, Clone, Copy)]
    pub struct Confirmed;
    #[derive(Debug, Clone, Copy)]
    pub struct Compensated;
    #[derive(Debug, Clone, Copy)]
    pub struct Cancelled;
    #[derive(Debug, Clone, Copy)]
    pub struct DeadLettered;
}

#[derive(Debug, Clone)]
pub struct OutboxFsm<S> {
    pub intent_id: OutboxIntentId,
    _state: PhantomData<S>,
}

impl OutboxFsm<outbox_states::Staged> {
    pub fn new(intent_id: OutboxIntentId) -> Self {
        Self {
            intent_id,
            _state: PhantomData,
        }
    }

    pub fn approve(self) -> OutboxFsm<outbox_states::Approved> {
        OutboxFsm {
            intent_id: self.intent_id,
            _state: PhantomData,
        }
    }

    pub fn cancel(self) -> OutboxFsm<outbox_states::Cancelled> {
        OutboxFsm {
            intent_id: self.intent_id,
            _state: PhantomData,
        }
    }
}

impl OutboxFsm<outbox_states::Approved> {
    pub fn claim_lease(self) -> OutboxFsm<outbox_states::LeaseAcquired> {
        OutboxFsm {
            intent_id: self.intent_id,
            _state: PhantomData,
        }
    }
}

impl OutboxFsm<outbox_states::LeaseAcquired> {
    pub fn start_dispatch(self) -> OutboxFsm<outbox_states::Executing> {
        OutboxFsm {
            intent_id: self.intent_id,
            _state: PhantomData,
        }
    }

    pub fn mark_uncertain(self) -> OutboxFsm<outbox_states::Uncertain> {
        OutboxFsm {
            intent_id: self.intent_id,
            _state: PhantomData,
        }
    }
}

impl OutboxFsm<outbox_states::Executing> {
    pub fn confirm(self) -> OutboxFsm<outbox_states::Confirmed> {
        OutboxFsm {
            intent_id: self.intent_id,
            _state: PhantomData,
        }
    }

    pub fn retry_backoff(self) -> OutboxFsm<outbox_states::RetryBackoff> {
        OutboxFsm {
            intent_id: self.intent_id,
            _state: PhantomData,
        }
    }

    pub fn mark_uncertain(self) -> OutboxFsm<outbox_states::Uncertain> {
        OutboxFsm {
            intent_id: self.intent_id,
            _state: PhantomData,
        }
    }
}

impl OutboxFsm<outbox_states::Uncertain> {
    pub fn start_reconcile(self) -> OutboxFsm<outbox_states::Reconciling> {
        OutboxFsm {
            intent_id: self.intent_id,
            _state: PhantomData,
        }
    }
}

impl OutboxFsm<outbox_states::Reconciling> {
    pub fn confirm_found(self) -> OutboxFsm<outbox_states::Confirmed> {
        OutboxFsm {
            intent_id: self.intent_id,
            _state: PhantomData,
        }
    }

    pub fn safe_retry(self) -> OutboxFsm<outbox_states::LeaseAcquired> {
        OutboxFsm {
            intent_id: self.intent_id,
            _state: PhantomData,
        }
    }

    pub fn compensate(self) -> OutboxFsm<outbox_states::Compensating> {
        OutboxFsm {
            intent_id: self.intent_id,
            _state: PhantomData,
        }
    }

    pub fn dead_letter(self) -> OutboxFsm<outbox_states::DeadLettered> {
        OutboxFsm {
            intent_id: self.intent_id,
            _state: PhantomData,
        }
    }
}

/// Runtime algebraic transition guard mirroring docs/DESIGN.md §6.5.
/// Crucially: NEVER allows `Executing -> Approved` or `LeaseAcquired -> Approved` (no blind retries!).
pub fn validate_outbox_transition(from: OutboxState, to: OutboxState) -> Result<(), FsmError> {
    use OutboxState::*;
    let allowed = matches!(
        (from, to),
        (Staged, Approved | Cancelled)
            | (Approved, LeaseAcquired | Cancelled)
            | (LeaseAcquired, Executing | Uncertain)
            | (Executing, Confirmed | RetryBackoff | Uncertain)
            | (RetryBackoff, LeaseAcquired | DeadLettered | Cancelled)
            | (Uncertain, Reconciling)
            | (
                Reconciling,
                Confirmed | LeaseAcquired | Compensating | DeadLettered | Uncertain
            )
            | (Compensating, Compensated | DeadLettered)
            | (DeadLettered, Confirmed | Approved | Cancelled)
    );
    if allowed {
        Ok(())
    } else {
        Err(FsmError::IllegalOutboxTransition { from, to })
    }
}

// ============================================================================
// Compile-time Typestate Subagent Worker / DAG Node FSM (docs/DESIGN.md §6.2)
// ============================================================================

pub mod worker_states {
    #[derive(Debug, Clone, Copy)]
    pub struct Pending;
    #[derive(Debug, Clone, Copy)]
    pub struct Ready;
    #[derive(Debug, Clone, Copy)]
    pub struct Provisioning;
    #[derive(Debug, Clone, Copy)]
    pub struct Running;
    #[derive(Debug, Clone, Copy)]
    pub struct Verifying;
    #[derive(Debug, Clone, Copy)]
    pub struct Succeeded;
    #[derive(Debug, Clone, Copy)]
    pub struct Reaped;
}

#[derive(Debug, Clone)]
pub struct WorkerFsm<S> {
    pub node_id: NodeId,
    _state: PhantomData<S>,
}

impl WorkerFsm<worker_states::Pending> {
    pub fn new(node_id: NodeId) -> Self {
        Self {
            node_id,
            _state: PhantomData,
        }
    }

    pub fn mark_ready(self) -> WorkerFsm<worker_states::Ready> {
        WorkerFsm {
            node_id: self.node_id,
            _state: PhantomData,
        }
    }
}

impl WorkerFsm<worker_states::Ready> {
    pub fn provision(self) -> WorkerFsm<worker_states::Provisioning> {
        WorkerFsm {
            node_id: self.node_id,
            _state: PhantomData,
        }
    }
}

impl WorkerFsm<worker_states::Provisioning> {
    pub fn started(self) -> WorkerFsm<worker_states::Running> {
        WorkerFsm {
            node_id: self.node_id,
            _state: PhantomData,
        }
    }
}

impl WorkerFsm<worker_states::Running> {
    pub fn verify(self) -> WorkerFsm<worker_states::Verifying> {
        WorkerFsm {
            node_id: self.node_id,
            _state: PhantomData,
        }
    }

    pub fn succeed(self) -> WorkerFsm<worker_states::Succeeded> {
        WorkerFsm {
            node_id: self.node_id,
            _state: PhantomData,
        }
    }
}

impl WorkerFsm<worker_states::Verifying> {
    pub fn pass(self) -> WorkerFsm<worker_states::Succeeded> {
        WorkerFsm {
            node_id: self.node_id,
            _state: PhantomData,
        }
    }

    pub fn revise(self) -> WorkerFsm<worker_states::Running> {
        WorkerFsm {
            node_id: self.node_id,
            _state: PhantomData,
        }
    }
}

impl WorkerFsm<worker_states::Succeeded> {
    pub fn reap(self) -> WorkerFsm<worker_states::Reaped> {
        WorkerFsm {
            node_id: self.node_id,
            _state: PhantomData,
        }
    }
}

/// Runtime algebraic transition guard mirroring docs/DESIGN.md §5.2 & §6.2.
pub fn validate_worker_transition(from: WorkerState, to: WorkerState) -> Result<(), FsmError> {
    use WorkerState::*;
    let allowed = matches!(
        (from, to),
        (Pending, Ready | Skipped | Cancelled)
            | (Ready, Provisioning | Skipped | Cancelled)
            | (Provisioning, Running | Failed | Cancelled | TimedOut)
            | (
                Running,
                Verifying | Succeeded | TimedOut | Cancelled | Failed
            )
            | (
                Verifying,
                Succeeded | Running | Failed | Cancelled | TimedOut
            )
            | (Succeeded | TimedOut | Cancelled | Failed | Skipped, Reaped)
    );
    if allowed {
        Ok(())
    } else {
        Err(FsmError::IllegalWorkerTransition { from, to })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typestate_turn_lifecycle_compiles_and_validates() {
        let turn_id = TurnId::from_parts(1_700_000_000_000, 1);
        let q = TurnFsm::new(turn_id);
        let p = q.dispatch();
        let r = p.plan_ready();
        let s = r.steer_soft();
        let r2 = s.incorporate_steer();
        let _done = r2.complete();

        assert!(validate_turn_transition(TurnState::Queued, TurnState::Planning).is_ok());
        assert!(validate_turn_transition(TurnState::Completed, TurnState::Running).is_err());
        assert!(validate_turn_transition(TurnState::Interrupted, TurnState::Completed).is_err());
    }

    #[test]
    fn typestate_tool_lifecycle_compiles_and_validates() {
        let call_id = CallId::from_parts(1_700_000_000_000, 2);
        let pending = ToolCallFsm::new(call_id);
        let dispatched = pending.dispatch();
        let streaming = dispatched.first_chunk();
        let _done = streaming.succeed();

        assert!(validate_tool_transition(ToolState::PendingPolicy, ToolState::Denied).is_ok());
        assert!(validate_tool_transition(ToolState::Denied, ToolState::Dispatched).is_err());
        assert!(validate_tool_transition(ToolState::Succeeded, ToolState::Failed).is_err());
    }

    #[test]
    fn approval_and_outbox_fsms_enforce_at_most_once_safety() {
        let intent_id = OutboxIntentId::from_parts(1_700_000_000_000, 3);
        let a = ApprovalFsm::new(intent_id)
            .render_preview()
            .edit()
            .rehash_and_publish();
        let _approved = a.approve();

        assert!(
            validate_approval_transition(ApprovalState::Approved, ApprovalState::Edited).is_err()
        );
        assert!(
            validate_approval_transition(ApprovalState::Expired, ApprovalState::Approved).is_err()
        );

        let o = OutboxFsm::new(intent_id)
            .approve()
            .claim_lease()
            .start_dispatch()
            .mark_uncertain()
            .start_reconcile();
        let _confirmed = o.confirm_found();

        // CRITICAL: Never allow blind retry Executing -> Approved or LeaseAcquired -> Approved!
        assert!(validate_outbox_transition(OutboxState::Executing, OutboxState::Approved).is_err());
        assert!(
            validate_outbox_transition(OutboxState::LeaseAcquired, OutboxState::Approved).is_err()
        );
        assert!(
            validate_outbox_transition(OutboxState::Confirmed, OutboxState::Executing).is_err()
        );
    }

    #[test]
    fn worker_fsm_enforces_reaping_and_verification() {
        let node_id = NodeId::from_parts(1_700_000_000_000, 4);
        let _reaped = WorkerFsm::new(node_id)
            .mark_ready()
            .provision()
            .started()
            .verify()
            .revise()
            .verify()
            .pass()
            .reap();

        assert!(validate_worker_transition(WorkerState::Reaped, WorkerState::Running).is_err());
        assert!(validate_worker_transition(WorkerState::Pending, WorkerState::Succeeded).is_err());
    }
}
