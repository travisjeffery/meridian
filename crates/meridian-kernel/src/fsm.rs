use meridian_types::{CallId, ToolState, TurnId, TurnState};
use std::marker::PhantomData;
use thiserror::Error;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum FsmError {
    #[error("illegal turn state transition from {from:?} to {to:?}")]
    IllegalTurnTransition { from: TurnState, to: TurnState },
    #[error("illegal tool call state transition from {from:?} to {to:?}")]
    IllegalToolTransition { from: ToolState, to: ToolState },
}

// ============================================================================
// Compile-time Typestate Turn FSM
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
            | (Steering, Running | Interrupted | BudgetExhausted | Failed)
            | (
                WaitingWorkers,
                Running | Steering | Interrupted | BudgetExhausted | Failed
            )
            | (WaitingApproval, Running | Interrupted | Failed)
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
// Compile-time Typestate Tool Call FSM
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

/// Compile-time typestate handle proving valid Tool Call FSM transitions.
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
            | (AwaitingApproval, Dispatched | Denied)
            | (
                Dispatched,
                Streaming | Succeeded | RetryWait | AmbiguousOutcome | Failed | Cancelled
            )
            | (Streaming, Succeeded | Failed | Cancelled)
            | (RetryWait, Dispatched | Cancelled | Failed)
            | (AmbiguousOutcome, Succeeded | Failed)
    );
    if allowed {
        Ok(())
    } else {
        Err(FsmError::IllegalToolTransition { from, to })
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
}
