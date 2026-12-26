use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnState {
    Queued,
    Planning,
    Running,
    Steering,
    WaitingWorkers,
    WaitingApproval,
    Verifying,
    Completed,
    Interrupted,
    BudgetExhausted,
    Failed,
}

impl TurnState {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Completed | Self::Interrupted | Self::BudgetExhausted | Self::Failed
        )
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Planning => "planning",
            Self::Running => "running",
            Self::Steering => "steering",
            Self::WaitingWorkers => "waiting_workers",
            Self::WaitingApproval => "waiting_approval",
            Self::Verifying => "verifying",
            Self::Completed => "completed",
            Self::Interrupted => "interrupted",
            Self::BudgetExhausted => "budget_exhausted",
            Self::Failed => "failed",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerState {
    Provisioning,
    Running,
    Verifying,
    Succeeded,
    TimedOut,
    Cancelled,
    Failed,
    Reaped,
}

impl WorkerState {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Reaped)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolState {
    PendingPolicy,
    Denied,
    AwaitingApproval,
    Dispatched,
    Streaming,
    RetryWait,
    AmbiguousOutcome,
    Succeeded,
    Failed,
    Cancelled,
}

impl ToolState {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Denied | Self::Succeeded | Self::Failed | Self::Cancelled
        )
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::PendingPolicy => "pending_policy",
            Self::Denied => "denied",
            Self::AwaitingApproval => "awaiting_approval",
            Self::Dispatched => "dispatched",
            Self::Streaming => "streaming",
            Self::RetryWait => "retry_wait",
            Self::AmbiguousOutcome => "ambiguous_outcome",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalState {
    Drafted,
    PendingReview,
    Edited,
    Approved,
    Rejected,
    Expired,
    Superseded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutboxState {
    Staged,
    Approved,
    LeaseAcquired,
    Executing,
    RetryBackoff,
    Uncertain,
    Reconciling,
    Compensating,
    Confirmed,
    Compensated,
    Cancelled,
    DeadLettered,
}
