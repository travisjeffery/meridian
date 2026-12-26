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
    Pending,
    Ready,
    Provisioning,
    Running,
    Verifying,
    Succeeded,
    TimedOut,
    Cancelled,
    Failed,
    Skipped,
    Reaped,
}

impl WorkerState {
    /// True when the node has completed execution (even before final reap cleanup).
    pub fn is_finished_outcome(self) -> bool {
        matches!(
            self,
            Self::Succeeded
                | Self::TimedOut
                | Self::Cancelled
                | Self::Failed
                | Self::Skipped
                | Self::Reaped
        )
    }

    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Reaped)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Ready => "ready",
            Self::Provisioning => "provisioning",
            Self::Running => "running",
            Self::Verifying => "verifying",
            Self::Succeeded => "succeeded",
            Self::TimedOut => "timed_out",
            Self::Cancelled => "cancelled",
            Self::Failed => "failed",
            Self::Skipped => "skipped",
            Self::Reaped => "reaped",
        }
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

impl ApprovalState {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Approved | Self::Rejected | Self::Expired | Self::Superseded
        )
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Drafted => "drafted",
            Self::PendingReview => "pending_review",
            Self::Edited => "edited",
            Self::Approved => "approved",
            Self::Rejected => "rejected",
            Self::Expired => "expired",
            Self::Superseded => "superseded",
        }
    }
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

impl OutboxState {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Confirmed | Self::Compensated | Self::Cancelled)
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Staged => "staged",
            Self::Approved => "approved",
            Self::LeaseAcquired => "lease_acquired",
            Self::Executing => "executing",
            Self::RetryBackoff => "retry_backoff",
            Self::Uncertain => "uncertain",
            Self::Reconciling => "reconciling",
            Self::Compensating => "compensating",
            Self::Confirmed => "confirmed",
            Self::Compensated => "compensated",
            Self::Cancelled => "cancelled",
            Self::DeadLettered => "dead_lettered",
        }
    }
}
