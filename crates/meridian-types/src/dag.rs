use crate::{CapabilityClass, HarnessKind, ModelTier, OutboxIntentId};
use serde::{Deserialize, Serialize};

/// Bitmask of delegated capabilities for isolated subagent workers (docs/DESIGN.md §4.3, §5.2).
/// Workers can NEVER execute W2 external writes directly; they may only propose drafts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct CapabilityMask(pub u8);

impl CapabilityMask {
    pub const R0_PURE: u8 = 1 << 0;
    pub const R1_READ_LOCAL: u8 = 1 << 1;
    pub const R2_READ_EXTERNAL: u8 = 1 << 2;
    pub const W1_WRITE_LOCAL: u8 = 1 << 3;
    pub const W2_PROPOSE_DRAFT: u8 = 1 << 4;

    pub const READ_ONLY: Self = Self(Self::R0_PURE | Self::R1_READ_LOCAL | Self::R2_READ_EXTERNAL);
    pub const WORKER_DEFAULT: Self =
        Self(Self::R0_PURE | Self::R1_READ_LOCAL | Self::R2_READ_EXTERNAL | Self::W1_WRITE_LOCAL);
    pub const ORCHESTRATOR: Self = Self(
        Self::R0_PURE
            | Self::R1_READ_LOCAL
            | Self::R2_READ_EXTERNAL
            | Self::W1_WRITE_LOCAL
            | Self::W2_PROPOSE_DRAFT,
    );

    pub fn is_read_only(self) -> bool {
        (self.0 & !(Self::R0_PURE | Self::R1_READ_LOCAL | Self::R2_READ_EXTERNAL)) == 0
    }

    pub fn allows_w1_local(self) -> bool {
        (self.0 & Self::W1_WRITE_LOCAL) != 0
    }

    pub fn allows_propose_draft(self) -> bool {
        (self.0 & Self::W2_PROPOSE_DRAFT) != 0
    }

    /// Capability intersection: children can never escalate beyond parent's mask.
    pub fn intersect(self, other: Self) -> Self {
        Self(self.0 & other.0)
    }

    pub fn is_subset_of(self, superset: Self) -> bool {
        (self.0 & !superset.0) == 0
    }
}

impl Default for CapabilityMask {
    fn default() -> Self {
        Self::READ_ONLY
    }
}

/// Model provider family used to guarantee cross-family Critic verification (docs/DESIGN.md §4.3, §8.5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelFamily {
    Claude,
    Gemini,
    OpenAi,
    Meta,
    MockA,
    MockB,
}

impl ModelFamily {
    /// Returns a strictly different model family for adversarial cross-family verification.
    pub fn cross_family_critic(self) -> Self {
        match self {
            Self::Claude => Self::Gemini,
            Self::Gemini => Self::Claude,
            Self::OpenAi => Self::Claude,
            Self::Meta => Self::Gemini,
            Self::MockA => Self::MockB,
            Self::MockB => Self::MockA,
        }
    }

    pub fn infer_from_model_and_harness(model: Option<&str>, harness: HarnessKind) -> Self {
        if let Some(m) = model {
            let lower = m.to_ascii_lowercase();
            if lower.contains("claude")
                || lower.contains("sonnet")
                || lower.contains("opus")
                || lower.contains("haiku")
            {
                return Self::Claude;
            }
            if lower.contains("gemini") || lower.contains("neon") || lower.contains("carbon") {
                return Self::Gemini;
            }
            if lower.contains("gpt")
                || lower.contains("o3")
                || lower.contains("o4")
                || lower.contains("codex")
            {
                return Self::OpenAi;
            }
            if lower.contains("muse") || lower.contains("llama") || lower.contains("meta") {
                return Self::Meta;
            }
        }
        match harness {
            HarnessKind::AgyStreamJson | HarnessKind::AgyAcp => Self::Gemini,
            HarnessKind::PiJson | HarnessKind::PiRpc => Self::Meta,
            HarnessKind::DirectHttp => Self::Claude,
            HarnessKind::Mock => Self::MockA,
        }
    }

    pub fn preferred_critic_harness(self) -> HarnessKind {
        match self {
            Self::Gemini => HarnessKind::AgyStreamJson,
            Self::Claude | Self::Meta | Self::OpenAi => HarnessKind::PiJson,
            Self::MockA | Self::MockB => HarnessKind::Mock,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Claude => "claude",
            Self::Gemini => "gemini",
            Self::OpenAi => "openai",
            Self::Meta => "meta",
            Self::MockA => "mock_a",
            Self::MockB => "mock_b",
        }
    }
}

/// Hard cap on Critic revision cycles per node/turn (docs/DESIGN.md §4.3).
pub const MAX_CRITIC_REVISIONS: u8 = 2;

/// Hard ceiling on recursive subagent spawning depth (docs/DESIGN.md §4.3, §4.5).
pub const MAX_WORKER_DEPTH: u8 = 3;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CriticIssue {
    pub severity: String,
    pub summary: String,
    #[serde(default)]
    pub suggestion: Option<String>,
}

/// Schema-enforced verdict returned by the independent cross-family Critic (docs/DESIGN.md §4.3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "verdict", rename_all = "snake_case")]
pub enum CriticVerdict {
    Pass {
        confidence_bps: u16,
        notes: String,
    },
    Revise {
        issues: Vec<CriticIssue>,
        retry_budget_ok: bool,
    },
    EscalateToUser {
        reason: String,
        risk_summary: String,
    },
}

/// Join condition on a Work Graph dependency edge (docs/DESIGN.md §5.2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EdgeCondition {
    OnSuccess,
    OnFailure,
    OnAny,
    Quorum {
        group_id: String,
        min_succeeded: u16,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum MergeReducer {
    Concat,
    Synthesize { tier: ModelTier },
    FirstValid,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolInvocationSpec {
    pub server: String,
    pub tool: String,
    pub cap: CapabilityClass,
    pub args_json: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum NodeKind {
    LlmStep {
        tier: ModelTier,
        prompt: String,
        #[serde(default)]
        model_family: Option<ModelFamily>,
    },
    ToolBatch {
        calls: Vec<ToolInvocationSpec>,
    },
    Subagent {
        harness: HarnessKind,
        objective: String,
        caps: CapabilityMask,
        #[serde(default)]
        model_family: Option<ModelFamily>,
    },
    BarrierMerge {
        reducer: MergeReducer,
    },
    Verifier {
        rubric_id: String,
        tier: ModelTier,
        generator_family: ModelFamily,
        critic_family: ModelFamily,
    },
    ApprovalGate {
        intent_id: OutboxIntentId,
    },
}

impl NodeKind {
    /// Returns true strictly if this node can only perform read-only operations
    /// (required before allowing `speculative = true`, docs/DESIGN.md §5.2).
    pub fn is_speculatively_safe(&self) -> bool {
        match self {
            Self::LlmStep { .. } | Self::BarrierMerge { .. } | Self::Verifier { .. } => true,
            Self::ToolBatch { calls } => calls.iter().all(|c| c.cap.is_read_only()),
            Self::Subagent { caps, .. } => caps.is_read_only(),
            Self::ApprovalGate { .. } => false,
        }
    }

    pub fn effective_caps(&self) -> CapabilityMask {
        match self {
            Self::Subagent { caps, .. } => *caps,
            Self::ApprovalGate { .. } => CapabilityMask(CapabilityMask::W2_PROPOSE_DRAFT),
            Self::ToolBatch { calls } => {
                if calls.iter().all(|c| c.cap.is_read_only()) {
                    CapabilityMask::READ_ONLY
                } else {
                    CapabilityMask::ORCHESTRATOR
                }
            }
            _ => CapabilityMask::READ_ONLY,
        }
    }
}

/// Reconciliation outcome returned by read-after-write probes after uncertain crash/timeout.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum ReconcileOutcome {
    Found { remote_ref: String },
    NotFound { safe_retry: bool },
    Compensate { reason: String },
    Ambiguous { reason: String },
}

/// Human resolution options for a `DeadLettered` outbox intent (docs/DESIGN.md §6.5).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum DeadLetterResolution {
    ConfirmAlreadySent { remote_ref: String },
    RetryOnce,
    Discard { reason: String },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cross_family_critic_never_matches_generator() {
        for fam in [
            ModelFamily::Claude,
            ModelFamily::Gemini,
            ModelFamily::OpenAi,
            ModelFamily::Meta,
            ModelFamily::MockA,
            ModelFamily::MockB,
        ] {
            assert_ne!(fam.cross_family_critic(), fam);
        }
    }

    #[test]
    fn capability_mask_prevents_escalation() {
        let parent = CapabilityMask::READ_ONLY;
        let requested = CapabilityMask::ORCHESTRATOR;
        let delegated = parent.intersect(requested);
        assert!(delegated.is_read_only());
        assert!(!delegated.allows_w1_local());
        assert!(!delegated.allows_propose_draft());
    }
}
