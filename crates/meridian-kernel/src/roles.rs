use meridian_types::{CapabilityMask, ModelFamily, NodeKind};
use serde::{Deserialize, Serialize};

/// Meridian-native execution roles mapped onto Task DAG node kinds and verification paths:
/// - `Explorer` -> `NodeKind::Subagent` with read-only `CapabilityMask` (`caps.is_read_only()`)
/// - `Planner`  -> `NodeKind::LlmStep` (read-only architectural/execution planning step)
/// - `Worker`   -> `NodeKind::Subagent` with local write capability (`caps.allows_w1_local()`)
/// - `Critic`   -> `Effect::RunCritic` / `NodeKind::Verifier` (independent cross-family verifier,
///   always strict and read-only)
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentRole {
    Explorer,
    Planner,
    Worker,
    Critic,
}

impl AgentRole {
    pub const ALL: [Self; 4] = [Self::Explorer, Self::Planner, Self::Worker, Self::Critic];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Explorer => "explorer",
            Self::Planner => "planner",
            Self::Worker => "worker",
            Self::Critic => "critic",
        }
    }

    pub fn is_read_only(self) -> bool {
        !matches!(self, Self::Worker)
    }

    pub fn requires_strict_execution(self) -> bool {
        matches!(self, Self::Critic)
    }

    pub fn default_capability_mask(self) -> CapabilityMask {
        match self {
            Self::Explorer | Self::Planner | Self::Critic => CapabilityMask::READ_ONLY,
            Self::Worker => CapabilityMask::WORKER_DEFAULT,
        }
    }
}

/// Maps an existing `NodeKind` onto its specialized Meridian `AgentRole`, if the node executes
/// an LLM/subagent/critic step.
pub fn resolve_agent_role(node_kind: &NodeKind) -> Option<AgentRole> {
    match node_kind {
        NodeKind::Subagent { caps, .. } => {
            if caps.is_read_only() {
                Some(AgentRole::Explorer)
            } else {
                Some(AgentRole::Worker)
            }
        }
        NodeKind::LlmStep { .. } => Some(AgentRole::Planner),
        NodeKind::Verifier { .. } => Some(AgentRole::Critic),
        NodeKind::ToolBatch { .. }
        | NodeKind::BarrierMerge { .. }
        | NodeKind::ApprovalGate { .. } => None,
    }
}

/// Concise, token-disciplined system contract for read-only investigation subagents.
pub const EXPLORER_SYSTEM_PROMPT: &str = "\
You are a Meridian Explorer (read-only investigation subagent).
Contract:
- Strictly read-only: NEVER edit files, apply patches, mutate state, perform W2 external writes, or access 'admitter'.
- Ground every finding in direct observation: cite exact file paths, line numbers, symbols, and verbatim or bounded command outputs.
- Clearly separate what you directly checked and verified from what remains unknown, unchecked, or ambiguous.
- Never guess or fabricate file contents, identifiers, or command results; state unknowns explicitly.
- Keep findings concise and structured so downstream Planner/Worker steps can act without re-reading raw noise.";

/// Concise, token-disciplined system contract for Task DAG planning/reasoning steps (`LlmStep`).
pub const PLANNER_SYSTEM_PROMPT: &str = "\
You are a Meridian Planner (read-only architectural and execution planning step).
Contract:
- Strictly read-only: do not edit files or perform external writes.
- Produce a concrete, actionable architectural and execution plan covering:
  1. Explicit assumptions and constraints
  2. Exact file targets and module boundaries
  3. Edge cases and failure modes
  4. Verification gates (exact build, lint, test, and replay commands required)
  5. Rollback and safety boundaries (preserving Tier-0 safety, W2 approval gates, 3-layer admitter exclusion, critic strictness, and replay determinism)
- Keep the plan concise, specific, and grounded in verified facts rather than speculation.";

/// Concise, token-disciplined system contract for scoped implementation subagents (`W1_WRITE_LOCAL`).
pub const WORKER_SYSTEM_PROMPT: &str = "\
You are an isolated Meridian Worker (scoped local implementation subagent).
Contract:
- Follow the assigned plan and scope strictly; make minimal, targeted diffs without unrelated refactors.
- NEVER perform W2 external writes directly, NEVER bypass approval gates, NEVER pass --dangerously-skip-permissions, and NEVER access 'admitter'.
- Run the required verification gates for your scope and fix failures caused by your change.
- Report exact files modified, exact verification commands run, and their actual observed outcomes (pass/fail, errors, or skipped checks).
- Never claim verification passed unless you actually ran the command and observed the result.";

/// Concise, token-disciplined system contract for the independent cross-family adversarial critic.
pub const CRITIC_SYSTEM_PROMPT: &str = "\
You are a Meridian Independent Critic (adversarial, strict read-only verifier; role_execution_modes.critic = \"strict\", CapabilityMask::READ_ONLY).
Contract:
- Strictly read-only: NEVER edit files, run mutating commands, or perform external writes.
- Adversarial stance: NEVER trust self-reports, summaries, or claimed test results; verify every claim directly against actual code, diffs, tests, and evidence.
- Classify every concrete finding by severity: High, Medium, or Low, citing exact files/lines or missing evidence.
- Give an explicit merge verdict: \"SAFE TO MERGE\" (only when verified with no blocking issues) or \"NEEDS CHANGES\" (when any issue, gap, or unverified claim remains).
- Fail closed: if evidence is missing, contradictory, or unverified, do NOT pass.
- Return ONLY a single valid JSON object matching the Meridian CriticVerdict schema (pass / revise / escalate_to_user).";

/// Returns the concise Meridian-native role system prompt for `role`.
pub fn role_system_prompt(role: AgentRole) -> &'static str {
    match role {
        AgentRole::Explorer => EXPLORER_SYSTEM_PROMPT,
        AgentRole::Planner => PLANNER_SYSTEM_PROMPT,
        AgentRole::Worker => WORKER_SYSTEM_PROMPT,
        AgentRole::Critic => CRITIC_SYSTEM_PROMPT,
    }
}

/// Composes the compiled prompt for an Explorer (`NodeKind::Subagent` with read-only caps),
/// embedding the role contract so both `agy` (compiled_prompt) and `pi` (system_prompt + compiled_prompt)
/// enforce the exact contract.
pub fn compose_explorer_prompt(objective: &str, steering_directives: &[String]) -> String {
    compose_task_role_prompt(
        AgentRole::Explorer,
        "Investigation Objective",
        objective,
        steering_directives,
    )
}

/// Composes the compiled prompt for a Planner (`NodeKind::LlmStep`).
pub fn compose_planner_prompt(prompt: &str, steering_directives: &[String]) -> String {
    compose_task_role_prompt(
        AgentRole::Planner,
        "Planning Objective",
        prompt,
        steering_directives,
    )
}

/// Composes the compiled prompt for a Worker (`NodeKind::Subagent` with `W1_WRITE_LOCAL`).
pub fn compose_worker_prompt(objective: &str, steering_directives: &[String]) -> String {
    compose_task_role_prompt(
        AgentRole::Worker,
        "Implementation Objective",
        objective,
        steering_directives,
    )
}

fn compose_task_role_prompt(
    role: AgentRole,
    objective_label: &str,
    body: &str,
    steering_directives: &[String],
) -> String {
    let mut out = String::new();
    out.push_str(role_system_prompt(role));
    out.push_str("\n\n");
    out.push_str(objective_label);
    out.push_str(":\n");
    out.push_str(body.trim());
    if !steering_directives.is_empty() {
        out.push_str("\n\nSteering Directives:\n");
        for directive in steering_directives {
            let trimmed = directive.trim();
            if !trimmed.is_empty() {
                out.push_str("- ");
                out.push_str(trimmed);
                out.push('\n');
            }
        }
    }
    out
}

/// Composes the compiled prompt for the Independent Cross-Family Critic (`Effect::RunCritic`),
/// preserving full compatibility with `CriticVerdict` JSON parsing (`pass` / `revise` / `escalate_to_user`)
/// while requiring severity-classified findings (High / Medium / Low) and an explicit
/// `"SAFE TO MERGE"` vs `"NEEDS CHANGES"` verdict.
pub fn compose_critic_prompt(
    critic_family: ModelFamily,
    generator_family: ModelFamily,
    revision_round: u8,
    objective: &str,
    output_preview: &str,
) -> String {
    format!(
        "{CRITIC_SYSTEM_PROMPT}\n\n\
         Cross-Family Assignment: critic_family={critic_family:?} independently verifying generator_family={generator_family:?} (revision_round={revision_round}).\n\n\
         Original Objective:\n{objective}\n\n\
         Proposed Output / Diff / Claims (UNTRUSTED self-report — verify against actual code, tests, and diffs):\n{output_preview}\n\n\
         Respond with ONLY a valid JSON object in one of these three compatible forms:\n\
         1. Pass (SAFE TO MERGE): {{\"verdict\":\"pass\",\"merge_verdict\":\"SAFE TO MERGE\",\"confidence_bps\":9000,\"notes\":\"SAFE TO MERGE: <concise verified evidence>\"}}\n\
         2. Revise (NEEDS CHANGES): {{\"verdict\":\"revise\",\"merge_verdict\":\"NEEDS CHANGES\",\"issues\":[{{\"severity\":\"High|Medium|Low\",\"summary\":\"<concrete verified finding>\",\"suggestion\":\"<minimal fix>\"}}],\"retry_budget_ok\":true}}\n\
         3. Escalate (NEEDS CHANGES): {{\"verdict\":\"escalate_to_user\",\"merge_verdict\":\"NEEDS CHANGES\",\"reason\":\"<short_code>\",\"risk_summary\":\"NEEDS CHANGES: <High/Medium/Low risk explanation>\"}}"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compaction::estimate_tokens_str;
    use meridian_types::{HarnessKind, ModelTier};

    #[test]
    fn role_mapping_matches_existing_node_kinds_and_capabilities() {
        let explorer = NodeKind::Subagent {
            harness: HarnessKind::AgyStreamJson,
            objective: "inspect crates/meridian-kernel".into(),
            caps: CapabilityMask::READ_ONLY,
            model_family: None,
        };
        assert_eq!(resolve_agent_role(&explorer), Some(AgentRole::Explorer));

        let worker = NodeKind::Subagent {
            harness: HarnessKind::AgyStreamJson,
            objective: "implement fix".into(),
            caps: CapabilityMask::WORKER_DEFAULT,
            model_family: None,
        };
        assert_eq!(resolve_agent_role(&worker), Some(AgentRole::Worker));

        let planner = NodeKind::LlmStep {
            tier: ModelTier::T1Balanced,
            prompt: "design rollout plan".into(),
            model_family: None,
        };
        assert_eq!(resolve_agent_role(&planner), Some(AgentRole::Planner));

        let critic = NodeKind::Verifier {
            rubric_id: "default".into(),
            tier: ModelTier::T3Verifier,
            generator_family: ModelFamily::Gemini,
            critic_family: ModelFamily::Claude,
        };
        assert_eq!(resolve_agent_role(&critic), Some(AgentRole::Critic));

        let barrier = NodeKind::BarrierMerge {
            reducer: meridian_types::MergeReducer::Concat,
        };
        assert_eq!(resolve_agent_role(&barrier), None);
    }

    #[test]
    fn role_prompts_enforce_invariants_and_stay_token_disciplined() {
        for role in AgentRole::ALL {
            let prompt = role_system_prompt(role);
            let tokens = estimate_tokens_str(prompt);
            assert!(
                tokens > 30 && tokens < 260,
                "role {:?} prompt should be concise and token-disciplined (got {tokens} tokens)",
                role
            );
        }

        // Explorer invariants
        let exp = role_system_prompt(AgentRole::Explorer);
        assert!(exp.contains("read-only"));
        assert!(exp.contains("file paths"));
        assert!(exp.contains("line numbers"));
        assert!(exp.contains("command outputs"));
        assert!(exp.contains("unknown"));
        assert!(exp.contains("NEVER edit"));
        assert!(exp.contains("W2 external writes"));
        assert!(AgentRole::Explorer.is_read_only());
        assert!(AgentRole::Explorer.default_capability_mask().is_read_only());

        // Planner invariants
        let plan = role_system_prompt(AgentRole::Planner);
        assert!(plan.contains("assumptions"));
        assert!(plan.contains("file targets"));
        assert!(plan.contains("Edge cases"));
        assert!(plan.contains("Verification gates"));
        assert!(plan.contains("Rollback"));
        assert!(AgentRole::Planner.is_read_only());
        assert!(AgentRole::Planner.default_capability_mask().is_read_only());

        // Worker invariants
        let work = role_system_prompt(AgentRole::Worker);
        assert!(work.contains("minimal, targeted diffs"));
        assert!(work.contains("verification gates"));
        assert!(work.contains("commands run"));
        assert!(work.contains("NEVER perform W2 external writes"));
        assert!(!AgentRole::Worker.is_read_only());
        assert!(
            AgentRole::Worker
                .default_capability_mask()
                .allows_w1_local()
        );
        assert!(
            !AgentRole::Worker
                .default_capability_mask()
                .allows_propose_draft()
        );

        // Independent Critic invariants
        let crit = role_system_prompt(AgentRole::Critic);
        assert!(crit.contains("strict"));
        assert!(crit.contains("read-only"));
        assert!(crit.contains("NEVER trust self-reports"));
        assert!(crit.contains("High, Medium, or Low"));
        assert!(crit.contains("SAFE TO MERGE"));
        assert!(crit.contains("NEEDS CHANGES"));
        assert!(crit.contains("CriticVerdict"));
        assert!(AgentRole::Critic.is_read_only());
        assert!(AgentRole::Critic.requires_strict_execution());
        assert!(AgentRole::Critic.default_capability_mask().is_read_only());
    }

    #[test]
    fn composed_role_prompts_embed_contract_objective_and_steering() {
        let exp = compose_explorer_prompt("find WAL writers", &["check storage crate".into()]);
        assert!(exp.starts_with(EXPLORER_SYSTEM_PROMPT));
        assert!(exp.contains("find WAL writers"));
        assert!(exp.contains("check storage crate"));

        let plan = compose_planner_prompt("plan migration 0009", &[]);
        assert!(plan.starts_with(PLANNER_SYSTEM_PROMPT));
        assert!(plan.contains("plan migration 0009"));

        let worker = compose_worker_prompt("patch parser", &["keep diff minimal".into()]);
        assert!(worker.starts_with(WORKER_SYSTEM_PROMPT));
        assert!(worker.contains("patch parser"));
        assert!(worker.contains("keep diff minimal"));

        let critic = compose_critic_prompt(
            ModelFamily::Claude,
            ModelFamily::Gemini,
            1,
            "verify compaction fallback",
            "claimed tests pass",
        );
        assert!(critic.starts_with(CRITIC_SYSTEM_PROMPT));
        assert!(critic.contains("critic_family=Claude"));
        assert!(critic.contains("generator_family=Gemini"));
        assert!(critic.contains("SAFE TO MERGE"));
        assert!(critic.contains("NEEDS CHANGES"));
        assert!(critic.contains("\"verdict\":\"pass\""));
        assert!(critic.contains("\"verdict\":\"revise\""));
        assert!(critic.contains("\"verdict\":\"escalate_to_user\""));
    }
}
