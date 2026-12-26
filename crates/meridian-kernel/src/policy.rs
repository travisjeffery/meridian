use meridian_types::{
    CapabilityClass, LeaseId, SecurityLayer, TimestampMs, is_forbidden_server, is_high_risk_action,
    normalize_server_name,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyDecision {
    Allow,
    StageForApproval {
        high_risk: bool,
    },
    Deny {
        rule: String,
        security_violation: Option<SecurityViolationInfo>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecurityViolationInfo {
    pub attempted_server: String,
    pub attempted_tool: String,
    pub rule: String,
    pub layer: SecurityLayer,
}

/// Narrowly scoped standing capability lease (docs/DESIGN.md §9.3).
/// Never permitted for `admitter`, `deployer`, or high-risk destructive actions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CapabilityLeaseRecord {
    pub lease_id: LeaseId,
    pub server: String,
    pub tool_pattern: String,
    pub scope_json: String,
    pub max_uses: u32,
    pub used_count: u32,
    pub expires_at_ms: TimestampMs,
    pub revoked: bool,
    pub created_at_ms: TimestampMs,
}

impl CapabilityLeaseRecord {
    pub fn is_active(&self, now_ms: TimestampMs) -> bool {
        !self.revoked && self.used_count < self.max_uses && now_ms < self.expires_at_ms
    }

    pub fn matches(&self, server: &str, tool: &str, now_ms: TimestampMs) -> bool {
        if !self.is_active(now_ms) {
            return false;
        }
        let norm_srv = normalize_server_name(server);
        if is_forbidden_server(&norm_srv)
            || norm_srv == "quartermaster"
            || is_high_risk_action(&norm_srv, tool)
        {
            return false;
        }
        if normalize_server_name(&self.server) != norm_srv {
            return false;
        }
        let pat = self.tool_pattern.trim().to_ascii_lowercase();
        let t = tool.trim().to_ascii_lowercase();
        if pat == "*" || pat == t {
            return true;
        }
        if let Some(prefix) = pat.strip_suffix('*') {
            return t.starts_with(prefix);
        }
        false
    }
}

/// Deterministic Rust CapabilityGuard (never delegates authorization to the LLM).
#[derive(Debug, Clone)]
pub struct CapabilityGuard {
    allowed_servers: BTreeSet<String>,
    read_only_mode: bool,
}

impl CapabilityGuard {
    pub fn new(allowed_servers: BTreeSet<String>, read_only_mode: bool) -> Self {
        Self {
            allowed_servers,
            read_only_mode,
        }
    }

    /// Evaluates a tool invocation at Layer 3 (tool-call layer).
    pub fn check_tool_call(
        &self,
        server: &str,
        tool: &str,
        cap: CapabilityClass,
    ) -> PolicyDecision {
        // Layer 3 hard exclusion: admitter is permanently forbidden under every possible encoding.
        if is_forbidden_server(server) || is_forbidden_server(tool) {
            let rule = "admitter_hard_excluded_layer3_tool_call".to_string();
            return PolicyDecision::Deny {
                rule: rule.clone(),
                security_violation: Some(SecurityViolationInfo {
                    attempted_server: server.to_string(),
                    attempted_tool: tool.to_string(),
                    rule,
                    layer: SecurityLayer::ToolCall,
                }),
            };
        }

        if cap == CapabilityClass::XForbidden {
            let rule = "capability_x_forbidden".to_string();
            return PolicyDecision::Deny {
                rule: rule.clone(),
                security_violation: Some(SecurityViolationInfo {
                    attempted_server: server.to_string(),
                    attempted_tool: tool.to_string(),
                    rule,
                    layer: SecurityLayer::ToolCall,
                }),
            };
        }

        let norm_server = normalize_server_name(server);
        if norm_server == "quartermaster" {
            let norm_tool = tool.trim().to_ascii_lowercase();
            return match norm_tool.as_str() {
                "catchup" | "tasks" | "task" if cap.is_read_only() => PolicyDecision::Allow,
                "dispatch" if cap == CapabilityClass::W2WriteExternal => {
                    if self.read_only_mode {
                        PolicyDecision::Deny {
                            rule: "read_only_mode_blocks_external_write".to_string(),
                            security_violation: None,
                        }
                    } else {
                        PolicyDecision::StageForApproval { high_risk: false }
                    }
                }
                _ => {
                    let rule = format!("quartermaster_action_not_allowlisted:{norm_tool}");
                    PolicyDecision::Deny {
                        rule: rule.clone(),
                        security_violation: Some(SecurityViolationInfo {
                            attempted_server: server.to_string(),
                            attempted_tool: tool.to_string(),
                            rule,
                            layer: SecurityLayer::ToolCall,
                        }),
                    }
                }
            };
        }
        if norm_server != "meridian" && !self.allowed_servers.contains(&norm_server) {
            let rule = format!("server_not_in_allowlist:{norm_server}");
            return PolicyDecision::Deny {
                rule: rule.clone(),
                security_violation: Some(SecurityViolationInfo {
                    attempted_server: server.to_string(),
                    attempted_tool: tool.to_string(),
                    rule,
                    layer: SecurityLayer::ToolCall,
                }),
            };
        }

        if cap.is_read_only() || cap == CapabilityClass::W1WriteLocal {
            if self.read_only_mode && !cap.is_read_only() {
                return PolicyDecision::Deny {
                    rule: "read_only_mode_blocks_local_write".to_string(),
                    security_violation: None,
                };
            }
            return PolicyDecision::Allow;
        }

        // W2WriteExternal:
        // - In read_only_mode (lockdown / Sprint 1 mode), cleanly block outright.
        // - In Sprint 2 Draft-Before-Send mode, NEVER auto-execute; always stage an OutboxIntent!
        if self.read_only_mode {
            return PolicyDecision::Deny {
                rule: "read_only_mode_blocks_external_write".to_string(),
                security_violation: None,
            };
        }

        PolicyDecision::StageForApproval {
            high_risk: is_high_risk_action(&norm_server, tool),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meridian_types::DEFAULT_ALLOWED_SERVERS;

    fn guard(read_only: bool) -> CapabilityGuard {
        let allowed = DEFAULT_ALLOWED_SERVERS
            .iter()
            .map(|s| (*s).to_string())
            .collect();
        CapabilityGuard::new(allowed, read_only)
    }

    #[test]
    fn layer3_blocks_admitter_and_emits_security_violation() {
        for ro in [true, false] {
            let g = guard(ro);
            match g.check_tool_call(
                "admitter",
                "request_access",
                CapabilityClass::R2ReadExternal,
            ) {
                PolicyDecision::Deny {
                    security_violation: Some(v),
                    ..
                } => {
                    assert_eq!(v.layer, SecurityLayer::ToolCall);
                    assert_eq!(v.attempted_server, "admitter");
                }
                other => panic!("expected security violation deny, got {other:?}"),
            }
        }
    }

    #[test]
    fn read_only_lockdown_blocks_w2_writes_cleanly() {
        let g = guard(true);
        match g.check_tool_call(
            "slack",
            "conversations_add_message",
            CapabilityClass::W2WriteExternal,
        ) {
            PolicyDecision::Deny {
                rule,
                security_violation: None,
            } => {
                assert!(rule.contains("read_only_mode"));
            }
            other => panic!("expected clean W2 block, got {other:?}"),
        }
    }

    #[test]
    fn sprint2_stages_w2_writes_and_flags_high_risk() {
        let g = guard(false);
        assert_eq!(
            g.check_tool_call(
                "slack",
                "conversations_add_message",
                CapabilityClass::W2WriteExternal
            ),
            PolicyDecision::StageForApproval { high_risk: false }
        );
        assert_eq!(
            g.check_tool_call(
                "deployer",
                "applyProvision",
                CapabilityClass::W2WriteExternal
            ),
            PolicyDecision::StageForApproval { high_risk: true }
        );
    }

    #[test]
    fn allows_r2_read_on_permitted_server() {
        let g = guard(false);
        assert_eq!(
            g.check_tool_call("kubernetes", "pods_list", CapabilityClass::R2ReadExternal),
            PolicyDecision::Allow
        );
    }

    #[test]
    fn standing_lease_never_matches_deployer_or_high_risk() {
        let lease = CapabilityLeaseRecord {
            lease_id: LeaseId::from_parts(1_000, 1),
            server: "linear".to_string(),
            tool_pattern: "*".to_string(),
            scope_json: "{}".to_string(),
            max_uses: 5,
            used_count: 0,
            expires_at_ms: 10_000,
            revoked: false,
            created_at_ms: 1_000,
        };
        assert!(lease.matches("linear", "PostComment", 2_000));
        assert!(!lease.matches("linear", "DeleteIssue", 2_000));
        assert!(!lease.matches("linear", "PostComment", 10_000));
    }
}
