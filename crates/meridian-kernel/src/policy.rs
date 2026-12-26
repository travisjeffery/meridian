use meridian_types::{CapabilityClass, SecurityLayer, is_forbidden_server, normalize_server_name};
use std::collections::BTreeSet;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyDecision {
    Allow,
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

        // Sprint 1: strictly read-only. All W2 external writes (and W1 external mutations) are blocked cleanly.
        if self.read_only_mode && !cap.is_read_only() {
            return PolicyDecision::Deny {
                rule: "sprint1_read_only_blocks_external_write_until_sprint2_outbox".to_string(),
                security_violation: None,
            };
        }

        PolicyDecision::Allow
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meridian_types::DEFAULT_ALLOWED_SERVERS;

    fn guard() -> CapabilityGuard {
        let allowed = DEFAULT_ALLOWED_SERVERS
            .iter()
            .map(|s| (*s).to_string())
            .collect();
        CapabilityGuard::new(allowed, true)
    }

    #[test]
    fn layer3_blocks_admitter_and_emits_security_violation() {
        let g = guard();
        match g.check_tool_call("admitter", "request_access", CapabilityClass::R2ReadExternal) {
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

    #[test]
    fn sprint1_blocks_w2_writes_cleanly_without_panic() {
        let g = guard();
        match g.check_tool_call(
            "slack",
            "conversations_add_message",
            CapabilityClass::W2WriteExternal,
        ) {
            PolicyDecision::Deny {
                rule,
                security_violation: None,
            } => {
                assert!(rule.contains("sprint1_read_only"));
            }
            other => panic!("expected clean W2 block, got {other:?}"),
        }
    }

    #[test]
    fn allows_r2_read_on_permitted_server() {
        let g = guard();
        assert_eq!(
            g.check_tool_call("kubernetes", "pods_list", CapabilityClass::R2ReadExternal),
            PolicyDecision::Allow
        );
    }
}
