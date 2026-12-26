use meridian_types::{CasHash, TimestampMs};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// Compiled prompt payload organized as an immutable Merkle Prefix Chain (docs/DESIGN.md §7.5).
/// Tiers 0..=2 never contain live clocks or volatile tail metadata so KV-cache prefixes stay byte-identical.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompiledContext {
    pub tier0_system: String,
    pub tier1_session: String,
    pub tier2_history: String,
    pub tier3_ephemeral: String,
    pub prefix_hash_t0: CasHash,
    pub prefix_hash_t1: CasHash,
    pub prefix_hash_t2: CasHash,
    pub prompt_cas_hash: CasHash,
    pub full_prompt: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryEntry {
    pub role: String,
    pub content: String,
}

pub struct MerkleContextBuilder;

impl MerkleContextBuilder {
    pub fn build(
        allowed_servers: &BTreeSet<String>,
        mounted_tools: &[String],
        history: &[HistoryEntry],
        steers: &[String],
        current_user_message: &str,
        now_ms: TimestampMs,
    ) -> CompiledContext {
        // Tier 0: Frozen System Prefix (strictly deterministic, no timestamps or UUIDs)
        let server_list = allowed_servers
            .iter()
            .cloned()
            .collect::<Vec<_>>()
            .join(", ");
        let tier0_system = format!(
            "You are Meridian, a local-first personal AI assistant.\n\
             Safety Contract (Sprint 2 — Draft-Before-Send & Isolated Workers):\n\
             - External writes (W2_WriteExternal) NEVER execute directly; they stage payload-hashed drafts for human approval.\n\
             - High-risk writes require WebAuthn passkey step-up confirmation bound to the payload BLAKE3 hash.\n\
             - The 'admitter' server is permanently excluded across all layers.\n\
             - Permitted MCP servers: {server_list}.\n\
             Respond clearly, concisely, and accurately in Markdown."
        );

        // Tier 1: Monotonically appended session mounted tools/skills
        let tier1_session = if mounted_tools.is_empty() {
            "Mounted Tools: (none)".to_string()
        } else {
            format!("Mounted Tools:\n{}", mounted_tools.join("\n"))
        };

        // Tier 2: Append-only conversation history spine
        let mut tier2_history = String::new();
        for entry in history {
            tier2_history.push_str(&format!("[{}]: {}\n", entry.role, entry.content));
        }

        // Tier 3: Ephemeral tail (timestamp, steers, active user turn)
        let mut tier3_ephemeral = format!("TimestampMs: {now_ms}\n");
        if !steers.is_empty() {
            tier3_ephemeral.push_str("Active Steering Directives:\n");
            for s in steers {
                tier3_ephemeral.push_str("- ");
                tier3_ephemeral.push_str(s);
                tier3_ephemeral.push('\n');
            }
        }
        tier3_ephemeral.push_str("User:\n");
        tier3_ephemeral.push_str(current_user_message);

        // Merkle prefix chain hashes: H_i = BLAKE3(H_{i-1} || tier_tag || bytes)
        let prefix_hash_t0 = chain_hash(None, b"tier0", tier0_system.as_bytes());
        let prefix_hash_t1 = chain_hash(Some(&prefix_hash_t0), b"tier1", tier1_session.as_bytes());
        let prefix_hash_t2 = chain_hash(Some(&prefix_hash_t1), b"tier2", tier2_history.as_bytes());

        let full_prompt = format!(
            "{tier0_system}\n\n{tier1_session}\n\n{}\n{tier3_ephemeral}",
            if tier2_history.is_empty() {
                "Conversation History: (new thread)".to_string()
            } else {
                format!("Conversation History:\n{tier2_history}")
            }
        );
        let prompt_cas_hash = CasHash::from_bytes(full_prompt.as_bytes());

        CompiledContext {
            tier0_system,
            tier1_session,
            tier2_history,
            tier3_ephemeral,
            prefix_hash_t0,
            prefix_hash_t1,
            prefix_hash_t2,
            prompt_cas_hash,
            full_prompt,
        }
    }
}

fn chain_hash(parent: Option<&CasHash>, tag: &[u8], body: &[u8]) -> CasHash {
    let mut h = blake3::Hasher::new();
    if let Some(p) = parent {
        h.update(p.as_bytes());
    }
    h.update(b"\0");
    h.update(tag);
    h.update(b"\0");
    h.update(body);
    CasHash(*h.finalize().as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;
    use meridian_types::DEFAULT_ALLOWED_SERVERS;

    #[test]
    fn merkle_prefixes_t0_t1_t2_are_invariant_across_timestamps() {
        let allowed: BTreeSet<String> = DEFAULT_ALLOWED_SERVERS
            .iter()
            .map(|s| (*s).to_string())
            .collect();
        let history = vec![HistoryEntry {
            role: "user".to_string(),
            content: "hello".to_string(),
        }];
        let c1 = MerkleContextBuilder::build(&allowed, &[], &history, &[], "next?", 1_000);
        let c2 = MerkleContextBuilder::build(&allowed, &[], &history, &[], "different?", 999_999);

        assert_eq!(c1.prefix_hash_t0, c2.prefix_hash_t0);
        assert_eq!(c1.prefix_hash_t1, c2.prefix_hash_t1);
        assert_eq!(c1.prefix_hash_t2, c2.prefix_hash_t2);
        assert_ne!(c1.prompt_cas_hash, c2.prompt_cas_hash);
    }
}
