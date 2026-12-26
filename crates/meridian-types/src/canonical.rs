use crate::{CasHash, ThreadId};
use serde_json::Value;

/// Deterministic RFC 8785 (JCS) canonical JSON serialization.
/// Sorts object keys by UTF-16 code units, removes whitespace, and formats values deterministically
/// so BLAKE3 payload hashes and idempotency keys are byte-identical across runtimes.
pub fn canonical_json_string(value: &Value) -> String {
    let mut out = String::new();
    write_canonical_value(value, &mut out);
    out
}

pub fn canonical_json_bytes(value: &Value) -> Vec<u8> {
    canonical_json_string(value).into_bytes()
}

/// Parses a JSON string and returns `(canonical_json_string, payload_blake3)`.
pub fn canonicalize_json_str(raw: &str) -> Result<(String, CasHash), serde_json::Error> {
    let val: Value = serde_json::from_str(raw)?;
    let canon = canonical_json_string(&val);
    let hash = CasHash::from_bytes(canon.as_bytes());
    Ok((canon, hash))
}

fn write_canonical_value(value: &Value, out: &mut String) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                out.push_str(&i.to_string());
            } else if let Some(u) = n.as_u64() {
                out.push_str(&u.to_string());
            } else if let Some(f) = n.as_f64() {
                if f == 0.0 {
                    out.push('0');
                } else {
                    out.push_str(&n.to_string());
                }
            } else {
                out.push_str(&n.to_string());
            }
        }
        Value::String(s) => {
            out.push_str(&serde_json::to_string(s).expect("string json serialization cannot fail"));
        }
        Value::Array(items) => {
            out.push('[');
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                write_canonical_value(item, out);
            }
            out.push(']');
        }
        Value::Object(map) => {
            // RFC 8785 §3.2.3: sort object keys by UTF-16 code units
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            entries.sort_by(|(a, _), (b, _)| a.encode_utf16().cmp(b.encode_utf16()));
            out.push('{');
            for (idx, (k, v)) in entries.into_iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                out.push_str(
                    &serde_json::to_string(k).expect("object key json serialization cannot fail"),
                );
                out.push(':');
                write_canonical_value(v, out);
            }
            out.push('}');
        }
    }
}

/// Content-addressed idempotency key derivation (docs/DESIGN.md §6.5).
pub fn derive_idempotency_key(
    thread_id: ThreadId,
    server: &str,
    tool_name: &str,
    canonical_args_json: &[u8],
    intent_nonce: u64,
) -> [u8; 32] {
    let mut h = blake3::Hasher::new();
    h.update(b"meridian.idempotency.v1\0");
    h.update(&thread_id.as_bytes());
    h.update(b"\0");
    h.update(server.as_bytes());
    h.update(b"\0");
    h.update(tool_name.as_bytes());
    h.update(b"\0");
    h.update(canonical_args_json);
    h.update(&intent_nonce.to_be_bytes());
    *h.finalize().as_bytes()
}

/// Returns true if the external action requires WebAuthn passkey step-up confirmation
/// and cannot be delegated via a standing capability lease (docs/DESIGN.md §9.3, §9.5).
pub fn is_high_risk_action(server: &str, tool_name: &str) -> bool {
    let s = server.trim().to_ascii_lowercase();
    let t = tool_name.trim().to_ascii_lowercase();
    if s == "deployer" {
        return true;
    }
    const HIGH_RISK_SUBSTRINGS: &[&str] = &[
        "delete",
        "remove",
        "retire",
        "merge",
        "apply",
        "provision",
        "destroy",
        "drop",
        "purge",
        "terminate",
        "reboot",
        "reset",
    ];
    HIGH_RISK_SUBSTRINGS.iter().any(|kw| t.contains(kw))
}

/// Returns true if the remote API natively honors a client-supplied idempotency key on retries.
pub fn supports_remote_idempotency_key(server: &str, tool_name: &str) -> bool {
    let s = server.trim().to_ascii_lowercase();
    let t = tool_name.trim().to_ascii_lowercase();
    // Conservative default: external side effects like Slack/Linear/Notion/Deployer are treated as
    // non-idempotent unless explicitly known to honor idempotency keys.
    matches!(
        (s.as_str(), t.as_str()),
        ("deployer", "createdrreadinessrun") | ("unifi", "set_firewall_rule")
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn canonical_json_is_key_order_independent() {
        let a = json!({
            "z": 1,
            "a": { "d": true, "b": [3, 2, 1] },
            "m": "hello"
        });
        let b = json!({
            "m": "hello",
            "a": { "b": [3, 2, 1], "d": true },
            "z": 1
        });
        assert_eq!(canonical_json_string(&a), canonical_json_string(&b));
        assert_eq!(
            CasHash::from_bytes(&canonical_json_bytes(&a)),
            CasHash::from_bytes(&canonical_json_bytes(&b))
        );
    }

    #[test]
    fn idempotency_key_binds_all_fields() {
        let tid = ThreadId::from_parts(1_700_000_000_000, 1);
        let k1 = derive_idempotency_key(tid, "slack", "conversations_add_message", b"{}", 1);
        let k2 = derive_idempotency_key(tid, "slack", "conversations_add_message", b"{}", 1);
        let k3 = derive_idempotency_key(tid, "slack", "conversations_add_message", b"{}", 2);
        assert_eq!(k1, k2);
        assert_ne!(k1, k3);
    }

    #[test]
    fn classifies_high_risk_actions() {
        assert!(is_high_risk_action("deployer", "applyProvision"));
        assert!(is_high_risk_action("linear", "DeleteIssue"));
        assert!(is_high_risk_action("linear", "MergePullRequest"));
        assert!(!is_high_risk_action("slack", "conversations_add_message"));
        assert!(!is_high_risk_action("linear", "PostComment"));
    }
}
