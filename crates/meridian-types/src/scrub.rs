use regex::Regex;
use std::sync::OnceLock;

struct BuiltinPatterns {
    patterns: Vec<(&'static str, Regex)>,
}

fn builtin_patterns() -> &'static BuiltinPatterns {
    static CELL: OnceLock<BuiltinPatterns> = OnceLock::new();
    CELL.get_or_init(|| {
        let specs: &[(&str, &str)] = &[
            (
                "pem_private_key",
                r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----",
            ),
            ("anthropic_key", r"\bsk-ant-[A-Za-z0-9_\-]{12,}\b"),
            ("openai_key", r"\bsk-(?:proj-)?[A-Za-z0-9_\-]{20,}\b"),
            ("slack_token", r"\bxox[bpas]-[A-Za-z0-9\-]{10,}\b"),
            (
                "github_token",
                r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}\b",
            ),
            ("aws_access_key", r"\bAKIA[0-9A-Z]{16}\b"),
            ("bearer_token", r"(?i)\bBearer\s+[A-Za-z0-9_\-\.=+/]{16,}"),
        ];
        let patterns = specs
            .iter()
            .map(|(kind, pat)| (*kind, Regex::new(pat).expect("valid scrubber regex")))
            .collect();
        BuiltinPatterns { patterns }
    })
}

/// Deterministic secret scrubber redacting credentials, keys, bearer tokens, and registered exact secrets
/// before storage or model ingestion (docs/DESIGN.md §9.4).
#[derive(Debug, Clone, Default)]
pub struct SecretScrubber {
    exact_secrets: Vec<String>,
}

impl SecretScrubber {
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers an exact runtime secret (e.g., loaded mcp-mux bearer token or DST canary)
    /// so it is guaranteed never to leak verbatim.
    pub fn register_secret(&mut self, secret: impl Into<String>) {
        let s = secret.into();
        if s.len() >= 6 && !self.exact_secrets.iter().any(|x| x == &s) {
            self.exact_secrets.push(s);
        }
    }

    pub fn scrub(&self, input: &str) -> String {
        let mut out = input.to_string();

        // First redact exact registered secrets (including loaded bearer tokens & DST canaries)
        for secret in &self.exact_secrets {
            if out.contains(secret.as_str()) {
                let tag = format_redaction("exact_secret", secret.as_bytes());
                out = out.replace(secret.as_str(), &tag);
            }
        }

        // Then apply built-in secret patterns
        for (kind, re) in &builtin_patterns().patterns {
            if re.is_match(&out) {
                out = re
                    .replace_all(&out, |caps: &regex::Captures<'_>| {
                        format_redaction(kind, caps[0].as_bytes())
                    })
                    .into_owned();
            }
        }

        out
    }
}

fn format_redaction(kind: &str, matched: &[u8]) -> String {
    let hash = blake3::hash(matched);
    let hex_prefix = &hash.to_hex()[..8];
    format!("[REDACTED:{kind}:{hex_prefix}]")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scrubs_known_secret_formats_and_exact_canaries() {
        let mut scrubber = SecretScrubber::new();
        scrubber.register_secret("canary-super-secret-token-998877");

        let raw = "Authorization: Bearer abcdefghijklmnopqrstuvwxyz123456\n\
                   sk-ant-api03-1234567890abcdef\n\
                   AKIAIOSFODNN7EXAMPLE\n\
                   xoxb-1234567890-abcdef12345\n\
                   canary-super-secret-token-998877";
        let scrubbed = scrubber.scrub(raw);

        assert!(!scrubbed.contains("abcdefghijklmnopqrstuvwxyz"));
        assert!(!scrubbed.contains("sk-ant-"));
        assert!(!scrubbed.contains("AKIAIOSFODNN7EXAMPLE"));
        assert!(!scrubbed.contains("xoxb-"));
        assert!(!scrubbed.contains("canary-super-secret-token-998877"));
        assert!(scrubbed.contains("[REDACTED:exact_secret:"));
        assert!(scrubbed.contains("[REDACTED:bearer_token:"));
        assert!(scrubbed.contains("[REDACTED:anthropic_key:"));
        assert!(scrubbed.contains("[REDACTED:aws_access_key:"));
        assert!(scrubbed.contains("[REDACTED:slack_token:"));
    }
}
