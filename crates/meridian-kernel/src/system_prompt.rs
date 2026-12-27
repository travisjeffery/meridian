use crate::compaction::estimate_tokens_str;
use crate::context::render_tier0_system;
use meridian_types::CasHash;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::fs::File;
use std::io::{ErrorKind, Read};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

/// Load outcome for `system_prompt_file`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SystemPromptLoadState {
    /// `system_prompt_file` is unset; Meridian uses the built-in default Tier-0 prompt.
    Default,
    /// Custom prompt file loaded cleanly within both the byte cap and Tier-0 token budget.
    Loaded,
    /// Configured file does not exist; runtime warns and falls back to the built-in default.
    Missing,
    /// Configured file is unreadable, not a regular file, or invalid UTF-8; runtime warns and falls back.
    Unreadable,
    /// Configured file is empty or whitespace-only; runtime warns and falls back.
    Empty,
    /// Configured file exceeds `system_prompt_max_bytes`; rejected and falls back.
    OverSizeCap,
    /// Configured file would push Tier-0 at or above `TIER0_MAX_TOKENS`; rejected and falls back.
    OverTier0Budget,
}

impl SystemPromptLoadState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Default => "default",
            Self::Loaded => "loaded",
            Self::Missing => "missing",
            Self::Unreadable => "unreadable",
            Self::Empty => "empty",
            Self::OverSizeCap => "over_size_cap",
            Self::OverTier0Budget => "over_tier0_budget",
        }
    }

    /// True when `--check-config` / `mrd doctor` should report a hard error (note: daemon runtime
    /// still warns and falls back to the built-in default rather than crashing).
    pub fn is_check_failure(self) -> bool {
        matches!(
            self,
            Self::Unreadable | Self::OverSizeCap | Self::OverTier0Budget
        )
    }

    /// True when `--check-config` / `mrd doctor` should emit a non-fatal warning.
    pub fn is_check_warning(self) -> bool {
        matches!(self, Self::Missing | Self::Empty)
    }
}

/// Content-free status metadata safe for `/api/v1/health`, `mrd status`, and `mrd doctor`.
/// Never exposes the prompt body text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SystemPromptMetadata {
    pub system_prompt_file: Option<String>,
    pub system_prompt_loaded: bool,
    pub system_prompt_bytes: usize,
    pub system_prompt_estimated_tokens: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub system_prompt_blake3: Option<String>,
    pub state: SystemPromptLoadState,
    pub tier0_tokens: u64,
    pub tier0_max_tokens: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub warning: Option<String>,
}

/// Filesystem fingerprint used to detect edits atomically between turns without re-reading
/// unchanged files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileFingerprint {
    pub exists: bool,
    pub is_file: bool,
    pub len: u64,
    pub mtime_ns: i128,
    pub inode: u64,
}

/// Loaded (or fallback) custom system prompt snapshot cached by `AtlasServices`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadedSystemPrompt {
    pub configured_path: Option<PathBuf>,
    pub state: SystemPromptLoadState,
    pub content: Option<String>,
    pub bytes: usize,
    pub estimated_tokens: u64,
    pub content_blake3: Option<String>,
    pub tier0_tokens: u64,
    pub tier0_max_tokens: u64,
    pub warning: Option<String>,
    pub fingerprint: Option<FileFingerprint>,
}

impl LoadedSystemPrompt {
    pub fn is_loaded(&self) -> bool {
        self.state == SystemPromptLoadState::Loaded && self.content.is_some()
    }

    pub fn content_str(&self) -> Option<&str> {
        if self.is_loaded() {
            self.content.as_deref()
        } else {
            None
        }
    }

    /// Returns content-free observability metadata suitable for `/api/v1/health` and `mrd doctor`.
    pub fn metadata(&self) -> SystemPromptMetadata {
        SystemPromptMetadata {
            system_prompt_file: self
                .configured_path
                .as_ref()
                .map(|p| p.display().to_string()),
            system_prompt_loaded: self.is_loaded(),
            system_prompt_bytes: self.bytes,
            system_prompt_estimated_tokens: self.estimated_tokens,
            system_prompt_blake3: self.content_blake3.clone(),
            state: self.state,
            tier0_tokens: self.tier0_tokens,
            tier0_max_tokens: self.tier0_max_tokens,
            warning: self.warning.clone(),
        }
    }

    /// Returns true if the configured file's filesystem fingerprint changed since this snapshot
    /// was loaded (used for zero-read fast-path change checks between turns).
    pub fn file_changed_on_disk(&self) -> bool {
        let Some(ref path) = self.configured_path else {
            return false;
        };
        let current = stat_file_fingerprint(path);
        match (self.fingerprint, current) {
            (Some(prev), Some(now)) => prev != now,
            _ => true,
        }
    }
}

/// Stats `path` for atomic between-turn change detection.
pub fn stat_file_fingerprint(path: &Path) -> Option<FileFingerprint> {
    match std::fs::metadata(path) {
        Ok(meta) => {
            let mtime_ns = meta
                .modified()
                .ok()
                .map(|t| match t.duration_since(UNIX_EPOCH) {
                    Ok(d) => d.as_nanos() as i128,
                    Err(e) => -(e.duration().as_nanos() as i128),
                })
                .unwrap_or(0);
            #[cfg(unix)]
            let inode = std::os::unix::fs::MetadataExt::ino(&meta);
            #[cfg(not(unix))]
            let inode = 0;
            Some(FileFingerprint {
                exists: true,
                is_file: meta.is_file(),
                len: meta.len(),
                mtime_ns,
                inode,
            })
        }
        Err(e) if e.kind() == ErrorKind::NotFound => Some(FileFingerprint {
            exists: false,
            is_file: false,
            len: 0,
            mtime_ns: 0,
            inode: 0,
        }),
        Err(_) => None,
    }
}

/// Loads and validates `system_prompt_file` against both `max_bytes` and the compiled Tier-0
/// token budget (`tier0_max_tokens`), falling back cleanly to the built-in default on any error.
///
/// Over-cap and over-budget files are rejected (not truncated) so partial policy text is never
/// silently injected into Tier 0.
pub fn load_system_prompt(
    path: Option<&Path>,
    max_bytes: usize,
    allowed_servers: &BTreeSet<String>,
    skill_catalog_block: Option<&str>,
    tier0_max_tokens: u64,
) -> LoadedSystemPrompt {
    let default_render =
        render_tier0_system(allowed_servers, skill_catalog_block, None, tier0_max_tokens);

    let Some(path) = path else {
        return LoadedSystemPrompt {
            configured_path: None,
            state: SystemPromptLoadState::Default,
            content: None,
            bytes: 0,
            estimated_tokens: 0,
            content_blake3: None,
            tier0_tokens: default_render.tokens,
            tier0_max_tokens,
            warning: None,
            fingerprint: None,
        };
    };

    let configured_path = Some(path.to_path_buf());
    let fingerprint = stat_file_fingerprint(path);

    let fallback = |state: SystemPromptLoadState, warning: String| LoadedSystemPrompt {
        configured_path: configured_path.clone(),
        state,
        content: None,
        bytes: 0,
        estimated_tokens: 0,
        content_blake3: None,
        tier0_tokens: default_render.tokens,
        tier0_max_tokens,
        warning: Some(warning),
        fingerprint,
    };

    let meta = match std::fs::metadata(path) {
        Ok(m) => m,
        Err(e) if e.kind() == ErrorKind::NotFound => {
            return fallback(
                SystemPromptLoadState::Missing,
                format!(
                    "system_prompt_file '{}' not found; falling back to built-in default",
                    path.display()
                ),
            );
        }
        Err(e) => {
            return fallback(
                SystemPromptLoadState::Unreadable,
                format!(
                    "unable to read metadata for system_prompt_file '{}': {e}; falling back to built-in default",
                    path.display()
                ),
            );
        }
    };

    if !meta.is_file() {
        return fallback(
            SystemPromptLoadState::Unreadable,
            format!(
                "system_prompt_file '{}' is not a regular file; falling back to built-in default",
                path.display()
            ),
        );
    }

    if meta.len() > max_bytes as u64 {
        return fallback(
            SystemPromptLoadState::OverSizeCap,
            format!(
                "system_prompt_file '{}' is {} bytes (exceeds system_prompt_max_bytes={}); rejecting and falling back to built-in default",
                path.display(),
                meta.len(),
                max_bytes
            ),
        );
    }

    let file = match File::open(path) {
        Ok(f) => f,
        Err(e) => {
            return fallback(
                SystemPromptLoadState::Unreadable,
                format!(
                    "unable to open system_prompt_file '{}': {e}; falling back to built-in default",
                    path.display()
                ),
            );
        }
    };

    let mut raw_bytes = Vec::with_capacity((meta.len() as usize).min(max_bytes));
    let cap_plus_one = (max_bytes as u64).saturating_add(1);
    if let Err(e) = file.take(cap_plus_one).read_to_end(&mut raw_bytes) {
        return fallback(
            SystemPromptLoadState::Unreadable,
            format!(
                "unable to read system_prompt_file '{}': {e}; falling back to built-in default",
                path.display()
            ),
        );
    }

    if raw_bytes.len() > max_bytes {
        return fallback(
            SystemPromptLoadState::OverSizeCap,
            format!(
                "system_prompt_file '{}' exceeds system_prompt_max_bytes={}; rejecting and falling back to built-in default",
                path.display(),
                max_bytes
            ),
        );
    }

    let raw_text = match String::from_utf8(raw_bytes) {
        Ok(s) => s,
        Err(e) => {
            return fallback(
                SystemPromptLoadState::Unreadable,
                format!(
                    "system_prompt_file '{}' is not valid UTF-8 ({e}); falling back to built-in default",
                    path.display()
                ),
            );
        }
    };

    let normalized = raw_text.replace("\r\n", "\n");
    let trimmed = normalized.trim();
    if trimmed.is_empty() {
        return fallback(
            SystemPromptLoadState::Empty,
            format!(
                "system_prompt_file '{}' is empty; falling back to built-in default",
                path.display()
            ),
        );
    }

    let rendered = render_tier0_system(
        allowed_servers,
        skill_catalog_block,
        Some(trimmed),
        tier0_max_tokens,
    );
    let prompt_tokens = estimate_tokens_str(trimmed);
    if rendered.operator_instructions_rejected_budget || !rendered.operator_instructions_applied {
        let wrapper_overhead = rendered
            .candidate_tokens
            .saturating_sub(default_render.tokens)
            .saturating_sub(prompt_tokens);
        let remaining = tier0_max_tokens
            .saturating_sub(default_render.tokens)
            .saturating_sub(wrapper_overhead)
            .saturating_sub(1);
        return fallback(
            SystemPromptLoadState::OverTier0Budget,
            format!(
                "system_prompt_file '{}' ({prompt_tokens} est. tokens) pushes Tier-0 to {} tokens (must be < {tier0_max_tokens}; built-in Tier-0 uses {} tokens, ~{remaining} tokens available for custom prompt); rejecting and falling back to built-in default",
                path.display(),
                rendered.candidate_tokens,
                default_render.tokens
            ),
        );
    }

    let content_string = trimmed.to_string();
    let bytes = content_string.len();
    let content_blake3 = Some(CasHash::from_bytes(content_string.as_bytes()).to_hex());

    LoadedSystemPrompt {
        configured_path,
        state: SystemPromptLoadState::Loaded,
        content: Some(content_string),
        bytes,
        estimated_tokens: prompt_tokens,
        content_blake3,
        tier0_tokens: rendered.tokens,
        tier0_max_tokens,
        warning: None,
        fingerprint,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::progressive::{TIER0_MAX_TOKENS, default_allowed_server_set};
    use tempfile::tempdir;

    #[test]
    fn unset_returns_default_and_loaded_reads_valid_file() {
        let allowed = default_allowed_server_set();
        let unset = load_system_prompt(None, 65_536, &allowed, None, TIER0_MAX_TOKENS);
        assert_eq!(unset.state, SystemPromptLoadState::Default);
        assert!(!unset.is_loaded());
        assert_eq!(unset.content, None);
        assert_eq!(unset.bytes, 0);
        assert_eq!(unset.estimated_tokens, 0);
        assert!(unset.tier0_tokens < TIER0_MAX_TOKENS);

        let dir = tempdir().unwrap();
        let p = dir.path().join("system-prompt.md");
        std::fs::write(&p, "  Be direct.\r\nReport times in America/Toronto.  \r\n").unwrap();

        let loaded = load_system_prompt(Some(&p), 65_536, &allowed, None, TIER0_MAX_TOKENS);
        assert_eq!(loaded.state, SystemPromptLoadState::Loaded);
        assert!(loaded.is_loaded());
        assert_eq!(
            loaded.content.as_deref(),
            Some("Be direct.\nReport times in America/Toronto.")
        );
        assert_eq!(loaded.bytes, loaded.content.as_ref().unwrap().len());
        assert!(loaded.estimated_tokens > 0);
        assert!(loaded.content_blake3.is_some());
        assert!(loaded.tier0_tokens < TIER0_MAX_TOKENS);
        assert!(loaded.warning.is_none());

        let meta = loaded.metadata();
        assert!(meta.system_prompt_loaded);
        assert_eq!(meta.system_prompt_bytes, loaded.bytes);
        assert_eq!(meta.system_prompt_estimated_tokens, loaded.estimated_tokens);
        assert_eq!(meta.system_prompt_blake3, loaded.content_blake3);
    }

    #[test]
    fn missing_empty_unreadable_over_cap_and_over_budget_fall_back_safely() {
        let allowed = default_allowed_server_set();
        let dir = tempdir().unwrap();

        // Missing
        let missing_path = dir.path().join("does-not-exist.md");
        let missing = load_system_prompt(
            Some(&missing_path),
            65_536,
            &allowed,
            None,
            TIER0_MAX_TOKENS,
        );
        assert_eq!(missing.state, SystemPromptLoadState::Missing);
        assert!(!missing.is_loaded());
        assert!(missing.state.is_check_warning());
        assert!(!missing.state.is_check_failure());
        assert!(missing.warning.is_some());

        // Empty / whitespace-only
        let empty_path = dir.path().join("empty.md");
        std::fs::write(&empty_path, "   \n\t\r\n  ").unwrap();
        let empty = load_system_prompt(Some(&empty_path), 65_536, &allowed, None, TIER0_MAX_TOKENS);
        assert_eq!(empty.state, SystemPromptLoadState::Empty);
        assert!(!empty.is_loaded());
        assert!(empty.state.is_check_warning());
        assert!(!empty.state.is_check_failure());

        // Directory (unreadable as regular file)
        let dir_path = dir.path().join("subdir");
        std::fs::create_dir(&dir_path).unwrap();
        let not_file =
            load_system_prompt(Some(&dir_path), 65_536, &allowed, None, TIER0_MAX_TOKENS);
        assert_eq!(not_file.state, SystemPromptLoadState::Unreadable);
        assert!(!not_file.is_loaded());
        assert!(not_file.state.is_check_failure());

        // Invalid UTF-8
        let bad_utf8 = dir.path().join("invalid.bin");
        std::fs::write(&bad_utf8, [0xffu8, 0xfe, 0x00, 0x80]).unwrap();
        let unreadable =
            load_system_prompt(Some(&bad_utf8), 65_536, &allowed, None, TIER0_MAX_TOKENS);
        assert_eq!(unreadable.state, SystemPromptLoadState::Unreadable);
        assert!(!unreadable.is_loaded());
        assert!(unreadable.state.is_check_failure());

        // Exceeds byte cap (rejected, not truncated)
        let capped_path = dir.path().join("over-cap.md");
        std::fs::write(&capped_path, "A".repeat(200)).unwrap();
        let over_cap =
            load_system_prompt(Some(&capped_path), 100, &allowed, None, TIER0_MAX_TOKENS);
        assert_eq!(over_cap.state, SystemPromptLoadState::OverSizeCap);
        assert!(!over_cap.is_loaded());
        assert_eq!(over_cap.content, None);
        assert_eq!(over_cap.bytes, 0);
        assert!(over_cap.state.is_check_failure());

        // Within byte cap (64 KiB) but pushes Tier-0 >= TIER0_MAX_TOKENS (rejected, fallback)
        let huge_t0_path = dir.path().join("over-t0.md");
        std::fs::write(&huge_t0_path, "Detailed rule sentence. ".repeat(400)).unwrap();
        let over_t0 = load_system_prompt(
            Some(&huge_t0_path),
            65_536,
            &allowed,
            None,
            TIER0_MAX_TOKENS,
        );
        assert_eq!(over_t0.state, SystemPromptLoadState::OverTier0Budget);
        assert!(!over_t0.is_loaded());
        assert_eq!(over_t0.content, None);
        assert!(over_t0.tier0_tokens < TIER0_MAX_TOKENS);
        assert!(over_t0.state.is_check_failure());
    }

    #[test]
    fn example_system_prompt_file_loads_cleanly_within_tier0_budget() {
        let allowed = default_allowed_server_set();
        let example_path =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config/system-prompt.example.md");
        let loaded = load_system_prompt(
            Some(&example_path),
            65_536,
            &allowed,
            None,
            TIER0_MAX_TOKENS,
        );
        assert_eq!(
            loaded.state,
            SystemPromptLoadState::Loaded,
            "example prompt failed to load: {:?}",
            loaded.warning
        );
        assert!(loaded.is_loaded());
        assert!(
            loaded.tier0_tokens < TIER0_MAX_TOKENS,
            "Tier-0 tokens {} must stay < {TIER0_MAX_TOKENS}",
            loaded.tier0_tokens
        );
        let body = loaded.content.as_deref().unwrap();
        assert!(
            !body
                .to_ascii_lowercase()
                .contains("dangerously-skip-permissions"),
            "example prompt must not contain forbidden agy flag string"
        );
    }
}
