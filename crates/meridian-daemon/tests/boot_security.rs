use std::process::Command;
use tempfile::tempdir;

#[test]
fn meridiand_refuses_boot_when_admitter_in_config() {
    let dir = tempdir().unwrap();
    let cfg_path = dir.path().join("bad.toml");
    std::fs::write(
        &cfg_path,
        r#"
[mcp]
allowed_servers = ["kubernetes", "admitter"]
"#,
    )
    .unwrap();

    let bin = env!("CARGO_BIN_EXE_meridiand");
    let out = Command::new(bin)
        .args(["--check-config", "--config", cfg_path.to_str().unwrap()])
        .output()
        .expect("run meridiand");

    assert!(
        !out.status.success(),
        "meridiand must exit non-zero when admitter is configured"
    );
    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        combined.contains("SecurityPolicyViolation"),
        "expected SecurityPolicyViolation log, got: {combined}"
    );
}

#[test]
fn meridiand_verify_restore_succeeds_under_5s_and_rejects_tampered_backup() {
    let src_dir = tempdir().unwrap();
    let bk_dir = tempdir().unwrap();

    // Seed real SQLite WAL + CAS blob data
    let storage = meridian_storage::Storage::open(src_dir.path()).unwrap();
    let blob = storage
        .put_cas_blob("text/html", b"<h1>Restore Drill Artifact</h1>", 1_000)
        .unwrap();
    let mut state = meridian_kernel::KernelState::with_defaults(88);
    let s1 = meridian_kernel::Kernel::step(
        &mut state,
        meridian_kernel::KernelInput::CreateThread {
            title: "Restore Drill".into(),
            default_tier: meridian_types::ModelTier::T1Balanced,
            harness_kind: meridian_types::HarnessKind::Mock,
        },
        1_000,
    )
    .unwrap();
    storage.commit_events(&s1.events).unwrap();
    let thread_id = s1.events[0].thread_id.unwrap();
    let s2 = meridian_kernel::Kernel::step(
        &mut state,
        meridian_kernel::KernelInput::PublishArtifact {
            thread_id: Some(thread_id),
            turn_id: None,
            title: "Drill Dashboard".into(),
            media_type: "text/html".into(),
            card_kind: None,
            cas_hash: blob.hash,
            raw_bytes: blob.raw_bytes,
            metadata_json: "{}".into(),
            content_bytes: None,
        },
        2_000,
    )
    .unwrap();
    storage.commit_events(&s2.events).unwrap();

    let manifest = storage.backup_to_dir(bk_dir.path(), 3_000).unwrap();
    assert_eq!(manifest.event_count, 2);

    let bin = env!("CARGO_BIN_EXE_meridiand");
    let out = Command::new(bin)
        .args(["--verify-restore", bk_dir.path().to_str().unwrap()])
        .output()
        .expect("run meridiand --verify-restore");
    assert!(
        out.status.success(),
        "verify-restore failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let report: serde_json::Value =
        serde_json::from_slice(&out.stdout).expect("valid JSON restore report");
    assert_eq!(report["manifest_verified"], true);
    assert_eq!(report["projection_match"], true);
    assert_eq!(report["kernel_hydrated"], true);
    assert_eq!(report["sqlite_integrity"], "ok");
    assert!(report["elapsed_ms"].as_u64().unwrap() < 5_000);

    // Tamper with backed-up meridian.db -> --verify-restore must exit non-zero
    let db_file = bk_dir.path().join("meridian.db");
    let mut raw = std::fs::read(&db_file).unwrap();
    let idx = raw.len() - 1;
    raw[idx] ^= 0xFF;
    std::fs::write(&db_file, raw).unwrap();

    let tampered = Command::new(bin)
        .args(["--verify-restore", bk_dir.path().to_str().unwrap()])
        .output()
        .expect("run tampered verify-restore");
    assert!(
        !tampered.status.success(),
        "verify-restore must fail on tampered backup"
    );
}

fn parse_systemd_service_directives(
    content: &str,
) -> std::collections::BTreeMap<String, Vec<String>> {
    let mut in_service = false;
    let mut directives: std::collections::BTreeMap<String, Vec<String>> =
        std::collections::BTreeMap::new();
    for raw_line in content.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') {
            in_service = line == "[Service]";
            continue;
        }
        if !in_service {
            continue;
        }
        if let Some((key, value)) = line.split_once('=') {
            directives
                .entry(key.trim().to_string())
                .or_default()
                .push(value.trim().to_string());
        }
    }
    directives
}

fn directive_tokens(
    directives: &std::collections::BTreeMap<String, Vec<String>>,
    key: &str,
) -> Vec<String> {
    directives
        .get(key)
        .into_iter()
        .flatten()
        .flat_map(|v| v.split_whitespace().map(ToString::to_string))
        .collect()
}

#[test]
fn systemd_units_preserve_wal_write_access_and_prefix_optional_paths() {
    let workspace_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(|p| p.parent())
        .expect("workspace root");

    let backup_raw =
        std::fs::read_to_string(workspace_root.join("deploy/systemd/meridian-backup.service"))
            .expect("read meridian-backup.service");
    let backup = parse_systemd_service_directives(&backup_raw);
    assert_eq!(
        backup
            .get("ProtectSystem")
            .and_then(|v| v.last())
            .map(String::as_str),
        Some("strict")
    );
    let backup_ro = directive_tokens(&backup, "ReadOnlyPaths");
    let backup_rw = directive_tokens(&backup, "ReadWritePaths");
    assert!(
        !backup_ro.iter().any(|p| p == "%h/.local/share/meridian"),
        "meridian-backup.service must not mount SQLite WAL dir read-only"
    );
    assert!(backup_rw.iter().any(|p| p == "%h/.local/share/meridian"));
    assert!(
        backup_rw
            .iter()
            .any(|p| p == "%h/.local/share/meridian-backups")
    );

    let daemon_raw =
        std::fs::read_to_string(workspace_root.join("deploy/systemd/meridiand.service"))
            .expect("read meridiand.service");
    let daemon = parse_systemd_service_directives(&daemon_raw);
    assert_eq!(
        daemon
            .get("ProtectSystem")
            .and_then(|v| v.last())
            .map(String::as_str),
        Some("strict")
    );
    let daemon_rw = directive_tokens(&daemon, "ReadWritePaths");
    assert!(daemon_rw.iter().any(|p| p == "%h/.local/share/meridian"));
    for opt in [
        "%h/src",
        "/data/src",
        "%h/.config/meridian/skills",
        "%h/.gemini",
        "%h/.pi",
        "%h/.cache",
    ] {
        let prefixed = format!("-{opt}");
        assert!(
            daemon_rw.iter().any(|p| p == &prefixed),
            "expected optional ReadWritePaths entry '{prefixed}' in meridiand.service, got {daemon_rw:?}"
        );
        assert!(
            !daemon_rw.iter().any(|p| p == opt),
            "optional ReadWritePaths entry '{opt}' must have '-' prefix in meridiand.service"
        );
    }

    // Legacy/root deploy/meridiand.service must stay in parity for optional project roots
    let root_unit_raw = std::fs::read_to_string(workspace_root.join("deploy/meridiand.service"))
        .expect("read deploy/meridiand.service");
    let root_unit = parse_systemd_service_directives(&root_unit_raw);
    let root_rw = directive_tokens(&root_unit, "ReadWritePaths");
    assert!(root_rw.iter().any(|p| p == "-%h/src"));
    assert!(root_rw.iter().any(|p| p == "-/data/src"));
}

#[test]
fn meridian_backup_service_escapes_shell_variables_and_passes_systemd_verify() {
    let workspace_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(|p| p.parent())
        .expect("workspace root");
    let unit_path = workspace_root.join("deploy/systemd/meridian-backup.service");
    let raw = std::fs::read_to_string(&unit_path).expect("read meridian-backup.service");

    // Verify all expected escaped shell variable references and preserved systemd specifiers.
    for required in [
        "$${STAMP}",
        "$${DEST}",
        "$${MERIDIAN_BACKUP_ROOT}",
        "$${MERIDIAN_DATA_DIR}",
        "%h/.local/bin/mrd",
        "%h/.local/bin/meridiand",
        "%%Y%%m%%dT%%H%%M%%SZ",
    ] {
        assert!(
            raw.contains(required),
            "meridian-backup.service must contain '{required}'"
        );
    }

    // Ensure NO unescaped `${...}` exists anywhere in the unit file:
    // every '$' followed by '{' must be preceded by an escaping '$'.
    let bytes = raw.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'$' {
            if i + 1 < bytes.len() && bytes[i + 1] == b'$' {
                i += 2;
                continue;
            }
            if i + 1 < bytes.len() && bytes[i + 1] == b'{' {
                let snippet_end = (i + 32).min(bytes.len());
                let snippet = String::from_utf8_lossy(&bytes[i..snippet_end]);
                panic!(
                    "meridian-backup.service contains unescaped shell variable starting at byte {i}: {snippet}"
                );
            }
        }
        i += 1;
    }

    // Verify with `systemd-analyze --user verify` when systemd-analyze is installed.
    if let Ok(ver) = Command::new("systemd-analyze").arg("--version").output() {
        if ver.status.success() {
            let out = Command::new("systemd-analyze")
                .args(["--user", "verify", unit_path.to_str().unwrap()])
                .output()
                .expect("run systemd-analyze --user verify");
            assert!(
                out.status.success(),
                "systemd-analyze --user verify failed:\nstdout: {}\nstderr: {}",
                String::from_utf8_lossy(&out.stdout),
                String::from_utf8_lossy(&out.stderr)
            );
        }
    }
}

#[test]
fn meridiand_check_config_validates_example_config_and_rejects_bad_harness_policy() {
    let workspace_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(|p| p.parent())
        .expect("workspace root");
    let bin = env!("CARGO_BIN_EXE_meridiand");

    // 1. Reference example config parses cleanly as unsandboxed default (with strict critic)
    let example_path = workspace_root.join("config/meridian.example.toml");
    let ok = Command::new(bin)
        .args(["--check-config", "--config", example_path.to_str().unwrap()])
        .output()
        .expect("run meridiand --check-config on example config");
    assert!(
        ok.status.success(),
        "example config must pass --check-config: {}",
        String::from_utf8_lossy(&ok.stderr)
    );
    let ok_stderr = String::from_utf8_lossy(&ok.stderr);
    let plain_stderr = strip_ansi(&ok_stderr);
    assert!(
        plain_stderr.contains("execution_mode=\"unsandboxed\"")
            || plain_stderr.contains("execution_mode=unsandboxed"),
        "expected execution_mode=unsandboxed in check-config output, got: {plain_stderr}"
    );

    let dir = tempdir().unwrap();

    // 2. Unknown execution_mode is rejected clearly
    let bad_mode = dir.path().join("bad-mode.toml");
    std::fs::write(
        &bad_mode,
        "[harness]\nexecution_mode = \"totally_invalid\"\n",
    )
    .unwrap();
    let res_mode = Command::new(bin)
        .args(["--check-config", "--config", bad_mode.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!res_mode.status.success());
    let mode_out = String::from_utf8_lossy(&res_mode.stderr);
    assert!(
        mode_out.contains("unknown harness.execution_mode"),
        "expected clear execution_mode error, got: {mode_out}"
    );

    // 3. admitter in [harness].allow_tools is rejected with SecurityPolicyViolation
    let bad_adm = dir.path().join("bad-admitter-harness.toml");
    std::fs::write(
        &bad_adm,
        "[harness]\nexecution_mode = \"unsandboxed\"\nallow_tools = [\"mcp__admitter__request_access\"]\n",
    )
    .unwrap();
    let res_adm = Command::new(bin)
        .args(["--check-config", "--config", bad_adm.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!res_adm.status.success());
    let adm_out = String::from_utf8_lossy(&res_adm.stderr);
    assert!(
        adm_out.contains("SecurityPolicyViolation"),
        "expected SecurityPolicyViolation for admitter in harness allow_tools, got: {adm_out}"
    );

    // 4. Secret env var in [harness].inherit_env is rejected
    let bad_env = dir.path().join("bad-env.toml");
    std::fs::write(
        &bad_env,
        "[harness]\nexecution_mode = \"liberal\"\ninherit_env = [\"MCP_MUX_TOKEN\"]\n",
    )
    .unwrap();
    let res_env = Command::new(bin)
        .args(["--check-config", "--config", bad_env.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!res_env.status.success());
    let env_out = String::from_utf8_lossy(&res_env.stderr);
    assert!(
        env_out.contains("MCP_MUX_TOKEN"),
        "expected MCP_MUX_TOKEN rejection in stderr, got: {env_out}"
    );
}

fn strip_ansi(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars();
    while let Some(c) = chars.next() {
        if c == '\x1b' {
            for next in chars.by_ref() {
                if next.is_ascii_alphabetic() {
                    break;
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}

#[test]
fn systemd_unit_allows_agy_sandbox_namespaces_and_proc_mount() {
    let manifest_dir = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let unit_path = manifest_dir.join("../../deploy/systemd/meridiand.service");
    let content = std::fs::read_to_string(&unit_path)
        .unwrap_or_else(|e| panic!("failed to read {}: {e}", unit_path.display()));

    let restrict_line = content
        .lines()
        .map(str::trim)
        .find(|l| l.starts_with("RestrictNamespaces="))
        .expect("deploy/systemd/meridiand.service must set RestrictNamespaces=");
    let namespaces: Vec<&str> = restrict_line
        .trim_start_matches("RestrictNamespaces=")
        .split_whitespace()
        .collect();
    for required in ["user", "mnt", "pid", "uts", "net"] {
        assert!(
            namespaces.contains(&required),
            "RestrictNamespaces must include '{required}' for agy --sandbox, got: {restrict_line}"
        );
    }

    for forbidden in [
        "ProtectKernelTunables=yes",
        "ProtectKernelLogs=yes",
        "ProtectHostname=yes",
    ] {
        assert!(
            !content.lines().map(str::trim).any(|l| l == forbidden),
            "deploy/systemd/meridiand.service must not set {forbidden} (blocks /proc mount in agy sandbox)"
        );
    }

    let path_line = content
        .lines()
        .map(str::trim)
        .find(|l| l.starts_with("Environment=PATH="))
        .expect("deploy/systemd/meridiand.service must set Environment=PATH=");
    assert!(
        path_line.contains(".blood/bin") && path_line.contains(".local/bin"),
        "Environment=PATH= must include .local/bin and .blood/bin, got: {path_line}"
    );
}
