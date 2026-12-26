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
