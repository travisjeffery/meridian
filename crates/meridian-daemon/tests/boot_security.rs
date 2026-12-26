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
