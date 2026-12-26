use serde_json::Value;
use std::process::Command;
use tempfile::tempdir;

#[cfg(unix)]
#[test]
fn mrd_doctor_reports_quartermaster_ok_when_probe_succeeds_and_warn_when_disabled_or_absent() {
    use std::os::unix::fs::PermissionsExt;

    let tmp = tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    std::fs::create_dir_all(&data_dir).unwrap();

    let fake_qm = tmp.path().join("fake-qm");
    std::fs::write(
        &fake_qm,
        "#!/usr/bin/env sh\nprintf '{\"status_counts\":{},\"total_non_closed\":0}\\n'\n",
    )
    .unwrap();
    std::fs::set_permissions(&fake_qm, std::fs::Permissions::from_mode(0o755)).unwrap();

    let mrd_bin = env!("CARGO_BIN_EXE_mrd");

    // 1. Enabled with working fake binary -> quartermaster check is "ok"
    let cfg_ok = tmp.path().join("ok.toml");
    std::fs::write(
        &cfg_ok,
        format!(
            "data_dir = \"{}\"\n[mcp]\ntoken_path = \"{}\"\n[quartermaster]\nenabled = true\nbin = \"{}\"\ntimeout_secs = 5\n",
            data_dir.display(),
            tmp.path().join("no-token").display(),
            fake_qm.display()
        ),
    )
    .unwrap();
    let out = Command::new(mrd_bin)
        .args(["--config", cfg_ok.to_str().unwrap(), "doctor", "--json"])
        .output()
        .expect("run mrd doctor");
    let report: Value = serde_json::from_slice(&out.stdout).expect("valid doctor JSON");
    let qm_check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["check"] == "quartermaster")
        .expect("quartermaster check must be present");
    assert_eq!(qm_check["status"], "ok");

    // 2. Absent binary -> quartermaster check is non-fatal "warn"
    let cfg_missing = tmp.path().join("missing.toml");
    std::fs::write(
        &cfg_missing,
        format!(
            "data_dir = \"{}\"\n[mcp]\ntoken_path = \"{}\"\n[quartermaster]\nenabled = true\nbin = \"nonexistent-quartermaster-binary-xyz\"\ntimeout_secs = 5\n",
            data_dir.display(),
            tmp.path().join("no-token").display(),
        ),
    )
    .unwrap();
    let out_missing = Command::new(mrd_bin)
        .args([
            "--config",
            cfg_missing.to_str().unwrap(),
            "doctor",
            "--json",
        ])
        .output()
        .expect("run mrd doctor missing");
    let report_missing: Value = serde_json::from_slice(&out_missing.stdout).expect("valid JSON");
    let qm_missing = report_missing["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["check"] == "quartermaster")
        .expect("quartermaster check must be present");
    assert_eq!(qm_missing["status"], "warn");

    // 3. Disabled bridge -> quartermaster check is non-fatal "warn"
    let cfg_disabled = tmp.path().join("disabled.toml");
    std::fs::write(
        &cfg_disabled,
        format!(
            "data_dir = \"{}\"\n[mcp]\ntoken_path = \"{}\"\n[quartermaster]\nenabled = false\nbin = \"{}\"\n",
            data_dir.display(),
            tmp.path().join("no-token").display(),
            fake_qm.display()
        ),
    )
    .unwrap();
    let out_disabled = Command::new(mrd_bin)
        .args([
            "--config",
            cfg_disabled.to_str().unwrap(),
            "doctor",
            "--json",
        ])
        .output()
        .expect("run mrd doctor disabled");
    let report_disabled: Value = serde_json::from_slice(&out_disabled.stdout).expect("valid JSON");
    let qm_disabled = report_disabled["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["check"] == "quartermaster")
        .expect("quartermaster check must be present");
    assert_eq!(qm_disabled["status"], "warn");
}
