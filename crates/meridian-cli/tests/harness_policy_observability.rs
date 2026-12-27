use serde_json::Value;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::process::Command;
use tempfile::tempdir;

#[test]
fn mrd_doctor_reports_harness_execution_policy_modes_and_rejects_invalid_mode() {
    let tmp = tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    let mrd_bin = env!("CARGO_BIN_EXE_mrd");

    // 1. Default config (without execution_mode) -> unsandboxed chat/background, strict critic, status ok
    let cfg_default = tmp.path().join("default.toml");
    std::fs::write(
        &cfg_default,
        format!(
            "data_dir = \"{}\"\n[mcp]\ntoken_path = \"{}\"\n[quartermaster]\nenabled = false\n",
            data_dir.display(),
            tmp.path().join("no-token").display(),
        ),
    )
    .unwrap();
    let out = Command::new(mrd_bin)
        .args([
            "--config",
            cfg_default.to_str().unwrap(),
            "doctor",
            "--json",
        ])
        .output()
        .expect("run mrd doctor default");
    let report: Value = serde_json::from_slice(&out.stdout).expect("valid JSON");
    let check = report["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["check"] == "harness_execution_policy")
        .expect("harness_execution_policy check must exist");
    assert_eq!(check["status"], "ok");
    let detail = check["detail"].as_str().unwrap();
    assert!(detail.contains("execution_mode=unsandboxed"));
    assert!(detail.contains("background_execution_mode=inherited(unsandboxed)"));
    assert!(detail.contains("critic_execution_mode=strict"));
    assert!(detail.contains("harness_mcp_disabled=true"));
    assert!(detail.contains("dangerously_skip_permissions=never"));

    // 2. Liberal with unsandboxed background override -> ok, shows both modes and strict critic
    let cfg_liberal = tmp.path().join("liberal.toml");
    std::fs::write(
        &cfg_liberal,
        format!(
            "data_dir = \"{}\"\n[mcp]\ntoken_path = \"{}\"\n[quartermaster]\nenabled = false\n[harness]\nexecution_mode = \"liberal\"\n[harness.background]\nexecution_mode = \"unsandboxed\"\n",
            data_dir.display(),
            tmp.path().join("no-token").display(),
        ),
    )
    .unwrap();
    let out2 = Command::new(mrd_bin)
        .args([
            "--config",
            cfg_liberal.to_str().unwrap(),
            "doctor",
            "--json",
        ])
        .output()
        .expect("run mrd doctor liberal");
    let report2: Value = serde_json::from_slice(&out2.stdout).expect("valid JSON");
    let check2 = report2["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["check"] == "harness_execution_policy")
        .expect("harness_execution_policy check must exist");
    assert_eq!(check2["status"], "ok");
    let detail2 = check2["detail"].as_str().unwrap();
    assert!(detail2.contains("execution_mode=liberal"));
    assert!(detail2.contains("background_execution_mode=override(unsandboxed)"));
    assert!(detail2.contains("critic_execution_mode=strict"));

    // 3. Invalid execution_mode -> fail with clear error
    let cfg_bad = tmp.path().join("bad.toml");
    std::fs::write(
        &cfg_bad,
        format!(
            "data_dir = \"{}\"\n[harness]\nexecution_mode = \"unsafe_bogus\"\n",
            data_dir.display(),
        ),
    )
    .unwrap();
    let out3 = Command::new(mrd_bin)
        .args(["--config", cfg_bad.to_str().unwrap(), "doctor", "--json"])
        .output()
        .expect("run mrd doctor invalid");
    assert!(
        !out3.status.success(),
        "doctor must fail on invalid execution_mode"
    );
    let report3: Value = serde_json::from_slice(&out3.stdout).expect("valid JSON");
    assert_eq!(report3["ok"], false);
    let sanity = report3["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["check"] == "config_sanity")
        .unwrap();
    assert_eq!(sanity["status"], "fail");
    assert!(
        sanity["detail"]
            .as_str()
            .unwrap()
            .contains("unknown harness.execution_mode")
    );
}

#[test]
fn mrd_status_surfaces_active_execution_mode_from_daemon_and_config() {
    let tmp = tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    let cfg_path = tmp.path().join("meridian.toml");
    std::fs::write(
        &cfg_path,
        format!(
            "data_dir = \"{}\"\n[harness]\nexecution_mode = \"liberal\"\n[harness.background]\nexecution_mode = \"unsandboxed\"\n",
            data_dir.display(),
        ),
    )
    .unwrap();

    // Spin up a tiny one-shot loopback HTTP server returning /api/v1/health
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = std::thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf);
            let body = r#"{"status":"ok","version":"0.1.0","primary_harness":"agy_stream_json","available_harnesses":["agy_stream_json","mock"],"execution_mode":"unsandboxed","background_execution_mode":"liberal","mcp_read_only":false,"mcp_server_count":14,"pending_approvals":0,"webauthn_enrolled":false,"vapid_public_key":"","csrf_token":"tok"}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(resp.as_bytes());
            let _ = stream.flush();
        }
    });

    let mrd_bin = env!("CARGO_BIN_EXE_mrd");
    let out = Command::new(mrd_bin)
        .args([
            "--url",
            &format!("http://{addr}"),
            "--config",
            cfg_path.to_str().unwrap(),
            "status",
        ])
        .output()
        .expect("run mrd status");
    server.join().unwrap();

    assert!(
        out.status.success(),
        "mrd status failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let summary: Value = serde_json::from_slice(&out.stdout).expect("valid status JSON");
    assert_eq!(summary["daemon"]["reachable"], true);
    assert_eq!(summary["harness_policy"]["source"], "daemon");
    assert_eq!(summary["harness_policy"]["execution_mode"], "unsandboxed");
    assert_eq!(
        summary["harness_policy"]["background_execution_mode"],
        "liberal"
    );
}
