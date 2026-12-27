use serde_json::Value;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::Command;
use tempfile::tempdir;

#[test]
fn mrd_doctor_validates_system_prompt_states_without_leaking_contents() {
    let tmp = tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    let empty_skills = tmp.path().join("empty-skills");
    std::fs::create_dir_all(&data_dir).unwrap();
    std::fs::create_dir_all(&empty_skills).unwrap();

    let mrd_bin = env!("CARGO_BIN_EXE_mrd");
    let example_prompt =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config/system-prompt.example.md");

    // 1. Unset system_prompt_file -> ok, loaded=false, file=null
    let cfg_unset = tmp.path().join("unset.toml");
    std::fs::write(
        &cfg_unset,
        format!(
            "data_dir = \"{}\"\n[mcp]\ntoken_path = \"{}\"\n[skills]\nskills_dir = \"{}\"\n[quartermaster]\nenabled = false\n",
            data_dir.display(),
            tmp.path().join("no-token").display(),
            empty_skills.display(),
        ),
    )
    .unwrap();
    let out_unset = Command::new(mrd_bin)
        .args(["--config", cfg_unset.to_str().unwrap(), "doctor", "--json"])
        .output()
        .expect("run mrd doctor unset");
    assert!(out_unset.status.success());
    let r_unset: Value = serde_json::from_slice(&out_unset.stdout).expect("valid JSON");
    assert_eq!(r_unset["ok"], true);
    assert!(r_unset["system_prompt"]["system_prompt_file"].is_null());
    assert_eq!(r_unset["system_prompt"]["system_prompt_loaded"], false);
    assert_eq!(r_unset["system_prompt"]["system_prompt_bytes"], 0);
    let check_unset = r_unset["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["check"] == "system_prompt")
        .expect("system_prompt check");
    assert_eq!(check_unset["status"], "ok");

    // 2. Loaded example prompt -> ok, loaded=true, sizes > 0, no prompt body leaked
    let cfg_loaded = tmp.path().join("loaded.toml");
    std::fs::write(
        &cfg_loaded,
        format!(
            "data_dir = \"{}\"\nsystem_prompt_file = \"{}\"\n[mcp]\ntoken_path = \"{}\"\n[skills]\nskills_dir = \"{}\"\n[quartermaster]\nenabled = false\n",
            data_dir.display(),
            example_prompt.display(),
            tmp.path().join("no-token").display(),
            empty_skills.display(),
        ),
    )
    .unwrap();
    let out_loaded = Command::new(mrd_bin)
        .args(["--config", cfg_loaded.to_str().unwrap(), "doctor", "--json"])
        .output()
        .expect("run mrd doctor loaded");
    assert!(out_loaded.status.success());
    let r_loaded: Value = serde_json::from_slice(&out_loaded.stdout).expect("valid JSON");
    assert_eq!(r_loaded["ok"], true);
    assert_eq!(r_loaded["system_prompt"]["system_prompt_loaded"], true);
    assert!(
        r_loaded["system_prompt"]["system_prompt_bytes"]
            .as_u64()
            .unwrap()
            > 0
    );
    assert!(
        r_loaded["system_prompt"]["system_prompt_estimated_tokens"]
            .as_u64()
            .unwrap()
            > 0
    );
    assert!(
        r_loaded["system_prompt"]["tier0_tokens"].as_u64().unwrap()
            < r_loaded["system_prompt"]["tier0_max_tokens"]
                .as_u64()
                .unwrap()
    );
    let check_loaded = r_loaded["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["check"] == "system_prompt")
        .unwrap();
    assert_eq!(check_loaded["status"], "ok");
    let adm_check = r_loaded["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["check"] == "admitter_exclusion_3_layer")
        .unwrap();
    assert_eq!(adm_check["status"], "ok");
    assert!(!String::from_utf8_lossy(&out_loaded.stdout).contains("## Grounding & Verification"));

    // 3. Missing file -> warn (non-fatal, ok=true)
    let cfg_missing = tmp.path().join("missing.toml");
    std::fs::write(
        &cfg_missing,
        format!(
            "data_dir = \"{}\"\nsystem_prompt_file = \"{}\"\n[mcp]\ntoken_path = \"{}\"\n[skills]\nskills_dir = \"{}\"\n[quartermaster]\nenabled = false\n",
            data_dir.display(),
            tmp.path().join("absent.md").display(),
            tmp.path().join("no-token").display(),
            empty_skills.display(),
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
    assert!(out_missing.status.success());
    let r_missing: Value = serde_json::from_slice(&out_missing.stdout).expect("valid JSON");
    assert_eq!(r_missing["ok"], true);
    assert_eq!(r_missing["system_prompt"]["system_prompt_loaded"], false);
    assert_eq!(r_missing["system_prompt"]["state"], "missing");
    let check_missing = r_missing["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["check"] == "system_prompt")
        .unwrap();
    assert_eq!(check_missing["status"], "warn");

    // 4. Over-cap file -> fail (ok=false, non-zero exit)
    let over_cap = tmp.path().join("over-cap.md");
    std::fs::write(&over_cap, "Z".repeat(256)).unwrap();
    let cfg_cap = tmp.path().join("over-cap.toml");
    std::fs::write(
        &cfg_cap,
        format!(
            "data_dir = \"{}\"\nsystem_prompt_file = \"{}\"\nsystem_prompt_max_bytes = 64\n[mcp]\ntoken_path = \"{}\"\n[skills]\nskills_dir = \"{}\"\n[quartermaster]\nenabled = false\n",
            data_dir.display(),
            over_cap.display(),
            tmp.path().join("no-token").display(),
            empty_skills.display(),
        ),
    )
    .unwrap();
    let out_cap = Command::new(mrd_bin)
        .args(["--config", cfg_cap.to_str().unwrap(), "doctor", "--json"])
        .output()
        .expect("run mrd doctor over-cap");
    assert!(!out_cap.status.success());
    let r_cap: Value = serde_json::from_slice(&out_cap.stdout).expect("valid JSON");
    assert_eq!(r_cap["ok"], false);
    assert_eq!(r_cap["system_prompt"]["state"], "over_size_cap");
    let check_cap = r_cap["checks"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["check"] == "system_prompt")
        .unwrap();
    assert_eq!(check_cap["status"], "fail");
}

#[test]
fn mrd_status_surfaces_system_prompt_metadata_from_daemon_health() {
    let tmp = tempdir().unwrap();
    let data_dir = tmp.path().join("data");
    std::fs::create_dir_all(&data_dir).unwrap();
    let cfg_path = tmp.path().join("meridian.toml");
    std::fs::write(
        &cfg_path,
        format!("data_dir = \"{}\"\n", data_dir.display()),
    )
    .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = std::thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf);
            let body = r#"{"status":"ok","version":"0.1.0","primary_harness":"agy_stream_json","available_harnesses":["agy_stream_json","mock"],"execution_mode":"strict","system_prompt_file":"/home/tj/.config/meridian/system-prompt.md","system_prompt_loaded":true,"system_prompt_bytes":3335,"system_prompt_estimated_tokens":834,"system_prompt_blake3":"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef","mcp_read_only":false,"mcp_server_count":14,"pending_approvals":0,"webauthn_enrolled":false,"vapid_public_key":"","csrf_token":"tok"}"#;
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

    assert!(out.status.success());
    let summary: Value = serde_json::from_slice(&out.stdout).expect("valid status JSON");
    assert_eq!(summary["system_prompt"]["source"], "daemon");
    assert_eq!(summary["system_prompt"]["system_prompt_loaded"], true);
    assert_eq!(summary["system_prompt"]["system_prompt_bytes"], 3335);
    assert_eq!(
        summary["system_prompt"]["system_prompt_estimated_tokens"],
        834
    );
}
