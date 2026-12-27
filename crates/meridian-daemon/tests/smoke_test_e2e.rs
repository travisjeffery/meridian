#![cfg(unix)]

use serde_json::Value;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command;
use tempfile::tempdir;

#[test]
fn mrd_smoke_test_runs_isolated_two_turn_resumed_skill_check_and_cleans_up() {
    let meridiand_bin = Path::new(env!("CARGO_BIN_EXE_meridiand"));
    let mrd_bin = meridiand_bin.with_file_name("mrd");
    if !mrd_bin.exists() {
        // When invoked standalone via `cargo test -p meridian-daemon` before `mrd` is built,
        // skip cleanly; `cargo test --workspace` always builds both binaries together.
        return;
    }

    let tmp = tempdir().unwrap();
    let fake_cache = tmp.path().join("xdg-cache");
    let proj_dir = tmp.path().join("proj-root");
    let skills_dir = tmp.path().join("skills");
    std::fs::create_dir_all(&fake_cache).unwrap();
    std::fs::create_dir_all(&proj_dir).unwrap();
    std::fs::create_dir_all(&skills_dir).unwrap();

    // Fake `agy` binary that:
    // - Turn 1 (no --conversation): emits conversation_id = "conv-smoke-1" and responds "TURN1_OK"
    // - Turn 2 (--conversation conv-smoke-1): extracts SMOKE_CANARY_* from the --print payload
    //   and echoes it back so the test proves the newly selected skill reached the resumed turn!
    let fake_agy = tmp.path().join("fake-agy.sh");
    std::fs::write(
        &fake_agy,
        "#!/usr/bin/env sh\n\
         conv=\"\"\n\
         prompt=\"\"\n\
         prev=\"\"\n\
         for a in \"$@\"; do\n\
           if [ \"$prev\" = \"--conversation\" ]; then conv=\"$a\"; fi\n\
           if [ \"$prev\" = \"--print\" ]; then prompt=\"$a\"; fi\n\
           prev=\"$a\"\n\
         done\n\
         printf '{\"event\":\"init\",\"conversation_id\":\"conv-smoke-1\"}\\n'\n\
         if [ -z \"$conv\" ]; then\n\
           printf '{\"event\":\"result\",\"result\":{\"status\":\"SUCCESS\",\"response\":\"TURN1_OK\"}}\\n'\n\
         else\n\
           canary=$(printf '%s' \"$prompt\" | grep -oE 'SMOKE_CANARY_[0-9]+_[0-9]+' | head -n1)\n\
           printf '{\"event\":\"result\",\"result\":{\"status\":\"SUCCESS\",\"response\":\"RESUMED_OK %s\"}}\\n' \"$canary\"\n\
         fi\n",
    )
    .unwrap();
    std::fs::set_permissions(&fake_agy, std::fs::Permissions::from_mode(0o755)).unwrap();

    // User skill referencing proj_dir so dynamic path derivation exercises it
    std::fs::write(
        skills_dir.join("sample-dev.md"),
        format!(
            "---\nid: sample-dev\ntitle: Sample Dev\n---\nBuild packages in `{}` using `git`.\n",
            proj_dir.display()
        ),
    )
    .unwrap();

    let cfg_path = tmp.path().join("meridian.toml");
    std::fs::write(
        &cfg_path,
        format!(
            "data_dir = \"{}\"\n\
             [harness]\n\
             primary = \"agy_stream_json\"\n\
             agy_bin = \"{}\"\n\
             execution_mode = \"unsandboxed\"\n\
             working_dir = \"{}\"\n\
             [skills]\n\
             skills_dir = \"{}\"\n\
             [mcp]\n\
             token_path = \"{}\"\n\
             [quartermaster]\n\
             enabled = false\n",
            tmp.path().join("live-data-untouched").display(),
            fake_agy.display(),
            proj_dir.display(),
            skills_dir.display(),
            tmp.path().join("no-token").display(),
        ),
    )
    .unwrap();

    let out = Command::new(&mrd_bin)
        .env("XDG_CACHE_HOME", &fake_cache)
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "smoke-test",
            "--no-systemd",
            "--meridiand-bin",
            meridiand_bin.to_str().unwrap(),
            "--json",
        ])
        .output()
        .expect("run mrd smoke-test");

    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "mrd smoke-test failed:\nstdout={stdout}\nstderr={stderr}"
    );
    let report: Value = serde_json::from_str(&stdout).expect("valid JSON smoke report");
    assert_eq!(report["ok"], true);
    assert_eq!(report["model"], "gemini-helium-medium");
    assert_eq!(report["effort"], "medium");
    assert_eq!(report["execution_mode"], "unsandboxed");

    let checks = report["checks"].as_array().unwrap();
    for expected in [
        "skill_paths_and_writability",
        "skill_tools_reachable",
        "isolated_daemon_boot",
        "turn1_baseline",
        "turn2_resumed_skill_delivery",
    ] {
        let chk = checks
            .iter()
            .find(|c| c["name"] == expected)
            .unwrap_or_else(|| panic!("missing check '{expected}' in {report}"));
        assert_eq!(chk["ok"], true, "check '{expected}' failed: {chk}");
    }

    // Must NOT touch the configured live data_dir, must NOT create files in proj_dir,
    // and must clean up its isolated temporary directory under XDG_CACHE_HOME/meridian-smoke!
    assert!(!tmp.path().join("live-data-untouched").exists());
    assert_eq!(std::fs::read_dir(&proj_dir).unwrap().count(), 0);
    let smoke_root = fake_cache.join("meridian-smoke");
    if smoke_root.exists() {
        assert_eq!(
            std::fs::read_dir(&smoke_root).unwrap().count(),
            0,
            "isolated smoke run dir must be cleaned up on exit"
        );
    }
}
