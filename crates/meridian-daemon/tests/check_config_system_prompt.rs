use std::path::PathBuf;
use std::process::Command;
use tempfile::tempdir;

fn strip_ansi(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c == '\x1b' && chars.next() == Some('[') {
            for esc in chars.by_ref() {
                if esc.is_ascii_alphabetic() {
                    break;
                }
            }
            continue;
        }
        out.push(c);
    }
    out
}

#[test]
fn meridiand_check_config_validates_system_prompt_file_and_safety_invariants() {
    let bin = env!("CARGO_BIN_EXE_meridiand");
    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let example_toml = repo_root.join("config/meridian.example.toml");
    let example_prompt = repo_root.join("config/system-prompt.example.md");

    // 1. Repository example config passes --check-config cleanly
    let out_example = Command::new(bin)
        .args(["--check-config", "--config", example_toml.to_str().unwrap()])
        .output()
        .expect("run meridiand --check-config on example toml");
    assert!(
        out_example.status.success(),
        "example toml check-config failed: {}",
        String::from_utf8_lossy(&out_example.stderr)
    );

    let tmp = tempdir().unwrap();
    let empty_skills = tmp.path().join("empty-skills");
    std::fs::create_dir_all(&empty_skills).unwrap();

    // 2. Valid example prompt file passes and reports loaded=true
    let cfg_loaded = tmp.path().join("loaded.toml");
    std::fs::write(
        &cfg_loaded,
        format!(
            "data_dir = \"{}\"\nsystem_prompt_file = \"{}\"\n[skills]\nskills_dir = \"{}\"\n",
            tmp.path().join("data").display(),
            example_prompt.display(),
            empty_skills.display(),
        ),
    )
    .unwrap();
    let out_loaded = Command::new(bin)
        .args(["--check-config", "--config", cfg_loaded.to_str().unwrap()])
        .output()
        .expect("run meridiand --check-config loaded");
    assert!(
        out_loaded.status.success(),
        "loaded prompt check-config failed: {}",
        String::from_utf8_lossy(&out_loaded.stderr)
    );
    let stderr_loaded = strip_ansi(&String::from_utf8_lossy(&out_loaded.stderr));
    assert!(
        stderr_loaded.contains("system_prompt_loaded=true"),
        "unexpected stderr: {stderr_loaded}"
    );
    assert!(
        stderr_loaded.contains("safety_contract_enforced=true"),
        "unexpected stderr: {stderr_loaded}"
    );

    // 3. Missing prompt file warns but does NOT fail --check-config
    let cfg_missing = tmp.path().join("missing.toml");
    std::fs::write(
        &cfg_missing,
        format!(
            "data_dir = \"{}\"\nsystem_prompt_file = \"{}\"\n[skills]\nskills_dir = \"{}\"\n",
            tmp.path().join("data").display(),
            tmp.path().join("nonexistent.md").display(),
            empty_skills.display(),
        ),
    )
    .unwrap();
    let out_missing = Command::new(bin)
        .args(["--check-config", "--config", cfg_missing.to_str().unwrap()])
        .output()
        .expect("run meridiand --check-config missing");
    assert!(
        out_missing.status.success(),
        "missing prompt file must warn without failing: {}",
        String::from_utf8_lossy(&out_missing.stderr)
    );
    let stderr_missing = strip_ansi(&String::from_utf8_lossy(&out_missing.stderr));
    assert!(
        stderr_missing.contains("WARN"),
        "unexpected stderr: {stderr_missing}"
    );

    // 4. Empty prompt file warns but does NOT fail --check-config
    let empty_prompt = tmp.path().join("empty.md");
    std::fs::write(&empty_prompt, "   \n\t\n").unwrap();
    let cfg_empty = tmp.path().join("empty.toml");
    std::fs::write(
        &cfg_empty,
        format!(
            "data_dir = \"{}\"\nsystem_prompt_file = \"{}\"\n[skills]\nskills_dir = \"{}\"\n",
            tmp.path().join("data").display(),
            empty_prompt.display(),
            empty_skills.display(),
        ),
    )
    .unwrap();
    let out_empty = Command::new(bin)
        .args(["--check-config", "--config", cfg_empty.to_str().unwrap()])
        .output()
        .expect("run meridiand --check-config empty");
    assert!(
        out_empty.status.success(),
        "empty prompt file must warn without failing: {}",
        String::from_utf8_lossy(&out_empty.stderr)
    );

    // 5. Over-cap prompt file fails --check-config (exit 78)
    let over_cap = tmp.path().join("over-cap.md");
    std::fs::write(&over_cap, "X".repeat(200)).unwrap();
    let cfg_cap = tmp.path().join("over-cap.toml");
    std::fs::write(
        &cfg_cap,
        format!(
            "data_dir = \"{}\"\nsystem_prompt_file = \"{}\"\nsystem_prompt_max_bytes = 64\n[skills]\nskills_dir = \"{}\"\n",
            tmp.path().join("data").display(),
            over_cap.display(),
            empty_skills.display(),
        ),
    )
    .unwrap();
    let out_cap = Command::new(bin)
        .args(["--check-config", "--config", cfg_cap.to_str().unwrap()])
        .output()
        .expect("run meridiand --check-config over-cap");
    assert_eq!(out_cap.status.code(), Some(78));

    // 6. Over-Tier-0-budget prompt file fails --check-config (exit 78)
    let over_t0 = tmp.path().join("over-t0.md");
    std::fs::write(&over_t0, "Operator instruction line. ".repeat(350)).unwrap();
    let cfg_t0 = tmp.path().join("over-t0.toml");
    std::fs::write(
        &cfg_t0,
        format!(
            "data_dir = \"{}\"\nsystem_prompt_file = \"{}\"\n[skills]\nskills_dir = \"{}\"\n",
            tmp.path().join("data").display(),
            over_t0.display(),
            empty_skills.display(),
        ),
    )
    .unwrap();
    let out_t0 = Command::new(bin)
        .args(["--check-config", "--config", cfg_t0.to_str().unwrap()])
        .output()
        .expect("run meridiand --check-config over-t0");
    assert_eq!(out_t0.status.code(), Some(78));

    // 7. Admitter exclusion remains enforced even with valid system_prompt_file
    let cfg_admitter = tmp.path().join("admitter.toml");
    std::fs::write(
        &cfg_admitter,
        format!(
            "data_dir = \"{}\"\nsystem_prompt_file = \"{}\"\n[mcp]\nallowed_servers = [\"slack\", \"admitter\"]\n",
            tmp.path().join("data").display(),
            example_prompt.display(),
        ),
    )
    .unwrap();
    let out_admitter = Command::new(bin)
        .args(["--check-config", "--config", cfg_admitter.to_str().unwrap()])
        .output()
        .expect("run meridiand --check-config admitter");
    assert_eq!(out_admitter.status.code(), Some(78));
    let stderr_admitter = strip_ansi(&String::from_utf8_lossy(&out_admitter.stderr));
    assert!(
        stderr_admitter.contains("SecurityPolicyViolation"),
        "admitter must trigger SecurityPolicyViolation: {stderr_admitter}"
    );
}
