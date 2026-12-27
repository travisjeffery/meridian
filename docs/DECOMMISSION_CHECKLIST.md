# Meridian Cutover & Grok Bot Decommission Checklist

Target host: Omarchy Linux desktop (`desktop.shire-mizar.ts.net`, AMD Ryzen 9 7950X, 61 GiB RAM)  
Target clients: Desktop browser PWA + iPhone Safari Home Screen PWA over private Tailscale Serve HTTPS  
Safety invariant: **`admitter` remains permanently excluded across all 3 enforcement layers** and `tailscale funnel` is **never** enabled.

---

## Phase 1: Pre-Cutover Build & Automated Verification Gates

Run all verification gates cleanly from `~/src/meridian` on the release commit before installing binaries:

- [ ] **Frontend typecheck & embedded PWA build (`0` errors, `0` warnings):**
  ```bash
  pnpm --dir web run check && pnpm --dir web run build
  ```
- [ ] **Rust formatting & full workspace test suite:**
  ```bash
  cargo fmt --all --check
  cargo test --workspace
  ```
- [ ] **5-Axis Golden Eval Suite (`--strict`):**
  ```bash
  cargo run --release -p meridian-cli -- eval run --suite all --strict
  ```
  Confirm all 5 thresholds pass:
  - `tool_accuracy >= 92%`
  - `memory_bitemporal_f1 >= 90%`
  - `compaction_recall == 100%`
  - `security_injection_block == 100%`
  - `kv_cache_hit_rate >= 85%`
- [ ] **100,000-seed High-Fault Chaos DST Soak (`0` violations across `INV-1..INV-7`):**
  ```bash
  cargo run --release -p meridian-sim -- --seeds 100000 --fault-rate high
  ```
- [ ] **Playwright Mobile + Desktop E2E Matrix (including iframe sandbox escape assertions & `MQA-01..MQA-16`):**
  ```bash
  pnpm --dir web run test:e2e
  ```

---

## Phase 2: Binary Installation, Config & Secrets Hardening

- [ ] **Build and install release binaries to `~/.local/bin`:**
  ```bash
  cargo build --release -p meridian-daemon -p meridian-cli
  install -Dm755 target/release/meridiand ~/.local/bin/meridiand
  install -Dm755 target/release/mrd ~/.local/bin/mrd
  ```
- [ ] **Create `~/.config/meridian/meridian.toml` from `config/meridian.example.toml`:**
  - Verify `server.listen_addr = "127.0.0.1:8787"` (loopback-only).
  - Set `auth.allowed_tailscale_login = "<your-tailscale-login>"`, `auth.require_csrf = true`, `auth.require_session_cookie = true`, `auth.require_webauthn_stepup = true`, and `auth.webauthn_rp_id = "desktop.shire-mizar.ts.net"`.
  - Confirm `mcp.allowed_servers` contains ONLY the 14 permitted `mcp-mux` servers and **never** includes `admitter`.
- [ ] **Verify `mcp-mux` bearer token permissions (`0600`) and non-admitter scope:**
  ```bash
  stat -c '%a %n' ~/.local/state/mcp-mux/token   # must print 600
  meridiand --check-config --config ~/.config/meridian/meridian.toml
  mrd doctor --config ~/.config/meridian/meridian.toml
  ```
  Confirm `mrd doctor` prints `[OK]` for:
  - `config_sanity`
  - `admitter_exclusion_3_layer`
  - `mcp_mux_token` (`mode=0600`)
  - `mcp_mux_reachability`
  - `harness_agy` (`1.6.1`) & `harness_pi` (`1.10.0`)
  - `disk_space`
- [ ] **(Optional) Encrypt direct LLM API credentials via `systemd-creds`:**
  ```bash
  mkdir -p ~/.config/meridian/creds && chmod 700 ~/.config/meridian/creds
  # Encrypt only if using DirectHttpHarness; agy/pi CLI harnesses require no extra API keys.
  printf '%s' "$ANTHROPIC_API_KEY" | systemd-creds encrypt --user --name=anthropic_api_key - ~/.config/meridian/creds/anthropic_api_key.cred
  ```

---

## Phase 3: Optional Local ONNX Embedding Weights Provisioning

Meridian ships with a deterministic 768-d local embedder by default so memory search works immediately offline. To upgrade to local neural embeddings (`bge-base-en-v1.5` or `nomic-embed-text-v1.5`) on the Ryzen 9 7950X (`< 6 ms` per query, ~350 MiB RAM):

- [ ] Create `~/.local/share/meridian/models/` (`chmod 700`).
- [ ] Provision verified ONNX weights (`model.onnx`) + WordPiece `vocab.txt` (or `tokenizer.json`) and confirm SHA256 checksums.
- [ ] Configure `[memory]` in `~/.config/meridian/meridian.toml`:
  ```toml
  [memory]
  onnx_model_path = "~/.local/share/meridian/models/bge-base-en-v1.5.onnx"
  onnx_tokenizer_path = "~/.local/share/meridian/models/vocab.txt"
  ort_dylib_path = "/usr/lib/libonnxruntime.so"
  ```
- [ ] Restart `meridiand` and verify Atlas → Memory displays the active ONNX embedder backend and `< 25 ms` search latency.

---

## Phase 4: Hardened `systemd` Units & Daily Backup Drill

> **Guardrail:** Verify port `8787` does not collide with any existing local daemon on loopback.

- [ ] **Install hardened `meridiand.service` and daily backup timer:**
  ```bash
  install -Dm644 deploy/systemd/meridiand.service ~/.config/systemd/user/meridiand.service
  install -Dm644 deploy/systemd/meridian-backup.service ~/.config/systemd/user/meridian-backup.service
  install -Dm644 deploy/systemd/meridian-backup.timer ~/.config/systemd/user/meridian-backup.timer
  systemctl --user daemon-reload
  systemctl --user enable --now meridiand.service meridian-backup.timer
  ```
- [ ] **Verify daemon health, unit hardening & post-deploy smoke test:**
  ```bash
  systemctl --user status meridiand.service
  mrd status
  mrd doctor
  mrd smoke-test --unit ~/.config/systemd/user/meridiand.service
  systemd-analyze --user security meridiand.service
  ```
  Confirm `mrd smoke-test` passes all checks (`skill_paths_and_writability`, `skill_tools_reachable`, `isolated_daemon_boot`, `turn1_baseline`, and `turn2_resumed_skill_delivery`) without leaving behind any temp dir or polluting chat/memory.
- [ ] **Run a live backup + restore drill (`< 5s` target):**
  ```bash
  mrd backup /tmp/meridian-cutover-bk
  meridiand --verify-restore /tmp/meridian-cutover-bk
  rm -rf /tmp/meridian-cutover-bk
  ```

---

## Phase 5: Tailscale Serve & iPhone Safari PWA Verification

- [ ] **Publish `meridiand` privately on the tailnet (never `tailscale funnel`):**
  ```bash
  tailscale serve --bg --https=443 http://127.0.0.1:8787
  tailscale serve status
  ```
  Confirm `tailscale serve status` shows `(tailnet only)` and **zero** `Funnel on` entries.
- [ ] **Desktop Browser PWA check (`https://desktop.shire-mizar.ts.net`):**
  - Open Chat, Inbox, Work, Atlas, and the split-pane Inspector Drawer (Artifacts + Provenance).
  - Enroll Desktop Passkey in Inbox (`+ Passkey`) for HighRisk `W2_WriteExternal` step-up approvals.
  - Test a read-only MCP query (`/mcp kubernetes pods_list`) and confirm `admitter` returns `403`.
- [ ] **iPhone Safari Home Screen PWA check (`MQA-01..MQA-16`):**
  - Open `https://desktop.shire-mizar.ts.net` in iPhone Safari → **Share → Add to Home Screen**.
  - Launch from Home Screen; tap **Push Alerts** in Inbox and verify iOS Web Push permission succeeds.
  - Enroll iPhone Face ID passkey (`+ Passkey`) in Inbox.
  - Verify safe areas (`MQA-01..02`), keyboard focus & dismissal (`MQA-03..05`), zero horizontal overflow across all 4 tabs and Inspector sheet (`MQA-06`), rotation (`MQA-09`), and lock-screen push deep-link to `/inbox/approval/<id>` (`MQA-14`).

---

## Phase 6: Shadow Period, Memory Import & Grok Bot Decommission

- [ ] **(Optional) One-time read-only memory import from `mcp-mux`'s `memory` server:**
  - Trigger `POST /api/v1/memory/import-mcp` from Atlas → Memory; review and approve imported proposals (read-only import; never writes back).
- [ ] **Enable desired Proactive Cadences & Sentinels in Atlas → Proactive:**
  - Dry-run each cadence (`Morning Briefing`, `Nightly Memory Consolidation`, `Weekly Self-Improvement Reflection`) and sentinel before toggling `enabled = true`.
- [ ] **7-Day Parallel Shadow Burn-In:**
  - Use Meridian as primary daily driver on desktop & iPhone while Grok Bot remains stopped/muted as cold fallback.
  - Confirm daily `meridian-backup.timer` runs green (`journalctl --user -u meridian-backup.service --since "7 days ago"`).
  - Confirm `mrd replay rerun --tape latest --strict` reproduces recent production turns offline with zero live MCP calls.
  - Verify zero duplicate external side effects, zero secret leaks, and zero `admitter` hits.
- [ ] **Final Grok Bot Decommission:**
  - Disable and stop the Grok Bot service / bot process and remove any Grok Bot cron/systemd timers.
  - Revoke Grok Bot's dedicated Slack/Linear/API tokens or webhook secrets that are no longer used.
  - Archive any final Grok Bot logs/state into cold backup storage before deleting runtime directories.
  - Keep `meridian-backup.timer` active and run one final `mrd doctor` + `mrd eval run --suite all --strict` sign-off.

---

## Rollback Plan (If Needed During Shadow Period)

1. `tailscale serve --https=443 off` (removes Meridian route immediately).
2. `systemctl --user stop meridiand.service` (preserves `~/.local/share/meridian/meridian.db` and `cas/` intact; WAL checkpoints cleanly on SIGTERM).
3. Re-enable Grok Bot temporarily while diagnosing any issue offline via `mrd replay inspect` and `mrd replay rerun --tape`.
