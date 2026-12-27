#![cfg(unix)]

use serde_json::{Value, json};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt;
use std::process::Command;
use std::time::Duration;
use tempfile::tempdir;

#[test]
fn mrd_chat_streams_queued_and_backgrounded_turns_without_premature_client_timeout() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let thread_id = "01TESTTHREAD00000000000001";
    let turn_id = "01TESTTURN0000000000000002";
    let queue_id = "01TESTQUEUE000000000000003";

    // Lightweight loopback HTTP + SSE server simulating:
    // 1. GET /api/v1/stream -> holds SSE open across pings, queue_dispatched, turn_backgrounded,
    //    system notice, assistant delta, and completed turn_state.
    // 2. POST /api/v1/threads/{id}/messages -> returns 202 with queued: true.
    let server = std::thread::spawn(move || {
        let mut sse_stream_opt = None;
        for _ in 0..2 {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            let mut buf = [0u8; 4096];
            let n = stream.read(&mut buf).unwrap_or(0);
            let req = String::from_utf8_lossy(&buf[..n]);
            if req.starts_with("GET /api/v1/stream") {
                let hdr = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nCache-Control: no-cache\r\nConnection: keep-alive\r\n\r\n";
                let _ = stream.write_all(hdr.as_bytes());
                let _ = stream.write_all(b": ping\n\n");
                let _ = stream.flush();
                sse_stream_opt = Some(stream);
            } else if req.starts_with("POST /api/v1/threads/") {
                let body = json!({
                    "thread_id": thread_id,
                    "queued": true,
                    "queue_id": queue_id,
                    "queue_position": 1,
                    "active_turn_id": "01EARLIERTURN0000000000000"
                })
                .to_string();
                let resp = format!(
                    "HTTP/1.1 202 Accepted\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(resp.as_bytes());
                let _ = stream.flush();
            }
        }

        if let Some(mut sse) = sse_stream_opt {
            let events = [
                json!({
                    "kind": "queue_dispatched",
                    "thread_id": thread_id,
                    "turn_id": turn_id,
                    "queue_id": queue_id,
                    "queued_messages": []
                }),
                json!({
                    "kind": "turn_backgrounded",
                    "thread_id": thread_id,
                    "turn_id": turn_id,
                    "reason": "elapsed_threshold",
                    "backgrounded": true
                }),
                json!({
                    "kind": "message",
                    "thread_id": thread_id,
                    "turn_id": turn_id,
                    "message": {
                        "message_id": "01SYSMSG000000000000000001",
                        "role": "system",
                        "content_text": "Still working in background"
                    }
                }),
                json!({
                    "kind": "delta",
                    "thread_id": thread_id,
                    "turn_id": turn_id,
                    "delta": "LONG_TURN_STREAM_RESULT_OK"
                }),
                json!({
                    "kind": "turn_state",
                    "thread_id": thread_id,
                    "turn_id": turn_id,
                    "state": "completed"
                }),
            ];
            for ev in events {
                std::thread::sleep(Duration::from_millis(80));
                let _ = sse.write_all(b": ping\n\n");
                let line = format!("data: {}\n\n", ev);
                let _ = sse.write_all(line.as_bytes());
                let _ = sse.flush();
            }
        }
    });

    let mrd_bin = env!("CARGO_BIN_EXE_mrd");
    let out = Command::new(mrd_bin)
        .args([
            "--url",
            &format!("http://{addr}"),
            "chat",
            "--thread",
            thread_id,
            "check long background turn",
        ])
        .output()
        .expect("run mrd chat");
    server.join().unwrap();

    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "mrd chat should succeed: stdout={stdout} stderr={stderr}"
    );
    assert!(
        stdout.contains("LONG_TURN_STREAM_RESULT_OK"),
        "expected streamed delta on stdout, got: {stdout}"
    );
    assert!(
        stderr.contains("queued behind an active background turn"),
        "expected queued notice on stderr, got: {stderr}"
    );
    assert!(
        stderr.contains("moved to background"),
        "expected backgrounded notice on stderr, got: {stderr}"
    );
}

#[test]
fn mrd_smoke_test_internal_probe_catches_readonly_project_path_without_writing() {
    let tmp = tempdir().unwrap();
    let ro_dir = tmp.path().join("readonly-data-src");
    let rw_dir = tmp.path().join("writable-src");
    std::fs::create_dir_all(&ro_dir).unwrap();
    std::fs::create_dir_all(&rw_dir).unwrap();
    std::fs::set_permissions(&ro_dir, std::fs::Permissions::from_mode(0o555)).unwrap();

    let manifest = tmp.path().join("manifest.json");
    std::fs::write(
        &manifest,
        json!({
            "paths": [
                { "path": ro_dir, "requires_write": true, "source": "skill:blood-and-nomak-dev" },
                { "path": rw_dir, "requires_write": true, "source": "config:harness.working_dir" }
            ],
            "tools": [
                { "tool": "sh", "source": "test" }
            ],
            "unit_path": null
        })
        .to_string(),
    )
    .unwrap();

    let mrd_bin = env!("CARGO_BIN_EXE_mrd");
    let out = Command::new(mrd_bin)
        .args(["smoke-test", "--internal-probe", manifest.to_str().unwrap()])
        .output()
        .expect("run mrd smoke-test --internal-probe");

    // Restore permissions before asserting so tempdir cleans up cleanly
    let _ = std::fs::set_permissions(&ro_dir, std::fs::Permissions::from_mode(0o755));

    assert!(
        !out.status.success(),
        "internal probe MUST fail when a write-implied path is read-only"
    );
    let report: Value = serde_json::from_slice(&out.stdout).expect("valid JSON probe report");
    assert_eq!(report["ok"], false);
    let paths = report["paths"].as_array().unwrap();
    let ro_entry = paths
        .iter()
        .find(|p| p["path"].as_str().unwrap().contains("readonly-data-src"))
        .unwrap();
    assert_eq!(ro_entry["ok"], false);
    assert_eq!(ro_entry["writable"], false);

    let rw_entry = paths
        .iter()
        .find(|p| p["path"].as_str().unwrap().contains("writable-src"))
        .unwrap();
    assert_eq!(rw_entry["ok"], true);
    assert_eq!(rw_entry["writable"], true);
    // Zero writes on probed directories
    assert_eq!(std::fs::read_dir(&rw_dir).unwrap().count(), 0);
}
