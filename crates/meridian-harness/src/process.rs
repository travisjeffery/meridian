use std::time::Duration;
use tokio::process::Child;

/// Env variables stripped from every chat subprocess so workers can never access raw mcp-mux
/// tokens or unrelated API credentials directly.
pub const STRIPPED_ENV_VARS: &[&str] = &[
    "MCP_MUX_TOKEN",
    "MERIDIAN_MCP_TOKEN",
    "AWS_SECRET_ACCESS_KEY",
    "AWS_SESSION_TOKEN",
];

/// Terminates a child process group cleanly: SIGINT -> wait up to 2000ms -> SIGKILL on `-pgid`,
/// then awaits the child so zero orphan or zombie processes ever remain.
pub async fn kill_process_group_and_reap(child: &mut Child) {
    #[cfg(unix)]
    if let Some(pid) = child.id() {
        let pgid = -(pid as libc::pid_t);
        // SAFETY: sending POSIX signal to child's own process group created with process_group(0).
        unsafe {
            libc::kill(pgid, libc::SIGINT);
        }
        if tokio::time::timeout(Duration::from_millis(2000), child.wait())
            .await
            .is_ok()
        {
            return;
        }
        unsafe {
            libc::kill(pgid, libc::SIGKILL);
        }
    }

    let _ = child.kill().await;
    let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
}
