use meridian_types::{CapabilityClass, is_forbidden_server, normalize_server_name};

/// Fail-closed deterministic capability classifier (docs/DESIGN.md §9.1).
/// - Any reference to `admitter` -> `XForbidden`.
/// - Explicitly known read-only tools across the 14 permitted servers -> `R2ReadExternal`.
/// - Everything else (mutating or unknown tools) -> `W2WriteExternal` (blocked in Sprint 1).
pub fn classify_tool_capability(server: &str, tool: &str) -> CapabilityClass {
    if is_forbidden_server(server) || is_forbidden_server(tool) {
        return CapabilityClass::XForbidden;
    }

    let s = normalize_server_name(server);
    let t = tool.trim().to_ascii_lowercase();

    // First reject obvious mutating / destructive verbs even if embedded in names
    const WRITE_PREFIXES: &[&str] = &[
        "create",
        "delete",
        "remove",
        "update",
        "edit",
        "put",
        "post",
        "add_",
        "set_",
        "upsert",
        "merge",
        "retire",
        "restore",
        "apply",
        "provision",
        "run_",
        "stop_",
        "start_",
        "spawn_",
        "send_",
        "prompt_",
        "submit_",
        "approve",
        "reject",
        "enable_",
        "disable_",
        "pin_",
        "share_",
        "move_",
        "duplicate_",
        "convert_",
        "link_",
        "resolve_",
        "reopen",
        "cancel",
        "write",
        "click",
        "fill",
        "type",
        "drag",
        "drop",
        "press_",
        "upload",
        "navigate",
        "commit_",
        "consolidate",
        "distill",
        "cleanup",
        "unquarantine",
        "store",
        "reactions_",
        "conversations_join",
        "conversations_leave",
        "conversations_mark",
        "conversations_add_message",
        "saved_clear",
        "saved_update",
        "usergroups_create",
        "usergroups_update",
        "usergroups_users_update",
        "alerting_manage",
    ];
    if WRITE_PREFIXES.iter().any(|p| t.starts_with(p)) {
        return CapabilityClass::W2WriteExternal;
    }

    // Explicit read-only allowlists per server (fail-closed for unknown tools!)
    let is_read_only = match s.as_str() {
        "context7" => matches!(t.as_str(), "resolve-library-id" | "query-docs"),
        "kubernetes" => matches!(
            t.as_str(),
            "events_list"
                | "namespaces_list"
                | "nodes_top"
                | "pods_get"
                | "pods_list"
                | "pods_list_in_namespace"
                | "pods_log"
                | "pods_top"
                | "resources_get"
                | "resources_list"
        ),
        "victoriametrics" => matches!(
            t.as_str(),
            "active_queries"
                | "alerts"
                | "documentation"
                | "explain_query"
                | "label_values"
                | "labels"
                | "metric_statistics"
                | "metrics"
                | "metrics_metadata"
                | "prettify_query"
                | "query"
                | "query_range"
                | "rules"
                | "series"
                | "top_queries"
                | "tsdb_status"
        ),
        "victorialogs" => matches!(
            t.as_str(),
            "documentation"
                | "facets"
                | "field_names"
                | "field_values"
                | "flags"
                | "hits"
                | "query"
                | "stats_query"
                | "stats_query_range"
                | "stream_field_names"
                | "stream_field_values"
                | "stream_ids"
                | "streams"
        ),
        "victoriatraces" => matches!(
            t.as_str(),
            "dependencies"
                | "documentation"
                | "service_operations"
                | "services"
                | "trace"
                | "traces"
        ),
        "grafana" => matches!(
            t.as_str(),
            "describe_clickhouse_table"
                | "generate_deeplink"
                | "get_annotation_tags"
                | "get_annotations"
                | "get_dashboard_by_uid"
                | "get_dashboard_panel_queries"
                | "get_dashboard_property"
                | "get_dashboard_summary"
                | "get_datasource"
                | "get_panel_image"
                | "get_plugin"
                | "list_clickhouse_tables"
                | "list_datasources"
                | "list_loki_label_names"
                | "list_loki_label_values"
                | "list_prometheus_label_names"
                | "list_prometheus_label_values"
                | "list_prometheus_metric_metadata"
                | "list_prometheus_metric_names"
                | "query_clickhouse"
                | "query_loki_logs"
                | "query_loki_patterns"
                | "query_loki_stats"
                | "query_prometheus"
                | "query_prometheus_histogram"
                | "search_dashboards"
                | "search_folders"
        ),
        "slack" => matches!(
            t.as_str(),
            "channels_list"
                | "channels_me"
                | "conversations_history"
                | "conversations_replies"
                | "conversations_search_messages"
                | "conversations_unreads"
                | "saved_list"
                | "usergroups_list"
                | "usergroups_me"
                | "users_search"
        ),
        "linear" => {
            t.starts_with("list")
                || t.starts_with("get")
                || t.starts_with("query")
                || t.starts_with("search")
                || t.starts_with("read")
                || t.starts_with("retrieve")
                || t.starts_with("describe")
                || t.starts_with("aggregate")
                || t.starts_with("check")
                || t.starts_with("view")
                || t.starts_with("suggest")
        }
        "notion" => {
            t == "notion-fetch"
                || t == "notion-search"
                || t == "notion-connector-search"
                || t == "notion-memory-search"
                || t == "notion-search-agents"
                || t == "notion-search-sessions"
                || t.starts_with("notion-get-")
                || t.starts_with("notion-list-")
                || t.starts_with("notion-query-")
                || t.starts_with("notion-read-")
                || t.starts_with("notion-view-")
                || t.starts_with("notion-calendar-list-")
        }
        "deployer" => matches!(
            t.as_str(),
            "getclouddeploymentconfigs"
                | "getclouddeployments"
                | "getclouds"
                | "getdrreadinessrun"
                | "getenvironment"
                | "getenvironmentsinternal"
                | "getglobaldeploymentconfigs"
                | "gethealth"
                | "getprovision"
                | "getprovisionstatus"
                | "getregions"
                | "getservicedeploymentconfigs"
                | "getservicedeploymentinstanceconfigs"
                | "getservicedeployments"
        ),
        "memory" => matches!(
            t.as_str(),
            "get_bootstrap_profile"
                | "get_onboarding_guide"
                | "get_quarantined_memories"
                | "memory_conflicts"
                | "memory_detail"
                | "memory_explore"
                | "memory_graph"
                | "memory_health"
                | "memory_list"
                | "memory_quality"
                | "memory_search"
                | "memory_stats"
                | "mistake_note_search"
        ),
        "radar" => matches!(t.as_str(), "radar_status" | "radar_review"),
        "unifi" => {
            t.starts_with("get_")
                || t.starts_with("list_")
                || t.starts_with("status")
                || t.starts_with("search_")
        }
        "playwright" => matches!(
            t.as_str(),
            "browser_snapshot"
                | "browser_take_screenshot"
                | "browser_console_messages"
                | "browser_network_requests"
                | "browser_tabs"
        ),
        "meridian" => {
            return CapabilityClass::R0Pure;
        }
        _ => false,
    };

    if is_read_only {
        CapabilityClass::R2ReadExternal
    } else {
        CapabilityClass::W2WriteExternal
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fail_closed_classification() {
        assert_eq!(
            classify_tool_capability("admitter", "my_access"),
            CapabilityClass::XForbidden
        );
        assert_eq!(
            classify_tool_capability("kubernetes", "pods_list"),
            CapabilityClass::R2ReadExternal
        );
        assert_eq!(
            classify_tool_capability("slack", "conversations_history"),
            CapabilityClass::R2ReadExternal
        );
        assert_eq!(
            classify_tool_capability("slack", "conversations_add_message"),
            CapabilityClass::W2WriteExternal
        );
        assert_eq!(
            classify_tool_capability("deployer", "getHealth"),
            CapabilityClass::R2ReadExternal
        );
        assert_eq!(
            classify_tool_capability("deployer", "applyProvision"),
            CapabilityClass::W2WriteExternal
        );
        // Unknown tool on allowed server fails closed as W2WriteExternal!
        assert_eq!(
            classify_tool_capability("grafana", "totally_unknown_future_tool"),
            CapabilityClass::W2WriteExternal
        );
    }
}
