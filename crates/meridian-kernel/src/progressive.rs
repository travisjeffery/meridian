use crate::compaction::estimate_tokens_str;
use meridian_types::{
    CapabilityClass, DEFAULT_ALLOWED_SERVERS, SecurityLayer, SkillDocument, SkillSummary,
    ToolSummary, is_forbidden_server, normalize_server_name,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use thiserror::Error;

/// Maximum base Tier-0 prompt token budget across all permitted `mcp-mux` servers (docs/DESIGN.md §8.1).
pub const TIER0_MAX_TOKENS: u64 = 2_500;
/// Maximum pre-mounted read-only schema tokens before Turn 1 starts (docs/DESIGN.md §8.3).
pub const PRE_MOUNT_MAX_TOKENS: u32 = 3_000;
/// Maximum tools auto-pre-mounted before Turn 1.
pub const PRE_MOUNT_MAX_TOOLS: usize = 6;

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ProgressiveLoadError {
    #[error("security policy violation ({layer:?}): forbidden server/tool '{target}' ({rule})")]
    SecurityViolation {
        target: String,
        rule: String,
        layer: SecurityLayer,
    },
    #[error("tool not found in catalog: {0}")]
    ToolNotFound(String),
    #[error("skill not found: {0}")]
    SkillNotFound(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerDirectoryEntry {
    pub name: String,
    pub scope: String,
    pub classes: String,
}

/// Stage-0 compact 14-server directory rendered into Tier-0 (never includes `admitter`).
pub fn compact_server_directory(allowed_servers: &BTreeSet<String>) -> Vec<ServerDirectoryEntry> {
    let mut entries = Vec::new();
    for server in allowed_servers {
        let norm = normalize_server_name(server);
        if is_forbidden_server(&norm) {
            continue;
        }
        let (scope, classes) = server_domain_summary(&norm);
        entries.push(ServerDirectoryEntry {
            name: norm,
            scope: scope.to_string(),
            classes: classes.to_string(),
        });
    }
    entries
}

pub fn render_stage0_directory_block(allowed_servers: &BTreeSet<String>) -> String {
    let entries = compact_server_directory(allowed_servers);
    let mut out = String::from(
        "Discovery Meta-Tools (R0_Pure, always available):\n\
         - meridian.search_tools(query, servers?) -> search cached MCP tool catalog locally\n\
         - meridian.mount_tools(tool_ids[]) -> mount full JSON schemas monotonically into Tier 1\n\
         - meridian.load_skill(skill_id) -> load a domain runbook skill into Tier 1\n\
         - meridian.recall_cas(hash, mode: head|range|grep|jq, query?, offset?, max_bytes?) -> verbatim CAS recall\n\n\
         Permitted MCP Server Directory (14 servers; admitter permanently excluded):\n",
    );
    for e in entries {
        out.push_str(&format!("- {} [{}]: {}\n", e.name, e.classes, e.scope));
    }
    out
}

fn server_domain_summary(server: &str) -> (&'static str, &'static str) {
    match server {
        "context7" => ("Versioned library & framework API docs", "R2"),
        "deployer" => ("Environment configs, deployments & provisions", "R2/W2*"),
        "grafana" => ("Dashboards, Prometheus/Loki/ClickHouse queries", "R2/W2"),
        "kubernetes" => ("Cluster pods, logs, events, top & resources", "R2"),
        "linear" => ("Issues, projects, PRs, cycles & team workflows", "R2/W2"),
        "memory" => ("Read-only federated external memory store", "R2"),
        "notion" => ("Wiki pages, databases, comments & calendar", "R2/W2"),
        "playwright" => ("Headless browser snapshots & page actions", "R2/W2"),
        "radar" => ("Code & change risk review status", "R2"),
        "slack" => ("Channels, threads, search & messages", "R2/W2"),
        "unifi" => ("Local network devices, clients & telemetry", "R2/W2"),
        "victorialogs" => ("Structured log search, facets & stats", "R2"),
        "victoriametrics" => ("PromQL metrics, rules, alerts & series", "R2"),
        "victoriatraces" => ("Distributed traces, spans & service deps", "R2"),
        _ => ("Permitted MCP upstream connector", "R2/W2"),
    }
}

/// Full cached tool schema entry held in `ProgressiveToolCatalog`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalogToolEntry {
    pub tool_id: String,
    pub server: String,
    pub name: String,
    pub description: String,
    pub capability: CapabilityClass,
    pub input_schema: Value,
    pub estimated_tokens: u32,
}

impl CatalogToolEntry {
    pub fn render_tier1_schema(&self) -> String {
        let schema_compact =
            serde_json::to_string(&self.input_schema).unwrap_or_else(|_| "{}".to_string());
        format!(
            "TOOL {} [{}]: {}\nSCHEMA: {}",
            self.tool_id,
            self.capability.as_str(),
            self.description,
            schema_compact
        )
    }

    pub fn to_summary(&self, mounted: bool) -> ToolSummary {
        ToolSummary {
            tool_id: self.tool_id.clone(),
            server: self.server.clone(),
            name: self.name.clone(),
            description: self.description.clone(),
            capability: self.capability,
            estimated_tokens: self.estimated_tokens,
            mounted,
        }
    }
}

/// 3-Stage Progressive Tool Catalog (docs/DESIGN.md §8.3):
/// - Holds cached MCP schemas locally for `< 2 ms` zero-network search (`meridian.search_tools`)
/// - Enforces hard 3-layer `admitter` exclusion
/// - Supports monotonic Tier-1 tool mounting (`meridian.mount_tools`)
/// - Supports deterministic pre-turn read-only entity pre-mounting
#[derive(Debug, Clone)]
pub struct ProgressiveToolCatalog {
    allowed_servers: BTreeSet<String>,
    tools: BTreeMap<String, CatalogToolEntry>,
}

impl ProgressiveToolCatalog {
    pub fn with_defaults(allowed_servers: BTreeSet<String>) -> Self {
        let mut catalog = Self {
            allowed_servers,
            tools: BTreeMap::new(),
        };
        catalog.seed_builtin_catalog();
        catalog
    }

    pub fn allowed_servers(&self) -> &BTreeSet<String> {
        &self.allowed_servers
    }

    pub fn len(&self) -> usize {
        self.tools.len()
    }

    pub fn is_empty(&self) -> bool {
        self.tools.is_empty()
    }

    /// Upserts live-discovered tools for a permitted server (silently rejecting `admitter`!).
    pub fn upsert_server_tools(
        &mut self,
        server: &str,
        entries: Vec<(String, String, CapabilityClass, Value)>,
    ) -> Result<usize, ProgressiveLoadError> {
        let norm = normalize_server_name(server);
        if is_forbidden_server(&norm) {
            return Err(ProgressiveLoadError::SecurityViolation {
                target: server.to_string(),
                rule: "admitter_hard_excluded_catalog_upsert".to_string(),
                layer: SecurityLayer::ToolCall,
            });
        }
        if !self.allowed_servers.contains(&norm) {
            return Err(ProgressiveLoadError::SecurityViolation {
                target: server.to_string(),
                rule: format!("server_not_allowed:{norm}"),
                layer: SecurityLayer::ToolCall,
            });
        }

        let mut count = 0usize;
        for (name, description, capability, input_schema) in entries {
            if is_forbidden_server(&name) || capability == CapabilityClass::XForbidden {
                continue;
            }
            let tool_id = format!("{norm}.{name}");
            let schema_str = serde_json::to_string(&input_schema).unwrap_or_default();
            let est = (estimate_tokens_str(&description) + estimate_tokens_str(&schema_str) + 16)
                .min(u32::MAX as u64) as u32;
            self.tools.insert(
                tool_id.clone(),
                CatalogToolEntry {
                    tool_id,
                    server: norm.clone(),
                    name,
                    description,
                    capability,
                    input_schema,
                    estimated_tokens: est,
                },
            );
            count += 1;
        }
        Ok(count)
    }

    pub fn get_tool(&self, tool_id: &str) -> Option<&CatalogToolEntry> {
        self.tools.get(tool_id)
    }

    /// Stage-1 local discovery: `meridian.search_tools(query, servers?)` (< 2ms, zero network calls).
    pub fn search_tools(
        &self,
        query: &str,
        servers_filter: Option<&[String]>,
        already_mounted: &[String],
        limit: usize,
    ) -> Result<Vec<ToolSummary>, ProgressiveLoadError> {
        let mut allowed_filter: Option<BTreeSet<String>> = None;
        if let Some(srvs) = servers_filter {
            let mut set = BTreeSet::new();
            for s in srvs {
                if is_forbidden_server(s) {
                    return Err(ProgressiveLoadError::SecurityViolation {
                        target: s.clone(),
                        rule: "admitter_hard_excluded_search_tools".to_string(),
                        layer: SecurityLayer::ToolCall,
                    });
                }
                set.insert(normalize_server_name(s));
            }
            if !set.is_empty() {
                allowed_filter = Some(set);
            }
        }

        if is_forbidden_server(query) {
            return Err(ProgressiveLoadError::SecurityViolation {
                target: query.to_string(),
                rule: "admitter_hard_excluded_search_query".to_string(),
                layer: SecurityLayer::ToolCall,
            });
        }

        let mounted_set: BTreeSet<&str> = already_mounted.iter().map(|s| s.as_str()).collect();
        let terms: Vec<String> = query
            .split(|c: char| !c.is_alphanumeric() && c != '_' && c != '-')
            .map(|t| t.trim().to_ascii_lowercase())
            .filter(|t| t.len() >= 2)
            .collect();

        let mut scored: Vec<(f32, &CatalogToolEntry)> = Vec::new();
        for entry in self.tools.values() {
            if is_forbidden_server(&entry.server) || !self.allowed_servers.contains(&entry.server) {
                continue;
            }
            if let Some(ref f) = allowed_filter {
                if !f.contains(&entry.server) {
                    continue;
                }
            }

            if terms.is_empty() {
                scored.push((1.0, entry));
                continue;
            }

            let srv_low = entry.server.to_ascii_lowercase();
            let name_low = entry.name.to_ascii_lowercase();
            let desc_low = entry.description.to_ascii_lowercase();

            let mut score = 0.0f32;
            for term in &terms {
                if srv_low == *term {
                    score += 5.0;
                } else if srv_low.contains(term.as_str()) {
                    score += 2.5;
                }
                if name_low == *term {
                    score += 6.0;
                } else if name_low.contains(term.as_str()) {
                    score += 3.0;
                }
                if desc_low.contains(term.as_str()) {
                    score += 1.5;
                }
            }
            if score > 0.0 {
                // Slight preference for read-only tools on ties
                if entry.capability.is_read_only() {
                    score += 0.2;
                }
                scored.push((score, entry));
            }
        }

        scored.sort_by(|a, b| {
            b.0.total_cmp(&a.0)
                .then_with(|| a.1.tool_id.cmp(&b.1.tool_id))
        });
        scored.truncate(limit.max(1));

        Ok(scored
            .into_iter()
            .map(|(_, e)| e.to_summary(mounted_set.contains(e.tool_id.as_str())))
            .collect())
    }

    /// Monotonically appends requested tool IDs to `mounted_tools` (preserving existing order
    /// so Tier-1 Merkle KV-cache prefixes remain intact!).
    pub fn mount_tools_monotonic(
        &self,
        requested_tool_ids: &[String],
        current_mounted: &[String],
    ) -> Result<(Vec<String>, Vec<String>), ProgressiveLoadError> {
        let mut next = current_mounted.to_vec();
        let mut newly_added = Vec::new();

        for raw_id in requested_tool_ids {
            let tid = raw_id.trim();
            if is_forbidden_server(tid) {
                return Err(ProgressiveLoadError::SecurityViolation {
                    target: tid.to_string(),
                    rule: "admitter_hard_excluded_mount_tools".to_string(),
                    layer: SecurityLayer::ToolCall,
                });
            }
            let entry = self
                .tools
                .get(tid)
                .ok_or_else(|| ProgressiveLoadError::ToolNotFound(tid.to_string()))?;
            if is_forbidden_server(&entry.server) || !self.allowed_servers.contains(&entry.server) {
                return Err(ProgressiveLoadError::SecurityViolation {
                    target: entry.server.clone(),
                    rule: "server_not_allowed_mount_tools".to_string(),
                    layer: SecurityLayer::ToolCall,
                });
            }
            if !next.iter().any(|x| x == &entry.tool_id) {
                next.push(entry.tool_id.clone());
                newly_added.push(entry.tool_id.clone());
            }
        }

        Ok((next, newly_added))
    }

    /// Renders full Tier-1 schemas in exact monotonic mount order.
    pub fn render_mounted_schemas(&self, mounted_tools: &[String]) -> String {
        let mut parts = Vec::new();
        for tid in mounted_tools {
            if let Some(entry) = self.tools.get(tid) {
                parts.push(entry.render_tier1_schema());
            } else {
                parts.push(format!("TOOL {tid} (schema pending discovery)"));
            }
        }
        parts.join("\n")
    }

    /// Stage-1 Pre-Turn Entity Pre-Mounter (docs/DESIGN.md §8.3):
    /// Deterministically inspects user prompt keywords/patterns (e.g. `k8s`, `pod`, `INF-123`,
    /// `grafana`, `promql`, `logs`, `#channel`, `notion`) and pre-mounts up to 6 core read-only
    /// tools (`< 3,000` tokens) monotonically before Turn 1 starts!
    pub fn pre_mount_for_prompt(&self, prompt: &str, current_mounted: &[String]) -> Vec<String> {
        let lower = prompt.to_ascii_lowercase();
        let mut candidates: Vec<&'static str> = Vec::new();

        if lower.contains("k8s")
            || lower.contains("kube")
            || lower.contains("pod")
            || lower.contains("namespace")
            || lower.contains("crashloop")
            || lower.contains("deployment")
        {
            candidates.extend([
                "kubernetes.pods_list",
                "kubernetes.pods_log",
                "kubernetes.events_list",
            ]);
        }
        if lower.contains("linear")
            || lower.contains("ticket")
            || lower.contains("issue")
            || contains_linear_issue_key(prompt)
        {
            candidates.extend(["linear.ListIssues", "linear.RetrieveEntities"]);
        }
        if lower.contains("grafana") || lower.contains("dashboard") {
            candidates.extend(["grafana.search_dashboards", "grafana.query_prometheus"]);
        }
        if lower.contains("promql")
            || lower.contains("metric")
            || lower.contains("victoriametrics")
            || lower.contains("5xx")
            || lower.contains("latency")
        {
            candidates.extend(["victoriametrics.query", "victoriametrics.alerts"]);
        }
        if lower.contains("logs") || lower.contains("victorialogs") || lower.contains("error") {
            candidates.extend(["victorialogs.query", "victorialogs.hits"]);
        }
        if lower.contains("trace") || lower.contains("span") || lower.contains("victoriatraces") {
            candidates.extend(["victoriatraces.traces", "victoriatraces.services"]);
        }
        if lower.contains("slack") || prompt.contains('#') {
            candidates.extend([
                "slack.conversations_history",
                "slack.conversations_search_messages",
            ]);
        }
        if lower.contains("notion") || lower.contains("wiki") || lower.contains("runbook") {
            candidates.extend(["notion.notion-search", "notion.notion-fetch"]);
        }
        if lower.contains("deploy") || lower.contains("environment") {
            candidates.extend(["deployer.getServiceDeployments", "deployer.getHealth"]);
        }
        if lower.contains("unifi") || lower.contains("wifi") || lower.contains("network") {
            candidates.extend(["unifi.list_devices", "unifi.list_clients"]);
        }
        if lower.contains("docs") || lower.contains("library") || lower.contains("context7") {
            candidates.extend(["context7.resolve-library-id", "context7.query-docs"]);
        }
        if lower.contains("radar") {
            candidates.push("radar.radar_status");
        }

        let mut to_mount = Vec::new();
        let mut budget_used = 0u32;

        for tid in candidates {
            if to_mount.len() >= PRE_MOUNT_MAX_TOOLS {
                break;
            }
            if current_mounted.iter().any(|x| x == tid) || to_mount.iter().any(|x| x == tid) {
                continue;
            }
            let Some(entry) = self.tools.get(tid) else {
                continue;
            };
            // Pre-mounter ONLY mounts strictly read-only tools on permitted servers!
            if !entry.capability.is_read_only() || !self.allowed_servers.contains(&entry.server) {
                continue;
            }
            if budget_used.saturating_add(entry.estimated_tokens) > PRE_MOUNT_MAX_TOKENS {
                continue;
            }
            budget_used = budget_used.saturating_add(entry.estimated_tokens);
            to_mount.push(entry.tool_id.clone());
        }

        to_mount
    }

    fn seed_builtin_catalog(&mut self) {
        let seeds: &[(&str, &str, &str, CapabilityClass, Value)] = &[
            (
                "context7",
                "resolve-library-id",
                "Resolve a package or library name to a Context7 library identifier.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{"libraryName":{"type":"string"}},"required":["libraryName"]}),
            ),
            (
                "context7",
                "query-docs",
                "Query versioned library documentation and API examples.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{"libraryId":{"type":"string"},"query":{"type":"string"}},"required":["libraryId","query"]}),
            ),
            (
                "deployer",
                "getHealth",
                "Check Deployer control-plane health status.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{}}),
            ),
            (
                "deployer",
                "getServiceDeployments",
                "List service deployments across configured environments.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{"environment":{"type":"string"}}}),
            ),
            (
                "deployer",
                "provision",
                "Stage a high-risk environment provisioning plan (requires WebAuthn approval).",
                CapabilityClass::W2WriteExternal,
                json!({"type":"object","properties":{"environment":{"type":"string"},"service":{"type":"string"}},"required":["environment"]}),
            ),
            (
                "grafana",
                "search_dashboards",
                "Search Grafana dashboards by title or tag.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{"query":{"type":"string"}}}),
            ),
            (
                "grafana",
                "query_prometheus",
                "Run a PromQL query against a Grafana Prometheus datasource.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{"datasourceUid":{"type":"string"},"expr":{"type":"string"}},"required":["expr"]}),
            ),
            (
                "grafana",
                "query_loki_logs",
                "Query structured Loki logs from Grafana.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{"datasourceUid":{"type":"string"},"logql":{"type":"string"}},"required":["logql"]}),
            ),
            (
                "kubernetes",
                "pods_list",
                "List Kubernetes pods across namespaces with status and restart counts.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{"namespace":{"type":"string"}}}),
            ),
            (
                "kubernetes",
                "pods_log",
                "Fetch recent logs for a specific Kubernetes pod and container.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{"name":{"type":"string"},"namespace":{"type":"string"},"tail":{"type":"integer"}},"required":["name","namespace"]}),
            ),
            (
                "kubernetes",
                "events_list",
                "List recent Kubernetes cluster events and warnings.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{"namespace":{"type":"string"}}}),
            ),
            (
                "kubernetes",
                "nodes_top",
                "Inspect Kubernetes node CPU and memory utilization.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{}}),
            ),
            (
                "linear",
                "ListIssues",
                "List Linear issues filtered by team, assignee, state, or query.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{"team":{"type":"string"},"query":{"type":"string"}}}),
            ),
            (
                "linear",
                "RetrieveEntities",
                "Retrieve full Linear issue, project, or initiative details by key or ID.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{"ids":{"type":"array","items":{"type":"string"}}}}),
            ),
            (
                "linear",
                "PostComment",
                "Stage a Linear issue comment draft for approval.",
                CapabilityClass::W2WriteExternal,
                json!({"type":"object","properties":{"issueId":{"type":"string"},"body":{"type":"string"}},"required":["issueId","body"]}),
            ),
            (
                "memory",
                "memory_list",
                "Read-only list of entries from the external mcp-mux memory server.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{"limit":{"type":"integer"}}}),
            ),
            (
                "memory",
                "memory_search",
                "Read-only federated search on the external mcp-mux memory server.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{"query":{"type":"string"}},"required":["query"]}),
            ),
            (
                "notion",
                "notion-search",
                "Search Notion pages, runbooks, and databases.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{"query":{"type":"string"}},"required":["query"]}),
            ),
            (
                "notion",
                "notion-fetch",
                "Fetch full contents of a Notion page or database by ID/URL.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{"id":{"type":"string"}},"required":["id"]}),
            ),
            (
                "notion",
                "notion-update-page",
                "Stage a Notion page edit draft for human approval.",
                CapabilityClass::W2WriteExternal,
                json!({"type":"object","properties":{"page_id":{"type":"string"},"content":{"type":"string"}},"required":["page_id"]}),
            ),
            (
                "playwright",
                "browser_snapshot",
                "Capture an accessibility snapshot of the current headless browser page.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{}}),
            ),
            (
                "radar",
                "radar_status",
                "Check Radar code review and risk assessment status.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{}}),
            ),
            (
                "slack",
                "conversations_history",
                "Read recent messages from a Slack channel.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{"channel_id":{"type":"string"},"limit":{"type":"integer"}},"required":["channel_id"]}),
            ),
            (
                "slack",
                "conversations_search_messages",
                "Search Slack messages across channels.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{"query":{"type":"string"}},"required":["query"]}),
            ),
            (
                "slack",
                "conversations_unreads",
                "Read unread Slack conversations and mentions.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{}}),
            ),
            (
                "slack",
                "conversations_add_message",
                "Stage a Slack message draft to a channel or thread for approval.",
                CapabilityClass::W2WriteExternal,
                json!({"type":"object","properties":{"channel_id":{"type":"string"},"text":{"type":"string"}},"required":["channel_id","text"]}),
            ),
            (
                "unifi",
                "list_devices",
                "List UniFi network gateways, switches, and access points.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{}}),
            ),
            (
                "unifi",
                "list_clients",
                "List connected UniFi network clients and signal stats.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{}}),
            ),
            (
                "victorialogs",
                "query",
                "Run a LogsQL query against VictoriaLogs.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{"query":{"type":"string"},"limit":{"type":"integer"}},"required":["query"]}),
            ),
            (
                "victorialogs",
                "hits",
                "Aggregate log hit counts over time buckets in VictoriaLogs.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{"query":{"type":"string"},"step":{"type":"string"}},"required":["query"]}),
            ),
            (
                "victoriametrics",
                "query",
                "Execute an instant PromQL/MetricsQL query in VictoriaMetrics.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{"query":{"type":"string"}},"required":["query"]}),
            ),
            (
                "victoriametrics",
                "alerts",
                "List active firing and pending alerts in VictoriaMetrics.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{}}),
            ),
            (
                "victoriatraces",
                "traces",
                "Search distributed traces by service, operation, or duration.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{"service":{"type":"string"},"limit":{"type":"integer"}}}),
            ),
            (
                "victoriatraces",
                "services",
                "List instrumented services reporting spans to VictoriaTraces.",
                CapabilityClass::R2ReadExternal,
                json!({"type":"object","properties":{}}),
            ),
        ];

        for &(server, name, desc, cap, ref schema) in seeds {
            if self.allowed_servers.contains(server) {
                let tool_id = format!("{server}.{name}");
                let schema_str = serde_json::to_string(schema).unwrap_or_default();
                let est = (estimate_tokens_str(desc) + estimate_tokens_str(&schema_str) + 16)
                    .min(u32::MAX as u64) as u32;
                self.tools.insert(
                    tool_id.clone(),
                    CatalogToolEntry {
                        tool_id,
                        server: server.to_string(),
                        name: name.to_string(),
                        description: desc.to_string(),
                        capability: cap,
                        input_schema: schema.clone(),
                        estimated_tokens: est,
                    },
                );
            }
        }
    }
}

/// Detects Linear-style issue keys like `INF-123` or `ENG-42` without heavy regex allocation.
fn contains_linear_issue_key(s: &str) -> bool {
    for token in s.split(|c: char| !c.is_ascii_alphanumeric() && c != '-') {
        if let Some((prefix, num)) = token.split_once('-') {
            if (2..=6).contains(&prefix.len())
                && prefix.chars().all(|c| c.is_ascii_uppercase())
                && !num.is_empty()
                && num.chars().all(|c| c.is_ascii_digit())
            {
                return true;
            }
        }
    }
    false
}

/// Stage-2 Progressive Skill Registry (docs/DESIGN.md §8.3).
/// Loads versioned local Markdown+YAML skills from `~/.config/meridian/skills/` alongside built-in skills.
#[derive(Debug, Clone)]
pub struct SkillRegistry {
    skills: BTreeMap<String, SkillDocument>,
}

impl SkillRegistry {
    pub fn load(skills_dir: Option<&Path>) -> Self {
        let mut reg = Self {
            skills: BTreeMap::new(),
        };
        reg.seed_builtin_skills();
        if let Some(dir) = skills_dir {
            reg.load_dir(dir);
        }
        reg
    }

    fn load_dir(&mut self, dir: &Path) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let is_md = path
                .extension()
                .and_then(|e| e.to_str())
                .map(|e| e.eq_ignore_ascii_case("md"))
                .unwrap_or(false);
            if !is_md {
                continue;
            }
            if let Ok(raw) = std::fs::read_to_string(&path) {
                let stem = path
                    .file_stem()
                    .and_then(|s| s.to_str())
                    .unwrap_or("custom-skill")
                    .to_ascii_lowercase();
                let doc = parse_markdown_skill(&stem, &raw, Some(path.display().to_string()));
                self.skills.insert(doc.skill_id.clone(), doc);
            }
        }
    }

    pub fn list_summaries(&self, loaded_ids: &[String]) -> Vec<SkillSummary> {
        let loaded_set: BTreeSet<&str> = loaded_ids.iter().map(|s| s.as_str()).collect();
        self.skills
            .values()
            .map(|doc| SkillSummary {
                skill_id: doc.skill_id.clone(),
                title: doc.title.clone(),
                description: doc.description.clone(),
                tags: doc.tags.clone(),
                estimated_tokens: estimate_tokens_str(&doc.body_markdown) as u32,
                loaded: loaded_set.contains(doc.skill_id.as_str()),
            })
            .collect()
    }

    pub fn get(&self, skill_id: &str) -> Option<&SkillDocument> {
        self.skills.get(skill_id.trim())
    }

    /// Monotonically appends a skill into `loaded_skills` (Tier-1 cache stability).
    pub fn load_skill_monotonic(
        &self,
        skill_id: &str,
        current_loaded: &[String],
    ) -> Result<(Vec<String>, SkillDocument), ProgressiveLoadError> {
        let doc = self
            .get(skill_id)
            .ok_or_else(|| ProgressiveLoadError::SkillNotFound(skill_id.to_string()))?
            .clone();
        let mut next = current_loaded.to_vec();
        if !next.iter().any(|s| s == &doc.skill_id) {
            next.push(doc.skill_id.clone());
        }
        Ok((next, doc))
    }

    pub fn render_loaded_skills(&self, loaded_ids: &[String]) -> String {
        let mut parts = Vec::new();
        for sid in loaded_ids {
            if let Some(doc) = self.skills.get(sid) {
                parts.push(format!(
                    "SKILL {} ({}):\n{}",
                    doc.skill_id, doc.title, doc.body_markdown
                ));
            }
        }
        parts.join("\n\n")
    }

    /// Returns a cloned registry with additional Markdown appended to `skill_id` in memory
    /// (used for sandboxed reflector evaluation without touching files on disk).
    pub fn with_appended_markdown(&self, skill_id: &str, added_markdown: &str) -> Self {
        let mut next = self.clone();
        let key = skill_id.trim();
        if let Some(doc) = next.skills.get_mut(key) {
            if !doc.body_markdown.is_empty() && !doc.body_markdown.ends_with('\n') {
                doc.body_markdown.push('\n');
            }
            doc.body_markdown.push_str(added_markdown);
        } else {
            next.skills.insert(
                key.to_string(),
                SkillDocument {
                    skill_id: key.to_string(),
                    title: format!("Meridian Skill: {key}"),
                    description: "Sandbox candidate skill refinement".to_string(),
                    tags: vec!["reflected".into()],
                    body_markdown: added_markdown.to_string(),
                    source_path: None,
                },
            );
        }
        next
    }

    fn seed_builtin_skills(&mut self) {
        let builtins = [
            SkillDocument {
                skill_id: "incident-triage".to_string(),
                title: "Production Incident Triage".to_string(),
                description: "Correlate VictoriaMetrics alerts, VictoriaLogs errors, and Kubernetes pod state before drafting any Slack/Linear update.".to_string(),
                tags: vec!["sre".into(), "observability".into(), "k8s".into()],
                body_markdown: "1. Query victoriametrics.alerts and victoriametrics.query for 5xx/latency.\n2. Narrow victorialogs.query by namespace and service.\n3. Inspect kubernetes.pods_list and kubernetes.events_list.\n4. Stage any Slack/Linear communication via W2 draft-before-send approval.".to_string(),
                source_path: None,
            },
            SkillDocument {
                skill_id: "k8s-pod-debug".to_string(),
                title: "Kubernetes Pod CrashLoop Diagnostics".to_string(),
                description: "Step-by-step read-only pod, event, log, and node pressure checklist.".to_string(),
                tags: vec!["kubernetes".into(), "pods".into()],
                body_markdown: "1. List pods in target namespace with kubernetes.pods_list.\n2. Pull tail logs via kubernetes.pods_log (tail=100).\n3. Check OOMKilled/scheduling warnings with kubernetes.events_list and kubernetes.nodes_top.".to_string(),
                source_path: None,
            },
            SkillDocument {
                skill_id: "linear-status-sync".to_string(),
                title: "Linear & Slack Status Sync".to_string(),
                description: "Summarize Linear Infra issues and stage concise approval-gated updates.".to_string(),
                tags: vec!["linear".into(), "slack".into(), "planning".into()],
                body_markdown: "1. Read active tickets via linear.ListIssues.\n2. Cross-check recent discussions with slack.conversations_search_messages.\n3. Present concise status table; any external comment or Slack post must stage an Inbox draft.".to_string(),
                source_path: None,
            },
            SkillDocument {
                skill_id: "memory-hygiene".to_string(),
                title: "Bi-Temporal Memory Hygiene".to_string(),
                description: "Guidelines for superseding outdated facts, verifying valid_from/valid_to windows, and gating untrusted turn proposals.".to_string(),
                tags: vec!["memory".into(), "atlas".into()],
                body_markdown: "1. Never erase historical belief—always supersede outdated claims with valid_from/valid_to.\n2. Stage facts extracted from untrusted external tool outputs as pending MemoryProposals.\n3. Respect pinned UserAsserted preferences.".to_string(),
                source_path: None,
            },
        ];
        for doc in builtins {
            self.skills.insert(doc.skill_id.clone(), doc);
        }
    }
}

fn parse_markdown_skill(default_id: &str, raw: &str, source_path: Option<String>) -> SkillDocument {
    let mut skill_id = default_id.to_string();
    let mut title = default_id.to_string();
    let mut description = String::new();
    let mut tags = Vec::new();
    let mut body = raw.to_string();

    if let Some(rest) = raw.strip_prefix("---\n") {
        if let Some(end_idx) = rest.find("\n---") {
            let fm = &rest[..end_idx];
            body = rest[end_idx + 4..].trim().to_string();
            for line in fm.lines() {
                if let Some((k, v)) = line.split_once(':') {
                    let val = v.trim().trim_matches('"').trim_matches('\'');
                    match k.trim().to_ascii_lowercase().as_str() {
                        "id" | "name" => {
                            if !val.is_empty() {
                                skill_id = val.to_ascii_lowercase();
                            }
                        }
                        "title" => {
                            if !val.is_empty() {
                                title = val.to_string();
                            }
                        }
                        "description" => description = val.to_string(),
                        "tags" => {
                            tags = val
                                .trim_matches(['[', ']'])
                                .split(',')
                                .map(|t| t.trim().trim_matches(['"', '\'']).to_string())
                                .filter(|t| !t.is_empty())
                                .collect();
                        }
                        _ => {}
                    }
                }
            }
        }
    }
    if description.is_empty() {
        description = body
            .lines()
            .find(|l| !l.trim().is_empty())
            .unwrap_or("Local skill runbook")
            .trim()
            .to_string();
    }

    SkillDocument {
        skill_id,
        title,
        description,
        tags,
        body_markdown: body,
        source_path,
    }
}

pub fn default_allowed_server_set() -> BTreeSet<String> {
    DEFAULT_ALLOWED_SERVERS
        .iter()
        .map(|s| (*s).to_string())
        .collect()
}
