pub mod consolidation;
pub mod embedder;
pub mod graph;
pub mod importer;
pub mod proposals;
pub mod simd;

pub use consolidation::{ConsolidationCandidate, DUPLICATE_COSINE_THRESHOLD};
pub use embedder::{
    DeterministicLocalEmbedder, EMBED_DIM, Embedder, EmbedderError, OnnxEmbedder, build_embedder,
};
pub use graph::{
    BiTemporalSearchParams, DEFAULT_CHANNEL_TOP_N, DEFAULT_DECAY_LAMBDA,
    DEFAULT_RETRIEVAL_TOKEN_BUDGET, HOP_DECAY, MMR_LAMBDA, MemoryError, MemoryGraph,
    MemoryGraphSnapshot, RecordClaimInput, RecordEdgeInput, compute_salience,
    estimate_claim_tokens,
};
pub use importer::{
    ALLOWED_READONLY_MEMORY_IMPORT_TOOLS, ImportedMemoryItem, McpImportReport,
    McpMuxMemoryReadOnlySource, ReadOnlyMcpMemorySource, parse_mcp_memory_payload,
};
pub use proposals::SubmitProposalInput;
pub use simd::{VectorSlab, decode_f32_le, dot_f32, dot_i8_768, encode_f32_le, quantize_i8};

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Router, extract::Path as AxumPath, routing::post};
    use meridian_mcp::McpMuxClient;
    use meridian_types::{EventId, McpConfig};
    use serde_json::{Value, json};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tempfile::tempdir;

    #[tokio::test]
    async fn readonly_mcp_memory_importer_never_writes_back() {
        let read_calls = Arc::new(AtomicUsize::new(0));
        let write_calls = Arc::new(AtomicUsize::new(0));
        let rc = read_calls.clone();
        let wc = write_calls.clone();

        let app = Router::new().route(
            "/{server}/mcp",
            post(
                move |AxumPath(server): AxumPath<String>, axum::Json(req): axum::Json<Value>| {
                    let rc = rc.clone();
                    let wc = wc.clone();
                    async move {
                        let method = req["method"].as_str().unwrap_or("");
                        if method == "tools/call" {
                            let tool = req["params"]["name"].as_str().unwrap_or("");
                            assert_eq!(server, "memory");
                            if tool == "memory_list" {
                                rc.fetch_add(1, Ordering::SeqCst);
                                let payload = json!({
                                    "memories": [
                                        {
                                            "id": "ext-1",
                                            "entity": "Meridian",
                                            "kind": "project",
                                            "predicate": "primary_language",
                                            "content": "Meridian is written in Rust with an embedded Svelte 5 PWA"
                                        },
                                        {
                                            "id": "ext-2",
                                            "entity": "Omarchy",
                                            "kind": "system",
                                            "predicate": "host_os",
                                            "content": "Primary workstation runs Omarchy Linux on Ryzen 9 7950X"
                                        }
                                    ]
                                })
                                .to_string();
                                return axum::Json(json!({
                                    "jsonrpc": "2.0",
                                    "id": 1,
                                    "result": {
                                        "content": [{ "type": "text", "text": payload }]
                                    }
                                }));
                            } else {
                                wc.fetch_add(1, Ordering::SeqCst);
                            }
                        }
                        axum::Json(json!({
                            "jsonrpc": "2.0",
                            "id": 1,
                            "result": {}
                        }))
                    }
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let tmp = tempdir().unwrap();
        let mut cfg = McpConfig::default();
        cfg.base_url = format!("http://{addr}");
        cfg.token_path = tmp.path().join("missing-token");
        let client = McpMuxClient::from_config(&cfg).unwrap();

        // Importer policy guard rejects any write tool on memory server
        assert!(McpMuxMemoryReadOnlySource::assert_tool_is_readonly("memory_store").is_err());
        assert!(McpMuxMemoryReadOnlySource::assert_tool_is_readonly("memory_delete").is_err());
        assert!(McpMuxMemoryReadOnlySource::assert_tool_is_readonly("memory_update").is_err());

        let source = McpMuxMemoryReadOnlySource::new(client);
        let graph =
            MemoryGraph::open_in_memory(Arc::new(DeterministicLocalEmbedder::new())).unwrap();

        // First import (gated as pending proposals)
        let rep1 = graph
            .import_readonly_from_mcp(
                &source,
                EventId::from_parts(1_766_707_200_000, 1),
                100,
                true,
                1_766_707_200_000,
            )
            .await
            .unwrap();
        assert_eq!(rep1.fetched_count, 2);
        assert_eq!(rep1.imported_count, 2);
        assert_eq!(rep1.skipped_duplicates, 0);
        assert!(rep1.read_only_verified);

        // Second import is idempotent (0 new imports, 2 skipped)
        let rep2 = graph
            .import_readonly_from_mcp(
                &source,
                EventId::from_parts(1_766_707_200_000, 2),
                100,
                true,
                1_766_707_200_500,
            )
            .await
            .unwrap();
        assert_eq!(rep2.imported_count, 0);
        assert_eq!(rep2.skipped_duplicates, 2);

        // Zero write calls ever sent to mcp-mux memory server!
        assert_eq!(write_calls.load(Ordering::SeqCst), 0);
        assert_eq!(read_calls.load(Ordering::SeqCst), 2);
    }
}
