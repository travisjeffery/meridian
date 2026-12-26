use crate::embedder::{EMBED_DIM, Embedder, EmbedderError};
use crate::simd::{VectorSlab, decode_f32_le, dot_f32, encode_f32_le};
use aho_corasick::{AhoCorasick, AhoCorasickBuilder, MatchKind};
use meridian_types::{
    CasHash, ClaimId, EdgeId, EntityId, EntityKind, EpisodeId, EventId, MemoryClaim, MemoryEdge,
    MemoryEntity, MemoryEpisode, MemorySearchHit, MemorySourceKind, ThreadId, TimestampMs, TraceId,
};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::Path;
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use thiserror::Error;

const INITIAL_SCHEMA_SQL: &str = include_str!("../../../migrations/0001_initial.sql");
const SPRINT2_SCHEMA_SQL: &str = include_str!("../../../migrations/0002_sprint2.sql");
const SPRINT3_SCHEMA_SQL: &str = include_str!("../../../migrations/0003_sprint3.sql");

pub const DEFAULT_RETRIEVAL_TOKEN_BUDGET: u64 = 3_000;
pub const DEFAULT_CHANNEL_TOP_N: usize = 60;
pub const DEFAULT_DECAY_LAMBDA: f32 = 0.008;
pub const HOP_DECAY: f32 = 0.55;
pub const MMR_LAMBDA: f32 = 0.75;

#[derive(Debug, Error)]
pub enum MemoryError {
    #[error("sqlite error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("embedder error: {0}")]
    Embedder(#[from] EmbedderError),
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("claim not found: {0}")]
    ClaimNotFound(ClaimId),
    #[error("entity not found: {0}")]
    EntityNotFound(EntityId),
    #[error("proposal not found: {0}")]
    ProposalNotFound(meridian_types::ProposalId),
    #[error("proposal {0} is already decided ({1:?})")]
    ProposalAlreadyDecided(
        meridian_types::ProposalId,
        meridian_types::MemoryProposalStatus,
    ),
    #[error("corrupt memory row: {0}")]
    CorruptRow(String),
    #[error("importer policy violation: {0}")]
    ImporterPolicy(String),
    #[error("invalid input: {0}")]
    InvalidInput(String),
}

#[derive(Debug, Clone)]
pub struct RecordClaimInput {
    pub claim_id: Option<ClaimId>,
    pub entity_name: String,
    pub entity_kind: EntityKind,
    pub aliases: Vec<String>,
    pub predicate: String,
    pub content_text: String,
    pub source_kind: MemorySourceKind,
    pub source_event_id: EventId,
    pub supersedes_claim_id: Option<ClaimId>,
    pub confidence_bps: u16,
    pub salience: Option<f32>,
    pub decay_lambda: Option<f32>,
    pub pinned: bool,
    pub valid_from_ms: TimestampMs,
    pub valid_to_ms: Option<TimestampMs>,
    pub tx_from_ms: TimestampMs,
}

#[derive(Debug, Clone)]
pub struct RecordEdgeInput {
    pub edge_id: Option<EdgeId>,
    pub from_entity_id: EntityId,
    pub relation: String,
    pub to_entity_id: EntityId,
    pub weight: f32,
    pub source_event_id: EventId,
    pub valid_from_ms: TimestampMs,
    pub valid_to_ms: Option<TimestampMs>,
    pub tx_from_ms: TimestampMs,
}

#[derive(Debug, Clone)]
pub struct BiTemporalSearchParams {
    pub query: String,
    pub seed_entities: Vec<EntityId>,
    pub valid_at_ms: TimestampMs,
    pub tx_at_ms: TimestampMs,
    pub top_k: usize,
    pub token_budget: u64,
    pub record_access: bool,
}

impl BiTemporalSearchParams {
    pub fn current(query: impl Into<String>, now_ms: TimestampMs) -> Self {
        Self {
            query: query.into(),
            seed_entities: Vec::new(),
            valid_at_ms: now_ms,
            tx_at_ms: now_ms,
            top_k: 20,
            token_budget: DEFAULT_RETRIEVAL_TOKEN_BUDGET,
            record_access: true,
        }
    }

    pub fn as_of(
        query: impl Into<String>,
        valid_at_ms: TimestampMs,
        tx_at_ms: TimestampMs,
    ) -> Self {
        Self {
            query: query.into(),
            seed_entities: Vec::new(),
            valid_at_ms,
            tx_at_ms,
            top_k: 20,
            token_budget: DEFAULT_RETRIEVAL_TOKEN_BUDGET,
            record_access: false,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryGraphSnapshot {
    pub entities: Vec<MemoryEntity>,
    pub claims: Vec<MemoryClaim>,
    pub edges: Vec<MemoryEdge>,
    pub episodes: Vec<MemoryEpisode>,
    pub embedder_backend: String,
    pub indexed_vectors: usize,
}

#[derive(Debug, Clone)]
struct CachedEdge {
    from: EntityId,
    to: EntityId,
    weight: f32,
    valid_from_ms: TimestampMs,
    valid_to_ms: Option<TimestampMs>,
    tx_from_ms: TimestampMs,
    tx_to_ms: Option<TimestampMs>,
}

impl CachedEdge {
    fn is_active_at(&self, valid_t: TimestampMs, tx_t: TimestampMs) -> bool {
        let v_ok =
            self.valid_from_ms <= valid_t && self.valid_to_ms.map(|v| valid_t < v).unwrap_or(true);
        let t_ok = self.tx_from_ms <= tx_t && self.tx_to_ms.map(|t| tx_t < t).unwrap_or(true);
        v_ok && t_ok
    }
}

#[derive(Debug, Clone)]
struct CachedClaimMeta {
    valid_from_ms: TimestampMs,
    valid_to_ms: Option<TimestampMs>,
    tx_from_ms: TimestampMs,
    tx_to_ms: Option<TimestampMs>,
}

impl CachedClaimMeta {
    fn is_active_at(&self, valid_t: TimestampMs, tx_t: TimestampMs) -> bool {
        let v_ok =
            self.valid_from_ms <= valid_t && self.valid_to_ms.map(|v| valid_t < v).unwrap_or(true);
        let t_ok = self.tx_from_ms <= tx_t && self.tx_to_ms.map(|t| tx_t < t).unwrap_or(true);
        v_ok && t_ok
    }
}

struct InMemoryIndex {
    slab: VectorSlab,
    claim_meta: HashMap<ClaimId, CachedClaimMeta>,
    claims_by_entity: HashMap<EntityId, Vec<ClaimId>>,
    outgoing_edges: HashMap<EntityId, Vec<CachedEdge>>,
    incoming_edges: HashMap<EntityId, Vec<CachedEdge>>,
    alias_matcher: Option<AhoCorasick>,
    alias_pattern_entities: Vec<EntityId>,
    alias_dirty: bool,
    entity_names: HashMap<EntityId, (String, Vec<String>)>,
}

impl Default for InMemoryIndex {
    fn default() -> Self {
        Self {
            slab: VectorSlab::new(),
            claim_meta: HashMap::new(),
            claims_by_entity: HashMap::new(),
            outgoing_edges: HashMap::new(),
            incoming_edges: HashMap::new(),
            alias_matcher: None,
            alias_pattern_entities: Vec::new(),
            alias_dirty: true,
            entity_names: HashMap::new(),
        }
    }
}

impl InMemoryIndex {
    fn rebuild_alias_matcher_if_dirty(&mut self) {
        if !self.alias_dirty {
            return;
        }
        let mut patterns = Vec::new();
        let mut owners = Vec::new();
        // Deterministic ordering by EntityId
        let mut ordered: Vec<(EntityId, &(String, Vec<String>))> =
            self.entity_names.iter().map(|(&id, v)| (id, v)).collect();
        ordered.sort_by_key(|(id, _)| *id);

        for (eid, (canon, aliases)) in ordered {
            let c_low = canon.trim().to_ascii_lowercase();
            if c_low.len() >= 2 {
                patterns.push(c_low);
                owners.push(eid);
            }
            for alias in aliases {
                let a_low = alias.trim().to_ascii_lowercase();
                if a_low.len() >= 2 {
                    patterns.push(a_low);
                    owners.push(eid);
                }
            }
        }

        if patterns.is_empty() {
            self.alias_matcher = None;
            self.alias_pattern_entities.clear();
        } else {
            let ac = AhoCorasickBuilder::new()
                .ascii_case_insensitive(true)
                .match_kind(MatchKind::LeftmostLongest)
                .build(&patterns)
                .ok();
            self.alias_matcher = ac;
            self.alias_pattern_entities = owners;
        }
        self.alias_dirty = false;
    }

    fn extract_query_entities(&mut self, query: &str) -> Vec<EntityId> {
        self.rebuild_alias_matcher_if_dirty();
        let Some(ref ac) = self.alias_matcher else {
            return Vec::new();
        };
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        for m in ac.find_iter(query) {
            let eid = self.alias_pattern_entities[m.pattern().as_usize()];
            if seen.insert(eid) {
                out.push(eid);
            }
        }
        out
    }

    /// 2-hop personalized BFS over bi-temporally active edges with `HOP_DECAY = 0.55`.
    fn graph_channel(
        &self,
        seeds: &[EntityId],
        valid_t: TimestampMs,
        tx_t: TimestampMs,
        top_n: usize,
    ) -> Vec<(ClaimId, f32)> {
        if seeds.is_empty() {
            return Vec::new();
        }
        let mut entity_scores: HashMap<EntityId, f32> = HashMap::new();
        let mut queue: VecDeque<(EntityId, u8, f32)> = VecDeque::new();

        for &s in seeds {
            entity_scores.insert(s, 1.0);
            queue.push_back((s, 0, 1.0));
        }

        while let Some((cur, hop, score)) = queue.pop_front() {
            if hop >= 2 {
                continue;
            }
            let next_hop = hop + 1;
            if let Some(edges) = self.outgoing_edges.get(&cur) {
                for e in edges {
                    if !e.is_active_at(valid_t, tx_t) {
                        continue;
                    }
                    let cand = score * HOP_DECAY * e.weight.clamp(0.1, 2.0);
                    let entry = entity_scores.entry(e.to).or_insert(0.0);
                    if cand > *entry {
                        *entry = cand;
                        queue.push_back((e.to, next_hop, cand));
                    }
                }
            }
            if let Some(edges) = self.incoming_edges.get(&cur) {
                for e in edges {
                    if !e.is_active_at(valid_t, tx_t) {
                        continue;
                    }
                    let cand = score * HOP_DECAY * 0.85 * e.weight.clamp(0.1, 2.0);
                    let entry = entity_scores.entry(e.from).or_insert(0.0);
                    if cand > *entry {
                        *entry = cand;
                        queue.push_back((e.from, next_hop, cand));
                    }
                }
            }
        }

        let mut ranked_entities: Vec<(EntityId, f32)> = entity_scores.into_iter().collect();
        ranked_entities.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

        let mut claim_scores: Vec<(ClaimId, f32)> = Vec::with_capacity(top_n);
        let per_entity_cap = (top_n / ranked_entities.len().max(1)).max(16);
        for (eid, escore) in ranked_entities {
            if claim_scores.len() >= top_n {
                break;
            }
            if let Some(cids) = self.claims_by_entity.get(&eid) {
                let mut taken = 0usize;
                for &cid in cids.iter().rev() {
                    if let Some(meta) = self.claim_meta.get(&cid) {
                        if meta.is_active_at(valid_t, tx_t) {
                            claim_scores.push((cid, escore));
                            taken += 1;
                            if taken >= per_entity_cap || claim_scores.len() >= top_n {
                                break;
                            }
                        }
                    }
                }
            }
        }
        claim_scores.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        claim_scores.truncate(top_n);
        claim_scores
    }
}

/// Bi-Temporal Entity-Relation Memory Graph combining:
/// - SQLite 3.55 durable storage (`mem_entities`, `mem_claims`, `mem_claims_fts`, `mem_edges`, `mem_episodes`, `mem_proposals`)
/// - Exact SIMD vector slab (`i8` coarse + `f32` exact rescore)
/// - FTS5 BM25 lexical search
/// - Aho-Corasick + 2-hop graph traversal
/// - RRF fusion, bi-temporal salience decay, and MMR diversity packing
#[derive(Clone)]
pub struct MemoryGraph {
    pub(crate) conn: Arc<Mutex<Connection>>,
    pub(crate) embedder: Arc<dyn Embedder>,
    index: Arc<Mutex<InMemoryIndex>>,
}

impl MemoryGraph {
    /// Opens a file-backed SQLite database (can point directly to `data_dir/meridian.db`).
    pub fn open_file(
        db_path: impl AsRef<Path>,
        embedder: Arc<dyn Embedder>,
    ) -> Result<Self, MemoryError> {
        let conn = Connection::open(db_path)?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = FULL;
             PRAGMA foreign_keys = ON;
             PRAGMA temp_store = MEMORY;
             PRAGMA busy_timeout = 5000;",
        )?;
        ensure_memory_migrations(&conn)?;
        let graph = Self {
            conn: Arc::new(Mutex::new(conn)),
            embedder,
            index: Arc::new(Mutex::new(InMemoryIndex::default())),
        };
        graph.hydrate_index()?;
        Ok(graph)
    }

    /// Opens an in-memory SQLite memory graph (ideal for fast unit tests, benchmarks, and DST).
    pub fn open_in_memory(embedder: Arc<dyn Embedder>) -> Result<Self, MemoryError> {
        let conn = Connection::open_in_memory_with_flags(
            rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE
                | rusqlite::OpenFlags::SQLITE_OPEN_CREATE
                | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.execute_batch(
            "PRAGMA foreign_keys = ON;
             PRAGMA temp_store = MEMORY;
             PRAGMA busy_timeout = 5000;",
        )?;
        ensure_memory_migrations(&conn)?;
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            embedder,
            index: Arc::new(Mutex::new(InMemoryIndex::default())),
        })
    }

    /// Clears all memory tables and rebuilds an empty in-memory vector/graph index
    /// for fast thread-local reuse across sequential DST seeds.
    pub fn reset_in_memory(&self) -> Result<(), MemoryError> {
        {
            let conn = self.conn.lock().expect("memory conn lock");
            conn.execute_batch(
                "PRAGMA foreign_keys = OFF;
                 DELETE FROM mem_imports;
                 DELETE FROM mem_proposals;
                 DELETE FROM mem_episodes;
                 DELETE FROM mem_edges;
                 DELETE FROM mem_claims_fts;
                 DELETE FROM mem_claims;
                 DELETE FROM mem_entities;
                 DELETE FROM events;
                 PRAGMA foreign_keys = ON;",
            )?;
        }
        *self.index.lock().expect("memory index lock") = InMemoryIndex::default();
        Ok(())
    }

    pub fn embedder_backend(&self) -> &str {
        self.embedder.backend_name()
    }

    pub fn indexed_vector_count(&self) -> usize {
        self.index.lock().expect("index lock").slab.len()
    }

    /// Rebuilds the in-memory SIMD `VectorSlab`, adjacency lists, and Aho-Corasick alias index from SQLite.
    pub fn hydrate_index(&self) -> Result<usize, MemoryError> {
        let conn = self.conn.lock().expect("conn lock");
        let mut idx = self.index.lock().expect("index lock");
        *idx = InMemoryIndex::default();

        // 1. Entities
        {
            let mut stmt = conn.prepare(
                "SELECT entity_id, canonical_name, aliases_json FROM mem_entities WHERE merged_into_id IS NULL",
            )?;
            let rows = stmt
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            for (eid_s, name, aliases_json) in rows {
                let eid = EntityId::from_str(&eid_s)
                    .map_err(|e| MemoryError::CorruptRow(format!("entity_id: {e}")))?;
                let aliases: Vec<String> = serde_json::from_str(&aliases_json).unwrap_or_default();
                idx.entity_names.insert(eid, (name, aliases));
            }
            idx.alias_dirty = true;
        }

        // 2. Claims + embeddings
        let mut count = 0usize;
        {
            let mut stmt = conn.prepare(
                "SELECT claim_id, entity_id, valid_from_ms, valid_to_ms, tx_from_ms, tx_to_ms, embedding_f32, content_text
                 FROM mem_claims",
            )?;
            let rows = stmt
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, Option<i64>>(3)?,
                        r.get::<_, i64>(4)?,
                        r.get::<_, Option<i64>>(5)?,
                        r.get::<_, Option<Vec<u8>>>(6)?,
                        r.get::<_, String>(7)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;

            for (cid_s, eid_s, vf, vt, tf, tt, blob, content) in rows {
                let cid = ClaimId::from_str(&cid_s)
                    .map_err(|e| MemoryError::CorruptRow(format!("claim_id: {e}")))?;
                let eid = EntityId::from_str(&eid_s)
                    .map_err(|e| MemoryError::CorruptRow(format!("entity_id: {e}")))?;
                let vec = match blob {
                    Some(b) if b.len() >= EMBED_DIM * 4 => decode_f32_le(&b),
                    _ => self.embedder.embed_document(&content)?,
                };
                idx.slab.upsert(cid, eid, vf, vt, tf, tt, &vec);
                idx.claim_meta.insert(
                    cid,
                    CachedClaimMeta {
                        valid_from_ms: vf,
                        valid_to_ms: vt,
                        tx_from_ms: tf,
                        tx_to_ms: tt,
                    },
                );
                idx.claims_by_entity.entry(eid).or_default().push(cid);
                count += 1;
            }
        }

        // 3. Edges
        {
            let mut stmt = conn.prepare(
                "SELECT from_entity_id, to_entity_id, weight, valid_from_ms, valid_to_ms, tx_from_ms, tx_to_ms
                 FROM mem_edges",
            )?;
            let rows = stmt
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, f64>(2)? as f32,
                        r.get::<_, i64>(3)?,
                        r.get::<_, Option<i64>>(4)?,
                        r.get::<_, i64>(5)?,
                        r.get::<_, Option<i64>>(6)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            for (from_s, to_s, weight, vf, vt, tf, tt) in rows {
                let from = EntityId::from_str(&from_s)
                    .map_err(|e| MemoryError::CorruptRow(format!("from_entity_id: {e}")))?;
                let to = EntityId::from_str(&to_s)
                    .map_err(|e| MemoryError::CorruptRow(format!("to_entity_id: {e}")))?;
                let edge = CachedEdge {
                    from,
                    to,
                    weight,
                    valid_from_ms: vf,
                    valid_to_ms: vt,
                    tx_from_ms: tf,
                    tx_to_ms: tt,
                };
                idx.outgoing_edges
                    .entry(from)
                    .or_default()
                    .push(edge.clone());
                idx.incoming_edges.entry(to).or_default().push(edge);
            }
        }

        Ok(count)
    }

    /// Upserts a canonical entity (deduplicating case-insensitively on `canonical_name`) and merges aliases.
    pub fn upsert_entity(
        &self,
        kind: EntityKind,
        canonical_name: &str,
        aliases: &[String],
        now_ms: TimestampMs,
    ) -> Result<MemoryEntity, MemoryError> {
        let name = canonical_name.trim();
        if name.is_empty() {
            return Err(MemoryError::InvalidInput(
                "entity canonical_name cannot be empty".into(),
            ));
        }
        let mut conn = self.conn.lock().expect("conn lock");
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let entity = upsert_entity_tx(&tx, kind, name, aliases, now_ms)?;
        tx.commit()?;

        let mut idx = self.index.lock().expect("index lock");
        idx.entity_names.insert(
            entity.entity_id,
            (entity.canonical_name.clone(), entity.aliases.clone()),
        );
        idx.alias_dirty = true;
        Ok(entity)
    }

    /// Appends a bi-temporal claim (never mutating historical claims).
    /// If `supersedes_claim_id` is set, atomically closes `tx_to_ms = input.tx_from_ms` on the superseded claim.
    pub fn record_claim(&self, input: RecordClaimInput) -> Result<MemoryClaim, MemoryError> {
        let content = input.content_text.trim();
        if content.is_empty() {
            return Err(MemoryError::InvalidInput(
                "claim content_text cannot be empty".into(),
            ));
        }
        let embed_input = format!(
            "{} {} {}",
            input.entity_name.trim(),
            input.predicate.trim(),
            content
        );
        let embedding = self.embedder.embed_document(&embed_input)?;
        let embed_blob = encode_f32_le(&embedding);

        let claim_id = input.claim_id.unwrap_or_else(ClaimId::new_random);
        let salience = input.salience.unwrap_or(1.0);
        let decay_lambda = input.decay_lambda.unwrap_or_else(|| {
            if input.pinned || input.entity_kind == EntityKind::Preference {
                0.0
            } else {
                DEFAULT_DECAY_LAMBDA
            }
        });

        let mut conn = self.conn.lock().expect("conn lock");
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        ensure_source_event_tx(&tx, input.source_event_id, input.tx_from_ms)?;

        let entity = upsert_entity_tx(
            &tx,
            input.entity_kind,
            input.entity_name.trim(),
            &input.aliases,
            input.tx_from_ms,
        )?;

        if let Some(old_id) = input.supersedes_claim_id {
            let changed = tx.execute(
                "UPDATE mem_claims SET tx_to_ms = ?1 WHERE claim_id = ?2 AND tx_to_ms IS NULL",
                params![input.tx_from_ms, old_id.to_string()],
            )?;
            if changed == 0 {
                // Verify old claim exists at all
                let exists: bool = tx
                    .query_row(
                        "SELECT 1 FROM mem_claims WHERE claim_id = ?1",
                        params![old_id.to_string()],
                        |_| Ok(true),
                    )
                    .optional()?
                    .unwrap_or(false);
                if !exists {
                    return Err(MemoryError::ClaimNotFound(old_id));
                }
            }
        }

        tx.execute(
            "INSERT INTO mem_claims
             (claim_id, entity_id, predicate, content_text, source_kind, source_event_id,
              supersedes_claim_id, confidence_bps, salience, decay_lambda, pinned,
              access_count, last_accessed_ms, valid_from_ms, valid_to_ms, tx_from_ms, tx_to_ms, embedding_f32)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, 0, ?12, ?13, ?14, ?15, NULL, ?16)",
            params![
                claim_id.to_string(),
                entity.entity_id.to_string(),
                input.predicate.trim(),
                content,
                input.source_kind.as_claim_db_str(),
                input.source_event_id.to_string(),
                input.supersedes_claim_id.map(|c| c.to_string()),
                input.confidence_bps.min(10_000) as i64,
                salience as f64,
                decay_lambda as f64,
                if input.pinned { 1i64 } else { 0i64 },
                input.tx_from_ms,
                input.valid_from_ms,
                input.valid_to_ms,
                input.tx_from_ms,
                embed_blob,
            ],
        )?;

        tx.execute(
            "INSERT INTO mem_claims_fts (claim_id, entity_name, predicate, content_text)
             VALUES (?1, ?2, ?3, ?4)",
            params![
                claim_id.to_string(),
                entity.canonical_name,
                input.predicate.trim(),
                content,
            ],
        )?;

        tx.commit()?;

        let mut idx = self.index.lock().expect("index lock");
        idx.entity_names.insert(
            entity.entity_id,
            (entity.canonical_name.clone(), entity.aliases.clone()),
        );
        idx.alias_dirty = true;
        if let Some(old_id) = input.supersedes_claim_id {
            idx.slab
                .update_temporal_bounds(old_id, None, Some(input.tx_from_ms));
            if let Some(m) = idx.claim_meta.get_mut(&old_id) {
                if m.tx_to_ms.is_none() {
                    m.tx_to_ms = Some(input.tx_from_ms);
                }
            }
        }
        idx.slab.upsert(
            claim_id,
            entity.entity_id,
            input.valid_from_ms,
            input.valid_to_ms,
            input.tx_from_ms,
            None,
            &embedding,
        );
        idx.claim_meta.insert(
            claim_id,
            CachedClaimMeta {
                valid_from_ms: input.valid_from_ms,
                valid_to_ms: input.valid_to_ms,
                tx_from_ms: input.tx_from_ms,
                tx_to_ms: None,
            },
        );
        idx.claims_by_entity
            .entry(entity.entity_id)
            .or_default()
            .push(claim_id);

        Ok(MemoryClaim {
            claim_id,
            entity_id: entity.entity_id,
            entity_name: entity.canonical_name,
            entity_kind: entity.kind,
            predicate: input.predicate.trim().to_string(),
            content_text: content.to_string(),
            source_kind: input.source_kind,
            source_event_id: input.source_event_id,
            supersedes_claim_id: input.supersedes_claim_id,
            confidence_bps: input.confidence_bps.min(10_000),
            salience,
            decay_lambda,
            pinned: input.pinned,
            access_count: 0,
            last_accessed_ms: input.tx_from_ms,
            valid_from_ms: input.valid_from_ms,
            valid_to_ms: input.valid_to_ms,
            tx_from_ms: input.tx_from_ms,
            tx_to_ms: None,
        })
    }

    /// Supersedes an existing claim atomically and immutably in a single SQLite transaction:
    /// - Validates all inputs before opening the write transaction (so invalid input leaves the
    ///   existing claim completely untouched).
    /// - Never mutates historical `valid_to_ms` in place; only closes `tx_to_ms = now_ms` on
    ///   `old_claim_id` so prior transaction-time snapshots `as_of(valid_t, old_tx_t)` remain
    ///   100% immutable even when `close_old_valid_to_ms` is backdated.
    /// - When `close_old_valid_to_ms` narrows the historical validity window (`old.valid_from_ms < vt`),
    ///   records an immutable closed-validity slice at `tx_from_ms = now_ms` covering
    ///   `[old.valid_from_ms, vt)` so current-tx historical valid-time queries remain accurate.
    /// - Appends the replacement claim referencing `supersedes_claim_id = Some(old_claim_id)`.
    #[allow(clippy::too_many_arguments)]
    pub fn correct_or_supersede_claim(
        &self,
        old_claim_id: ClaimId,
        new_content_text: String,
        new_predicate: Option<String>,
        new_valid_from_ms: Option<TimestampMs>,
        new_valid_to_ms: Option<TimestampMs>,
        close_old_valid_to_ms: Option<TimestampMs>,
        source_kind: MemorySourceKind,
        source_event_id: EventId,
        now_ms: TimestampMs,
    ) -> Result<MemoryClaim, MemoryError> {
        let new_content = new_content_text.trim();
        if new_content.is_empty() {
            return Err(MemoryError::InvalidInput(
                "claim content_text cannot be empty".into(),
            ));
        }

        let old = self
            .get_claim(old_claim_id)?
            .ok_or(MemoryError::ClaimNotFound(old_claim_id))?;

        let predicate_owned = new_predicate.unwrap_or_else(|| old.predicate.clone());
        let predicate = predicate_owned.trim();
        if predicate.is_empty() {
            return Err(MemoryError::InvalidInput(
                "claim predicate cannot be empty".into(),
            ));
        }

        let effective_new_valid_from = new_valid_from_ms.unwrap_or(old.valid_from_ms);
        if let Some(nvt) = new_valid_to_ms {
            if nvt <= effective_new_valid_from {
                return Err(MemoryError::InvalidInput(
                    "new_valid_to_ms must be strictly greater than new_valid_from_ms".into(),
                ));
            }
        }

        // Pre-compute embeddings before opening the SQLite write transaction so any failure
        // leaves storage and in-memory indexes untouched.
        let new_embed_input = format!("{} {} {}", old.entity_name, predicate, new_content);
        let new_embedding = self.embedder.embed_document(&new_embed_input)?;
        let new_embed_blob = encode_f32_le(&new_embedding);

        let closed_slice_vt = close_old_valid_to_ms.filter(|&vt| {
            vt > old.valid_from_ms && old.valid_to_ms.map(|ovt| vt < ovt).unwrap_or(true)
        });
        let closed_slice_prep = if let Some(vt) = closed_slice_vt {
            let old_embed_input =
                format!("{} {} {}", old.entity_name, old.predicate, old.content_text);
            let old_embedding = self.embedder.embed_document(&old_embed_input)?;
            let old_embed_blob = encode_f32_le(&old_embedding);
            let closed_id = derive_closed_slice_claim_id(old_claim_id, source_event_id, vt, now_ms);
            Some((closed_id, vt, old_embedding, old_embed_blob))
        } else {
            None
        };

        let new_claim_id = ClaimId::new_random();
        let new_confidence = if source_kind == MemorySourceKind::UserAsserted {
            9_800u16
        } else {
            old.confidence_bps
        };
        let new_salience = old.salience;
        let new_decay_lambda = old.decay_lambda;

        let mut conn = self.conn.lock().expect("conn lock");
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;

        // Re-verify target claim inside the write transaction.
        let exists: bool = tx
            .query_row(
                "SELECT 1 FROM mem_claims WHERE claim_id = ?1",
                params![old_claim_id.to_string()],
                |_| Ok(true),
            )
            .optional()?
            .unwrap_or(false);
        if !exists {
            return Err(MemoryError::ClaimNotFound(old_claim_id));
        }

        ensure_source_event_tx(&tx, source_event_id, now_ms)?;

        // Close ONLY transaction time on the historical row — NEVER mutate its valid_to_ms in place!
        tx.execute(
            "UPDATE mem_claims SET tx_to_ms = ?1 WHERE claim_id = ?2 AND tx_to_ms IS NULL",
            params![now_ms, old_claim_id.to_string()],
        )?;

        // If valid_to_ms was narrowed (e.g. backdated supersession), append an immutable
        // transaction-time row representing the narrowed validity interval `[old.valid_from_ms, vt)`.
        if let Some((closed_id, vt, _, ref old_embed_blob)) = closed_slice_prep {
            tx.execute(
                "INSERT INTO mem_claims
                 (claim_id, entity_id, predicate, content_text, source_kind, source_event_id,
                  supersedes_claim_id, confidence_bps, salience, decay_lambda, pinned,
                  access_count, last_accessed_ms, valid_from_ms, valid_to_ms, tx_from_ms, tx_to_ms, embedding_f32)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, NULL, ?17)",
                params![
                    closed_id.to_string(),
                    old.entity_id.to_string(),
                    old.predicate,
                    old.content_text,
                    old.source_kind.as_claim_db_str(),
                    source_event_id.to_string(),
                    old_claim_id.to_string(),
                    old.confidence_bps.min(10_000) as i64,
                    old.salience as f64,
                    old.decay_lambda as f64,
                    if old.pinned { 1i64 } else { 0i64 },
                    old.access_count as i64,
                    old.last_accessed_ms,
                    old.valid_from_ms,
                    vt,
                    now_ms,
                    old_embed_blob,
                ],
            )?;
            tx.execute(
                "INSERT INTO mem_claims_fts (claim_id, entity_name, predicate, content_text)
                 VALUES (?1, ?2, ?3, ?4)",
                params![
                    closed_id.to_string(),
                    old.entity_name,
                    old.predicate,
                    old.content_text,
                ],
            )?;
        }

        // Insert the replacement claim atomically in the same transaction.
        tx.execute(
            "INSERT INTO mem_claims
             (claim_id, entity_id, predicate, content_text, source_kind, source_event_id,
              supersedes_claim_id, confidence_bps, salience, decay_lambda, pinned,
              access_count, last_accessed_ms, valid_from_ms, valid_to_ms, tx_from_ms, tx_to_ms, embedding_f32)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, 0, ?12, ?13, ?14, ?15, NULL, ?16)",
            params![
                new_claim_id.to_string(),
                old.entity_id.to_string(),
                predicate,
                new_content,
                source_kind.as_claim_db_str(),
                source_event_id.to_string(),
                old_claim_id.to_string(),
                new_confidence.min(10_000) as i64,
                new_salience as f64,
                new_decay_lambda as f64,
                if old.pinned { 1i64 } else { 0i64 },
                now_ms,
                effective_new_valid_from,
                new_valid_to_ms,
                now_ms,
                new_embed_blob,
            ],
        )?;
        tx.execute(
            "INSERT INTO mem_claims_fts (claim_id, entity_name, predicate, content_text)
             VALUES (?1, ?2, ?3, ?4)",
            params![
                new_claim_id.to_string(),
                old.entity_name,
                predicate,
                new_content,
            ],
        )?;

        tx.commit()?;
        drop(conn);

        // Update in-memory indexes only after durable commit succeeds.
        let mut idx = self.index.lock().expect("index lock");
        idx.slab
            .update_temporal_bounds(old_claim_id, None, Some(now_ms));
        if let Some(m) = idx.claim_meta.get_mut(&old_claim_id) {
            if m.tx_to_ms.is_none() {
                m.tx_to_ms = Some(now_ms);
            }
        }
        if let Some((closed_id, vt, old_embedding, _)) = closed_slice_prep {
            idx.slab.upsert(
                closed_id,
                old.entity_id,
                old.valid_from_ms,
                Some(vt),
                now_ms,
                None,
                &old_embedding,
            );
            idx.claim_meta.insert(
                closed_id,
                CachedClaimMeta {
                    valid_from_ms: old.valid_from_ms,
                    valid_to_ms: Some(vt),
                    tx_from_ms: now_ms,
                    tx_to_ms: None,
                },
            );
            idx.claims_by_entity
                .entry(old.entity_id)
                .or_default()
                .push(closed_id);
        }
        idx.slab.upsert(
            new_claim_id,
            old.entity_id,
            effective_new_valid_from,
            new_valid_to_ms,
            now_ms,
            None,
            &new_embedding,
        );
        idx.claim_meta.insert(
            new_claim_id,
            CachedClaimMeta {
                valid_from_ms: effective_new_valid_from,
                valid_to_ms: new_valid_to_ms,
                tx_from_ms: now_ms,
                tx_to_ms: None,
            },
        );
        idx.claims_by_entity
            .entry(old.entity_id)
            .or_default()
            .push(new_claim_id);

        Ok(MemoryClaim {
            claim_id: new_claim_id,
            entity_id: old.entity_id,
            entity_name: old.entity_name,
            entity_kind: old.entity_kind,
            predicate: predicate.to_string(),
            content_text: new_content.to_string(),
            source_kind,
            source_event_id,
            supersedes_claim_id: Some(old_claim_id),
            confidence_bps: new_confidence.min(10_000),
            salience: new_salience,
            decay_lambda: new_decay_lambda,
            pinned: old.pinned,
            access_count: 0,
            last_accessed_ms: now_ms,
            valid_from_ms: effective_new_valid_from,
            valid_to_ms: new_valid_to_ms,
            tx_from_ms: now_ms,
            tx_to_ms: None,
        })
    }

    /// Pins or unpins a claim (pinned claims receive 1.25 salience multiplier and never decay).
    /// Unpinning restores `DEFAULT_DECAY_LAMBDA` (`0.008`) for non-preference claims.
    pub fn set_claim_pinned(
        &self,
        claim_id: ClaimId,
        pinned: bool,
    ) -> Result<MemoryClaim, MemoryError> {
        let conn = self.conn.lock().expect("conn lock");
        let changed = conn.execute(
            "UPDATE mem_claims
             SET pinned = ?1,
                 decay_lambda = CASE
                     WHEN ?1 = 1 THEN 0.0
                     WHEN (SELECT lower(e.kind) FROM mem_entities e WHERE e.entity_id = mem_claims.entity_id) = 'preference' THEN 0.0
                     WHEN decay_lambda <= 0.0 THEN ?2
                     ELSE decay_lambda
                 END
             WHERE claim_id = ?3",
            params![
                if pinned { 1i64 } else { 0i64 },
                DEFAULT_DECAY_LAMBDA as f64,
                claim_id.to_string(),
            ],
        )?;
        drop(conn);
        if changed == 0 {
            return Err(MemoryError::ClaimNotFound(claim_id));
        }
        self.get_claim(claim_id)?
            .ok_or(MemoryError::ClaimNotFound(claim_id))
    }

    /// Lists active pinned claims in deterministic monotonic insertion order (`tx_from_ms ASC, claim_id ASC`)
    /// so Tier-1 Pinned Profile Merkle prefixes stay byte-stable across turns.
    pub fn list_pinned_claims(
        &self,
        valid_at_ms: TimestampMs,
        tx_at_ms: TimestampMs,
        limit: usize,
    ) -> Result<Vec<MemoryClaim>, MemoryError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let conn = self.conn.lock().expect("conn lock");
        let mut stmt = conn.prepare_cached(
            "SELECT c.claim_id, c.entity_id, e.canonical_name, e.kind, c.predicate, c.content_text,
                    c.source_kind, c.source_event_id, c.supersedes_claim_id, c.confidence_bps,
                    c.salience, c.decay_lambda, c.pinned, c.access_count, c.last_accessed_ms,
                    c.valid_from_ms, c.valid_to_ms, c.tx_from_ms, c.tx_to_ms
             FROM mem_claims c
             JOIN mem_entities e ON e.entity_id = c.entity_id
             WHERE c.pinned = 1
               AND c.valid_from_ms <= ?1 AND (c.valid_to_ms IS NULL OR ?1 < c.valid_to_ms)
               AND c.tx_from_ms <= ?2 AND (c.tx_to_ms IS NULL OR ?2 < c.tx_to_ms)
             ORDER BY c.tx_from_ms ASC, c.claim_id ASC
             LIMIT ?3",
        )?;
        let rows = stmt
            .query_map(params![valid_at_ms, tx_at_ms, limit as i64], map_claim_row)?
            .collect::<Result<Vec<_>, _>>()?;
        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            out.push(decode_claim_row(r)?);
        }
        Ok(out)
    }

    /// Retracts a claim from current belief (`tx_to_ms = now_ms`) while preserving historical audit.
    pub fn retract_claim(&self, claim_id: ClaimId, now_ms: TimestampMs) -> Result<(), MemoryError> {
        let conn = self.conn.lock().expect("conn lock");
        let changed = conn.execute(
            "UPDATE mem_claims SET tx_to_ms = ?1 WHERE claim_id = ?2 AND tx_to_ms IS NULL",
            params![now_ms, claim_id.to_string()],
        )?;
        if changed == 0 {
            return Err(MemoryError::ClaimNotFound(claim_id));
        }
        let mut idx = self.index.lock().expect("index lock");
        idx.slab
            .update_temporal_bounds(claim_id, None, Some(now_ms));
        if let Some(m) = idx.claim_meta.get_mut(&claim_id) {
            m.tx_to_ms = Some(now_ms);
        }
        Ok(())
    }

    /// Records a typed bi-temporal edge between two entities (`OWNS`, `DEPENDS_ON`, `WORKS_ON`, `SUPERSEDES`, etc.).
    pub fn record_edge(&self, input: RecordEdgeInput) -> Result<MemoryEdge, MemoryError> {
        let edge_id = input.edge_id.unwrap_or_else(EdgeId::new_random);
        let mut conn = self.conn.lock().expect("conn lock");
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        ensure_source_event_tx(&tx, input.source_event_id, input.tx_from_ms)?;

        tx.execute(
            "INSERT INTO mem_edges
             (edge_id, from_entity_id, relation, to_entity_id, weight, source_event_id,
              valid_from_ms, valid_to_ms, tx_from_ms, tx_to_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, NULL)",
            params![
                edge_id.to_string(),
                input.from_entity_id.to_string(),
                input.relation.trim(),
                input.to_entity_id.to_string(),
                input.weight as f64,
                input.source_event_id.to_string(),
                input.valid_from_ms,
                input.valid_to_ms,
                input.tx_from_ms,
            ],
        )?;
        tx.commit()?;

        let cached = CachedEdge {
            from: input.from_entity_id,
            to: input.to_entity_id,
            weight: input.weight,
            valid_from_ms: input.valid_from_ms,
            valid_to_ms: input.valid_to_ms,
            tx_from_ms: input.tx_from_ms,
            tx_to_ms: None,
        };
        let mut idx = self.index.lock().expect("index lock");
        idx.outgoing_edges
            .entry(input.from_entity_id)
            .or_default()
            .push(cached.clone());
        idx.incoming_edges
            .entry(input.to_entity_id)
            .or_default()
            .push(cached);

        Ok(MemoryEdge {
            edge_id,
            from_entity_id: input.from_entity_id,
            relation: input.relation.trim().to_string(),
            to_entity_id: input.to_entity_id,
            weight: input.weight,
            source_event_id: input.source_event_id,
            valid_from_ms: input.valid_from_ms,
            valid_to_ms: input.valid_to_ms,
            tx_from_ms: input.tx_from_ms,
            tx_to_ms: None,
        })
    }

    /// Records a narrative episode summary pointing to an immutable CAS transcript blob.
    pub fn record_episode(
        &self,
        thread_id: Option<ThreadId>,
        summary_text: &str,
        cas_hash: CasHash,
        started_at_ms: TimestampMs,
        ended_at_ms: TimestampMs,
    ) -> Result<MemoryEpisode, MemoryError> {
        let episode_id = EpisodeId::new_random();
        let mut conn = self.conn.lock().expect("conn lock");
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        tx.execute(
            "INSERT OR IGNORE INTO cas_blobs
             (blake3_hex, media_type, raw_bytes, stored_bytes, encoding, created_at_ms, pinned)
             VALUES (?1, 'text/plain', ?2, ?2, 'raw', ?3, 0)",
            params![cas_hash.to_hex(), summary_text.len() as i64, ended_at_ms],
        )?;
        tx.execute(
            "INSERT INTO mem_episodes
             (episode_id, thread_id, summary_text, cas_hash, started_at_ms, ended_at_ms)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![
                episode_id.to_string(),
                thread_id.map(|t| t.to_string()),
                summary_text,
                cas_hash.to_hex(),
                started_at_ms,
                ended_at_ms,
            ],
        )?;
        tx.commit()?;
        Ok(MemoryEpisode {
            episode_id,
            thread_id,
            summary_text: summary_text.to_string(),
            cas_hash,
            started_at_ms,
            ended_at_ms,
        })
    }

    /// Bulk-inserts claims in a single SQLite transaction and indexes them into `VectorSlab` & FTS5.
    /// Ideal for synthetic benchmarks (e.g. 50,000-claim p99 retrieval benchmark) and batch imports.
    pub fn bulk_insert_claims(&self, inputs: &[RecordClaimInput]) -> Result<usize, MemoryError> {
        if inputs.is_empty() {
            return Ok(0);
        }
        // Pre-compute embeddings outside DB lock
        let mut prepared = Vec::with_capacity(inputs.len());
        for inp in inputs {
            let embed_input = format!(
                "{} {} {}",
                inp.entity_name.trim(),
                inp.predicate.trim(),
                inp.content_text.trim()
            );
            let vec = self.embedder.embed_document(&embed_input)?;
            let blob = encode_f32_le(&vec);
            prepared.push((inp, vec, blob));
        }

        let mut conn = self.conn.lock().expect("conn lock");
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;

        let mut entity_cache: HashMap<String, MemoryEntity> = HashMap::new();
        let mut seen_events: HashSet<EventId> = HashSet::new();
        let mut indexed_rows = Vec::with_capacity(prepared.len());

        for (inp, vec, blob) in prepared {
            if seen_events.insert(inp.source_event_id) {
                ensure_source_event_tx(&tx, inp.source_event_id, inp.tx_from_ms)?;
            }
            let key = inp.entity_name.trim().to_ascii_lowercase();
            let entity = if let Some(e) = entity_cache.get(&key) {
                e.clone()
            } else {
                let e = upsert_entity_tx(
                    &tx,
                    inp.entity_kind,
                    inp.entity_name.trim(),
                    &inp.aliases,
                    inp.tx_from_ms,
                )?;
                entity_cache.insert(key, e.clone());
                e
            };

            let cid = inp.claim_id.unwrap_or_else(ClaimId::new_random);
            let salience = inp.salience.unwrap_or(1.0);
            let decay_lambda = inp.decay_lambda.unwrap_or_else(|| {
                if inp.pinned || inp.entity_kind == EntityKind::Preference {
                    0.0
                } else {
                    DEFAULT_DECAY_LAMBDA
                }
            });

            tx.execute(
                "INSERT INTO mem_claims
                 (claim_id, entity_id, predicate, content_text, source_kind, source_event_id,
                  supersedes_claim_id, confidence_bps, salience, decay_lambda, pinned,
                  access_count, last_accessed_ms, valid_from_ms, valid_to_ms, tx_from_ms, tx_to_ms, embedding_f32)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, 0, ?12, ?13, ?14, ?15, NULL, ?16)",
                params![
                    cid.to_string(),
                    entity.entity_id.to_string(),
                    inp.predicate.trim(),
                    inp.content_text.trim(),
                    inp.source_kind.as_claim_db_str(),
                    inp.source_event_id.to_string(),
                    inp.supersedes_claim_id.map(|c| c.to_string()),
                    inp.confidence_bps.min(10_000) as i64,
                    salience as f64,
                    decay_lambda as f64,
                    if inp.pinned { 1i64 } else { 0i64 },
                    inp.tx_from_ms,
                    inp.valid_from_ms,
                    inp.valid_to_ms,
                    inp.tx_from_ms,
                    blob,
                ],
            )?;
            tx.execute(
                "INSERT INTO mem_claims_fts (claim_id, entity_name, predicate, content_text)
                 VALUES (?1, ?2, ?3, ?4)",
                params![
                    cid.to_string(),
                    entity.canonical_name,
                    inp.predicate.trim(),
                    inp.content_text.trim(),
                ],
            )?;

            indexed_rows.push((
                cid,
                entity.entity_id,
                inp.valid_from_ms,
                inp.valid_to_ms,
                inp.tx_from_ms,
                vec,
            ));
        }

        tx.commit()?;

        let mut idx = self.index.lock().expect("index lock");
        for entity in entity_cache.values() {
            idx.entity_names.insert(
                entity.entity_id,
                (entity.canonical_name.clone(), entity.aliases.clone()),
            );
        }
        idx.alias_dirty = true;
        let inserted = indexed_rows.len();
        for (cid, eid, vf, vt, tf, vec) in indexed_rows {
            idx.slab.upsert(cid, eid, vf, vt, tf, None, &vec);
            idx.claim_meta.insert(
                cid,
                CachedClaimMeta {
                    valid_from_ms: vf,
                    valid_to_ms: vt,
                    tx_from_ms: tf,
                    tx_to_ms: None,
                },
            );
            idx.claims_by_entity.entry(eid).or_default().push(cid);
        }

        Ok(inserted)
    }

    /// Hybrid Bi-Temporal Retrieval (docs/DESIGN.md §5.3):
    /// 1. Channel 1: Dense SIMD vector scan (top 60) filtered by `(valid_t, tx_t)`
    /// 2. Channel 2: SQLite FTS5 BM25 lexical search (top 60) filtered by `(valid_t, tx_t)`
    /// 3. Channel 3: Aho-Corasick entity extraction + 2-hop weighted BFS (top 60)
    /// 4. Fusion: RRF (`1.0/(60+r_vec) + 0.8/(60+r_bm25) + 0.9/(60+r_graph)`)
    /// 5. Bi-temporal salience decay + confidence weighting + MMR diversity packing (`lambda=0.75`)
    pub fn search(
        &self,
        params: &BiTemporalSearchParams,
    ) -> Result<Vec<MemorySearchHit>, MemoryError> {
        let query_text = params.query.trim();
        let valid_t = params.valid_at_ms;
        let tx_t = params.tx_at_ms;
        let query_vec = self.embedder.embed_query(query_text)?;

        // Channels 1 & 3 under brief index lock
        let (vec_hits, graph_hits) = {
            let mut idx = self.index.lock().expect("index lock");
            let vec_hits = idx
                .slab
                .search_top_k(&query_vec, valid_t, tx_t, DEFAULT_CHANNEL_TOP_N);

            let mut seeds = params.seed_entities.clone();
            for eid in idx.extract_query_entities(query_text) {
                if !seeds.contains(&eid) {
                    seeds.push(eid);
                }
            }
            let graph_hits = idx.graph_channel(&seeds, valid_t, tx_t, DEFAULT_CHANNEL_TOP_N);
            (vec_hits, graph_hits)
        };

        // Channel 2: SQLite FTS5 BM25
        let bm25_hits = self.fts5_channel(query_text, valid_t, tx_t, DEFAULT_CHANNEL_TOP_N)?;

        // Collect candidate scores per channel
        #[derive(Default)]
        struct CandidateAcc {
            vec_rank: Option<usize>,
            vec_score: f32,
            bm25_rank: Option<usize>,
            bm25_score: f32,
            graph_rank: Option<usize>,
            graph_score: f32,
        }

        let mut candidates: HashMap<ClaimId, CandidateAcc> = HashMap::new();
        for (i, (cid, score)) in vec_hits.into_iter().enumerate() {
            let e = candidates.entry(cid).or_default();
            e.vec_rank = Some(i + 1);
            e.vec_score = score;
        }
        for (i, (cid, score)) in bm25_hits.into_iter().enumerate() {
            let e = candidates.entry(cid).or_default();
            e.bm25_rank = Some(i + 1);
            e.bm25_score = score;
        }
        for (i, (cid, score)) in graph_hits.into_iter().enumerate() {
            let e = candidates.entry(cid).or_default();
            e.graph_rank = Some(i + 1);
            e.graph_score = score;
        }

        if candidates.is_empty() {
            return Ok(Vec::new());
        }

        // Load full MemoryClaim records for candidate IDs (bounded <= 180 rows)
        let candidate_ids: Vec<ClaimId> = candidates.keys().copied().collect();
        let claims = self.fetch_claims_by_ids(&candidate_ids)?;

        let mut scored: Vec<MemorySearchHit> = Vec::with_capacity(claims.len());
        for claim in claims {
            if !claim.is_active_at(valid_t, tx_t) {
                continue;
            }
            let Some(acc) = candidates.get(&claim.claim_id) else {
                continue;
            };
            let mut rrf = 0.0f32;
            if let Some(r) = acc.vec_rank {
                rrf += 1.0 / (60.0 + r as f32);
            }
            if let Some(r) = acc.bm25_rank {
                rrf += 0.8 / (60.0 + r as f32);
            }
            if let Some(r) = acc.graph_rank {
                rrf += 0.9 / (60.0 + r as f32);
            }

            let salience_score = compute_salience(
                claim.pinned,
                claim.salience,
                claim.decay_lambda,
                claim.access_count,
                claim.last_accessed_ms,
                tx_t,
            );
            let conf_factor = 0.5 + 0.5 * (claim.confidence_bps as f32 / 10_000.0);
            let final_score = rrf * salience_score * conf_factor;

            scored.push(MemorySearchHit {
                claim,
                rrf_score: rrf,
                vec_score: acc.vec_score,
                bm25_score: acc.bm25_score,
                graph_score: acc.graph_score,
                salience_score,
                final_score,
            });
        }

        scored.sort_by(|a, b| {
            b.final_score
                .total_cmp(&a.final_score)
                .then_with(|| a.claim.claim_id.cmp(&b.claim.claim_id))
        });

        // Greedy MMR diversity selection up to top_k and token_budget
        let selected = self.select_mmr(scored, params.top_k, params.token_budget);

        if params.record_access && !selected.is_empty() {
            let conn = self.conn.lock().expect("conn lock");
            for hit in &selected {
                let _ = conn.execute(
                    "UPDATE mem_claims SET access_count = access_count + 1, last_accessed_ms = MAX(last_accessed_ms, ?1) WHERE claim_id = ?2",
                    params![tx_t, hit.claim.claim_id.to_string()],
                );
            }
        }

        Ok(selected)
    }

    fn select_mmr(
        &self,
        pool: Vec<MemorySearchHit>,
        top_k: usize,
        token_budget: u64,
    ) -> Vec<MemorySearchHit> {
        if pool.is_empty() || top_k == 0 {
            return Vec::new();
        }
        let idx = self.index.lock().expect("index lock");
        let max_score = pool.first().map(|h| h.final_score.max(1e-6)).unwrap_or(1.0);
        let mut remaining: Vec<MemorySearchHit> = pool;
        let mut chosen: Vec<MemorySearchHit> = Vec::with_capacity(top_k.min(remaining.len()));
        let mut used_tokens = 0u64;

        while chosen.len() < top_k && !remaining.is_empty() {
            let mut best_pos = 0usize;
            let mut best_mmr = f32::NEG_INFINITY;

            for (pos, cand) in remaining.iter().enumerate() {
                let norm_rel = cand.final_score / max_score;
                let max_sim = if chosen.is_empty() {
                    0.0
                } else if let Some(cv) = idx.slab.get_f32(cand.claim.claim_id) {
                    chosen
                        .iter()
                        .filter_map(|sel| idx.slab.get_f32(sel.claim.claim_id))
                        .map(|sv| dot_f32(cv, sv).clamp(-1.0, 1.0))
                        .fold(0.0f32, f32::max)
                } else {
                    0.0
                };
                let mmr = MMR_LAMBDA * norm_rel - (1.0 - MMR_LAMBDA) * max_sim;
                if mmr > best_mmr {
                    best_mmr = mmr;
                    best_pos = pos;
                }
            }

            let pick = remaining.remove(best_pos);
            let est_tokens = estimate_claim_tokens(&pick.claim);
            if !chosen.is_empty() && token_budget > 0 && used_tokens + est_tokens > token_budget {
                continue;
            }
            used_tokens += est_tokens;
            chosen.push(pick);
        }

        chosen
    }

    fn fts5_channel(
        &self,
        query_text: &str,
        valid_t: TimestampMs,
        tx_t: TimestampMs,
        top_n: usize,
    ) -> Result<Vec<(ClaimId, f32)>, MemoryError> {
        let terms = extract_fts5_terms(query_text);
        if terms.is_empty() || top_n == 0 {
            return Ok(Vec::new());
        }

        // Strategy for exact & fast FTS5 BM25 on 50k+ claims:
        // Never apply an unranked inner `LIMIT 400` before BM25 ranking or active-time filtering.
        // - Fast path: rank all FTS5 matches with SQLite's bounded top-K heap (`ORDER BY bm25_score ASC LIMIT ?2`)
        //   and filter via the O(1) in-memory bi-temporal index. Because results stream in exact
        //   global BM25 order, once `top_n` active claims are collected (or all FTS matches are
        //   exhausted), the result is mathematically exact.
        // - Exact fallback: if superseded/inactive claims saturate the fast-path window so fewer
        //   than `top_n` active claims were found while more FTS matches exist, run the covering-index
        //   active-filtered SQL join so arbitrary numbers of superseded historical claims (>400+)
        //   can never crowd out active claims.
        let conn = self.conn.lock().expect("conn lock");
        let idx = self.index.lock().expect("index lock");
        let fast_limit = (top_n * 2).max(64) as i64;
        let top_limit = top_n as i64;

        let mut fast_stmt = conn.prepare_cached(
            "SELECT claim_id, bm25(mem_claims_fts) AS bm25_score
             FROM mem_claims_fts
             WHERE mem_claims_fts MATCH ?1
             ORDER BY bm25_score ASC
             LIMIT ?2",
        )?;
        let mut exact_stmt = conn.prepare_cached(
            "SELECT mem_claims_fts.claim_id, bm25(mem_claims_fts) AS bm25_score
             FROM mem_claims_fts
             JOIN mem_claims c ON c.claim_id = mem_claims_fts.claim_id
             WHERE mem_claims_fts MATCH ?1
               AND c.valid_from_ms <= ?2 AND (c.valid_to_ms IS NULL OR ?2 < c.valid_to_ms)
               AND c.tx_from_ms <= ?3 AND (c.tx_to_ms IS NULL OR ?3 < c.tx_to_ms)
             ORDER BY bm25_score ASC
             LIMIT ?4",
        )?;

        let mut run_fts = |fts_query: &str| -> Result<Vec<(ClaimId, f32)>, MemoryError> {
            let mut raw_count = 0i64;
            let mut out = Vec::with_capacity(top_n);
            {
                let mut rows = fast_stmt.query(params![fts_query, fast_limit])?;
                while let Some(row) = rows.next()? {
                    raw_count += 1;
                    let cid_s: String = row.get(0)?;
                    let Ok(cid) = ClaimId::from_str(&cid_s) else {
                        continue;
                    };
                    let is_active = idx
                        .claim_meta
                        .get(&cid)
                        .map(|m| m.is_active_at(valid_t, tx_t))
                        .unwrap_or(false);
                    if is_active {
                        let bm25_neg: f64 = row.get(1)?;
                        out.push((cid, (-bm25_neg) as f32));
                        if out.len() >= top_n {
                            return Ok(out);
                        }
                    }
                }
            }
            if raw_count < fast_limit {
                return Ok(out);
            }
            // Superseded/inactive claims filled the top window; query active claims directly.
            let rows = exact_stmt
                .query_map(params![fts_query, valid_t, tx_t, top_limit], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, f64>(1)?))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let mut exact_out = Vec::with_capacity(rows.len());
            for (cid_s, bm25_neg) in rows {
                if let Ok(cid) = ClaimId::from_str(&cid_s) {
                    exact_out.push((cid, (-bm25_neg) as f32));
                }
            }
            Ok(exact_out)
        };

        let and_query = terms
            .iter()
            .map(|t| format!("\"{t}\""))
            .collect::<Vec<_>>()
            .join(" AND ");
        let mut active = run_fts(&and_query)?;

        if active.is_empty() && terms.len() >= 2 {
            let mut by_len = terms.clone();
            by_len.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
            by_len.truncate(2);

            let pair_and = format!("\"{}\" AND \"{}\"", by_len[0], by_len[1]);
            active = run_fts(&pair_and)?;

            if active.is_empty() {
                let pair_or = format!("\"{}\" OR \"{}\"", by_len[0], by_len[1]);
                active = run_fts(&pair_or)?;
            }
        }

        Ok(active)
    }

    pub fn get_claim(&self, claim_id: ClaimId) -> Result<Option<MemoryClaim>, MemoryError> {
        let list = self.fetch_claims_by_ids(&[claim_id])?;
        Ok(list.into_iter().next())
    }

    fn fetch_claims_by_ids(&self, ids: &[ClaimId]) -> Result<Vec<MemoryClaim>, MemoryError> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let conn = self.conn.lock().expect("conn lock");
        let mut stmt = conn.prepare_cached(
            "SELECT c.claim_id, c.entity_id, e.canonical_name, e.kind, c.predicate, c.content_text,
                    c.source_kind, c.source_event_id, c.supersedes_claim_id, c.confidence_bps,
                    c.salience, c.decay_lambda, c.pinned, c.access_count, c.last_accessed_ms,
                    c.valid_from_ms, c.valid_to_ms, c.tx_from_ms, c.tx_to_ms
             FROM mem_claims c
             JOIN mem_entities e ON e.entity_id = c.entity_id
             WHERE c.claim_id = ?1",
        )?;
        let mut out = Vec::with_capacity(ids.len());
        for &cid in ids {
            if let Some(row) = stmt
                .query_row(params![cid.to_string()], map_claim_row)
                .optional()?
            {
                out.push(decode_claim_row(row)?);
            }
        }
        Ok(out)
    }

    /// Exports entities, claims, edges, and episodes active at `(valid_at_ms, tx_at_ms)`
    /// (or full history including superseded claims when `include_superseded = true`).
    pub fn snapshot(
        &self,
        valid_at_ms: TimestampMs,
        tx_at_ms: TimestampMs,
        include_superseded: bool,
        limit_claims: usize,
    ) -> Result<MemoryGraphSnapshot, MemoryError> {
        let conn = self.conn.lock().expect("conn lock");

        let entities =
            {
                let mut stmt = conn.prepare(
                "SELECT entity_id, kind, canonical_name, aliases_json, merged_into_id, created_at_ms
                 FROM mem_entities ORDER BY canonical_name ASC",
            )?;
                let rows = stmt
                    .query_map([], |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, String>(2)?,
                            r.get::<_, String>(3)?,
                            r.get::<_, Option<String>>(4)?,
                            r.get::<_, i64>(5)?,
                        ))
                    })?
                    .collect::<Result<Vec<_>, _>>()?;
                let mut out = Vec::with_capacity(rows.len());
                for (eid_s, kind_s, canonical_name, aliases_json, merged_s, created_at_ms) in rows {
                    out.push(MemoryEntity {
                        entity_id: EntityId::from_str(&eid_s)
                            .map_err(|e| MemoryError::CorruptRow(format!("entity_id: {e}")))?,
                        kind: EntityKind::from_str_lossy(&kind_s),
                        canonical_name,
                        aliases: serde_json::from_str(&aliases_json).unwrap_or_default(),
                        merged_into_id: match merged_s {
                            Some(s) => Some(EntityId::from_str(&s).map_err(|e| {
                                MemoryError::CorruptRow(format!("merged_into: {e}"))
                            })?),
                            None => None,
                        },
                        created_at_ms,
                    });
                }
                out
            };

        let claims = {
            let sql = if include_superseded {
                "SELECT c.claim_id, c.entity_id, e.canonical_name, e.kind, c.predicate, c.content_text,
                        c.source_kind, c.source_event_id, c.supersedes_claim_id, c.confidence_bps,
                        c.salience, c.decay_lambda, c.pinned, c.access_count, c.last_accessed_ms,
                        c.valid_from_ms, c.valid_to_ms, c.tx_from_ms, c.tx_to_ms
                 FROM mem_claims c
                 JOIN mem_entities e ON e.entity_id = c.entity_id
                 ORDER BY c.pinned DESC, c.tx_from_ms DESC
                 LIMIT ?1"
            } else {
                "SELECT c.claim_id, c.entity_id, e.canonical_name, e.kind, c.predicate, c.content_text,
                        c.source_kind, c.source_event_id, c.supersedes_claim_id, c.confidence_bps,
                        c.salience, c.decay_lambda, c.pinned, c.access_count, c.last_accessed_ms,
                        c.valid_from_ms, c.valid_to_ms, c.tx_from_ms, c.tx_to_ms
                 FROM mem_claims c
                 JOIN mem_entities e ON e.entity_id = c.entity_id
                 WHERE c.valid_from_ms <= ?1 AND (c.valid_to_ms IS NULL OR ?1 < c.valid_to_ms)
                   AND c.tx_from_ms <= ?2 AND (c.tx_to_ms IS NULL OR ?2 < c.tx_to_ms)
                 ORDER BY c.pinned DESC, c.salience DESC, c.tx_from_ms DESC
                 LIMIT ?3"
            };
            let mut stmt = conn.prepare(sql)?;
            let rows = if include_superseded {
                stmt.query_map(params![limit_claims as i64], map_claim_row)?
                    .collect::<Result<Vec<_>, _>>()?
            } else {
                stmt.query_map(
                    params![valid_at_ms, tx_at_ms, limit_claims as i64],
                    map_claim_row,
                )?
                .collect::<Result<Vec<_>, _>>()?
            };
            let mut out = Vec::with_capacity(rows.len());
            for r in rows {
                out.push(decode_claim_row(r)?);
            }
            out
        };

        let edges = {
            let mut stmt = conn.prepare(
                "SELECT edge_id, from_entity_id, relation, to_entity_id, weight, source_event_id,
                        valid_from_ms, valid_to_ms, tx_from_ms, tx_to_ms
                 FROM mem_edges
                 WHERE valid_from_ms <= ?1 AND (valid_to_ms IS NULL OR ?1 < valid_to_ms)
                   AND tx_from_ms <= ?2 AND (tx_to_ms IS NULL OR ?2 < tx_to_ms)
                 ORDER BY tx_from_ms DESC",
            )?;
            let rows = stmt
                .query_map(params![valid_at_ms, tx_at_ms], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, f64>(4)? as f32,
                        r.get::<_, String>(5)?,
                        r.get::<_, i64>(6)?,
                        r.get::<_, Option<i64>>(7)?,
                        r.get::<_, i64>(8)?,
                        r.get::<_, Option<i64>>(9)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let mut out = Vec::with_capacity(rows.len());
            for (eid_s, from_s, rel, to_s, w, ev_s, vf, vt, tf, tt) in rows {
                out.push(MemoryEdge {
                    edge_id: EdgeId::from_str(&eid_s)
                        .map_err(|e| MemoryError::CorruptRow(format!("edge_id: {e}")))?,
                    from_entity_id: EntityId::from_str(&from_s)
                        .map_err(|e| MemoryError::CorruptRow(format!("from_entity_id: {e}")))?,
                    relation: rel,
                    to_entity_id: EntityId::from_str(&to_s)
                        .map_err(|e| MemoryError::CorruptRow(format!("to_entity_id: {e}")))?,
                    weight: w,
                    source_event_id: EventId::from_str(&ev_s)
                        .map_err(|e| MemoryError::CorruptRow(format!("source_event_id: {e}")))?,
                    valid_from_ms: vf,
                    valid_to_ms: vt,
                    tx_from_ms: tf,
                    tx_to_ms: tt,
                });
            }
            out
        };

        let episodes = {
            let mut stmt = conn.prepare(
                "SELECT episode_id, thread_id, summary_text, cas_hash, started_at_ms, ended_at_ms
                 FROM mem_episodes ORDER BY ended_at_ms DESC LIMIT 50",
            )?;
            let rows = stmt
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, Option<String>>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, i64>(4)?,
                        r.get::<_, i64>(5)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            let mut out = Vec::with_capacity(rows.len());
            for (ep_s, tid_s, summary, cas_s, start_ms, end_ms) in rows {
                out.push(MemoryEpisode {
                    episode_id: EpisodeId::from_str(&ep_s)
                        .map_err(|e| MemoryError::CorruptRow(format!("episode_id: {e}")))?,
                    thread_id: match tid_s {
                        Some(s) => Some(
                            ThreadId::from_str(&s)
                                .map_err(|e| MemoryError::CorruptRow(format!("thread_id: {e}")))?,
                        ),
                        None => None,
                    },
                    summary_text: summary,
                    cas_hash: CasHash::from_hex(&cas_s)
                        .map_err(|e| MemoryError::CorruptRow(format!("cas_hash: {e}")))?,
                    started_at_ms: start_ms,
                    ended_at_ms: end_ms,
                });
            }
            out
        };

        Ok(MemoryGraphSnapshot {
            entities,
            claims,
            edges,
            episodes,
            embedder_backend: self.embedder.backend_name().to_string(),
            indexed_vectors: self.indexed_vector_count(),
        })
    }

    /// Returns all currently active claims for a given entity (used by consolidation).
    pub(crate) fn list_active_claims_for_entity(
        &self,
        entity_name: &str,
        now_ms: TimestampMs,
    ) -> Result<Vec<(MemoryClaim, Option<Vec<f32>>)>, MemoryError> {
        let conn = self.conn.lock().expect("conn lock");
        let mut stmt = conn.prepare(
            "SELECT c.claim_id, c.entity_id, e.canonical_name, e.kind, c.predicate, c.content_text,
                    c.source_kind, c.source_event_id, c.supersedes_claim_id, c.confidence_bps,
                    c.salience, c.decay_lambda, c.pinned, c.access_count, c.last_accessed_ms,
                    c.valid_from_ms, c.valid_to_ms, c.tx_from_ms, c.tx_to_ms, c.embedding_f32
             FROM mem_claims c
             JOIN mem_entities e ON e.entity_id = c.entity_id
             WHERE lower(e.canonical_name) = lower(?1)
               AND c.tx_to_ms IS NULL
               AND (c.valid_to_ms IS NULL OR ?2 < c.valid_to_ms)",
        )?;
        let rows = stmt
            .query_map(params![entity_name.trim(), now_ms], |r| {
                Ok((map_claim_row(r)?, r.get::<_, Option<Vec<u8>>>(19)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;

        let mut out = Vec::with_capacity(rows.len());
        for (raw, blob) in rows {
            let claim = decode_claim_row(raw)?;
            let vec = blob.map(|b| decode_f32_le(&b));
            out.push((claim, vec));
        }
        Ok(out)
    }

    pub(crate) fn reinforce_claim(
        &self,
        claim_id: ClaimId,
        now_ms: TimestampMs,
    ) -> Result<(), MemoryError> {
        let conn = self.conn.lock().expect("conn lock");
        conn.execute(
            "UPDATE mem_claims
             SET confidence_bps = MIN(10000, confidence_bps + 250),
                 salience = MIN(1.25, salience + 0.05),
                 access_count = access_count + 1,
                 last_accessed_ms = MAX(last_accessed_ms, ?1)
             WHERE claim_id = ?2",
            params![now_ms, claim_id.to_string()],
        )?;
        Ok(())
    }

    pub(crate) fn apply_salience_decay_pass(
        &self,
        now_ms: TimestampMs,
    ) -> Result<usize, MemoryError> {
        let mut conn = self.conn.lock().expect("conn lock");
        let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let rows: Vec<(String, f64, f64, i64, i64)> = {
            let mut stmt = tx.prepare(
                "SELECT claim_id, salience, decay_lambda, access_count, last_accessed_ms
                 FROM mem_claims
                 WHERE tx_to_ms IS NULL AND pinned = 0 AND decay_lambda > 0.0",
            )?;
            stmt.query_map([], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
            })?
            .collect::<Result<Vec<_>, _>>()?
        };

        let mut decayed = 0usize;
        for (cid_s, salience, decay_lambda, access_count, last_accessed_ms) in rows {
            let new_sal = compute_salience(
                false,
                salience as f32,
                decay_lambda as f32,
                access_count.max(0) as u64,
                last_accessed_ms,
                now_ms,
            );
            if (new_sal - (salience as f32)).abs() > 1e-4 {
                tx.execute(
                    "UPDATE mem_claims SET salience = ?1 WHERE claim_id = ?2",
                    params![new_sal as f64, cid_s],
                )?;
                decayed += 1;
            }
        }
        tx.commit()?;
        Ok(decayed)
    }

    /// Computes a deterministic canonical digest over all bi-temporal entities, claims, edges, and proposals.
    pub fn canonical_state_hash(&self) -> Result<CasHash, MemoryError> {
        let conn = self.conn.lock().expect("conn lock");
        let mut map: BTreeMap<String, Vec<String>> = BTreeMap::new();

        {
            let mut stmt = conn.prepare(
                "SELECT claim_id, entity_id, predicate, content_text, source_kind, pinned,
                        valid_from_ms, COALESCE(valid_to_ms, -1), tx_from_ms, COALESCE(tx_to_ms, -1)
                 FROM mem_claims ORDER BY claim_id ASC",
            )?;
            let rows = stmt
                .query_map([], |r| {
                    Ok(format!(
                        "{}|{}|{}|{}|{}|{}|{}|{}|{}|{}",
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, String>(4)?,
                        r.get::<_, i64>(5)?,
                        r.get::<_, i64>(6)?,
                        r.get::<_, i64>(7)?,
                        r.get::<_, i64>(8)?,
                        r.get::<_, i64>(9)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            map.insert("claims".into(), rows);
        }

        {
            let mut stmt = conn.prepare(
                "SELECT proposal_id, status, entity_name, predicate, content_text
                 FROM mem_proposals ORDER BY proposal_id ASC",
            )?;
            let rows = stmt
                .query_map([], |r| {
                    Ok(format!(
                        "{}|{}|{}|{}|{}",
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, String>(4)?,
                    ))
                })?
                .collect::<Result<Vec<_>, _>>()?;
            map.insert("proposals".into(), rows);
        }

        let bytes = serde_json::to_vec(&map)?;
        Ok(CasHash::from_bytes(&bytes))
    }
}

/// Computes bi-temporal salience decay per `docs/DESIGN.md §5.3`.
pub fn compute_salience(
    pinned: bool,
    base_salience: f32,
    decay_lambda: f32,
    access_count: u64,
    last_accessed_ms: TimestampMs,
    now_ms: TimestampMs,
) -> f32 {
    if pinned {
        return 1.25;
    }
    let dt_ms = (now_ms - last_accessed_ms).max(0) as f64;
    let dt_days = dt_ms / 86_400_000.0;
    let denom = 1.0 + 0.35 * ((1.0 + access_count as f64).ln());
    let decayed = (base_salience as f64) * (-(decay_lambda as f64) * dt_days / denom).exp();
    (decayed as f32).max(0.15)
}

pub fn estimate_claim_tokens(claim: &MemoryClaim) -> u64 {
    let chars = claim.entity_name.len() + claim.predicate.len() + claim.content_text.len() + 24;
    ((chars as u64) / 4).max(8)
}

pub(crate) fn extract_fts5_terms(raw: &str) -> Vec<String> {
    const STOPWORDS: &[&str] = &[
        "the", "and", "for", "with", "from", "that", "this", "are", "was", "were", "have", "has",
        "had", "not", "but", "into", "onto", "about", "over", "under",
    ];
    let mut terms: Vec<String> = Vec::new();
    let mut seen = HashSet::new();
    for tok in raw.split(|c: char| !c.is_alphanumeric()) {
        let lower = tok.to_ascii_lowercase();
        if lower.len() >= 2 && !STOPWORDS.contains(&lower.as_str()) && seen.insert(lower.clone()) {
            terms.push(lower);
            if terms.len() >= 10 {
                break;
            }
        }
    }
    terms
}

pub(crate) fn ensure_source_event_tx(
    tx: &Transaction<'_>,
    event_id: EventId,
    now_ms: TimestampMs,
) -> Result<(), MemoryError> {
    let exists: bool = tx
        .query_row(
            "SELECT 1 FROM events WHERE event_id = ?1",
            params![event_id.to_string()],
            |_| Ok(true),
        )
        .optional()?
        .unwrap_or(false);
    if !exists {
        let trace_id = TraceId::from_parts(now_ms.max(0) as u64, event_id.0.random());
        tx.execute(
            "INSERT INTO events
             (event_id, thread_id, stream_seq, trace_id, occurred_at_ms, actor_json, kind, payload_json)
             VALUES (?1, NULL, NULL, ?2, ?3, '{\"type\":\"system\"}', 'memory_anchor', '{}')",
            params![event_id.to_string(), trace_id.to_string(), now_ms],
        )?;
    }
    Ok(())
}

pub(crate) fn upsert_entity_tx(
    tx: &Transaction<'_>,
    kind: EntityKind,
    canonical_name: &str,
    aliases: &[String],
    now_ms: TimestampMs,
) -> Result<MemoryEntity, MemoryError> {
    let existing: Option<(String, String, String, String, Option<String>, i64)> = tx
        .query_row(
            "SELECT entity_id, kind, canonical_name, aliases_json, merged_into_id, created_at_ms
             FROM mem_entities WHERE lower(canonical_name) = lower(?1) LIMIT 1",
            params![canonical_name],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            },
        )
        .optional()?;

    if let Some((eid_s, kind_s, canon, aliases_json, merged_s, created_at_ms)) = existing {
        let entity_id = EntityId::from_str(&eid_s)
            .map_err(|e| MemoryError::CorruptRow(format!("entity_id: {e}")))?;
        let mut merged_aliases: Vec<String> =
            serde_json::from_str(&aliases_json).unwrap_or_default();
        let mut changed = false;
        for a in aliases {
            let trimmed = a.trim();
            if !trimmed.is_empty()
                && !merged_aliases
                    .iter()
                    .any(|x| x.eq_ignore_ascii_case(trimmed))
            {
                merged_aliases.push(trimmed.to_string());
                changed = true;
            }
        }
        if changed {
            tx.execute(
                "UPDATE mem_entities SET aliases_json = ?1 WHERE entity_id = ?2",
                params![serde_json::to_string(&merged_aliases)?, eid_s],
            )?;
        }
        let merged_into_id = match merged_s {
            Some(s) => Some(
                EntityId::from_str(&s)
                    .map_err(|e| MemoryError::CorruptRow(format!("merged_into_id: {e}")))?,
            ),
            None => None,
        };
        return Ok(MemoryEntity {
            entity_id,
            kind: EntityKind::from_str_lossy(&kind_s),
            canonical_name: canon,
            aliases: merged_aliases,
            merged_into_id,
            created_at_ms,
        });
    }

    let entity_id = EntityId::new_random();
    let clean_aliases: Vec<String> = aliases
        .iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();
    tx.execute(
        "INSERT INTO mem_entities
         (entity_id, kind, canonical_name, aliases_json, merged_into_id, created_at_ms)
         VALUES (?1, ?2, ?3, ?4, NULL, ?5)",
        params![
            entity_id.to_string(),
            kind.as_str(),
            canonical_name,
            serde_json::to_string(&clean_aliases)?,
            now_ms,
        ],
    )?;

    Ok(MemoryEntity {
        entity_id,
        kind,
        canonical_name: canonical_name.to_string(),
        aliases: clean_aliases,
        merged_into_id: None,
        created_at_ms: now_ms,
    })
}

fn ensure_memory_migrations(conn: &Connection) -> Result<(), MemoryError> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS schema_migrations (
             version       INTEGER PRIMARY KEY,
             applied_at_ms INTEGER NOT NULL
         ) STRICT;",
    )?;
    for (ver, sql) in [
        (1i64, INITIAL_SCHEMA_SQL),
        (2i64, SPRINT2_SCHEMA_SQL),
        (3i64, SPRINT3_SCHEMA_SQL),
    ] {
        let applied: bool = conn
            .query_row(
                "SELECT 1 FROM schema_migrations WHERE version = ?1",
                params![ver],
                |_| Ok(true),
            )
            .optional()?
            .unwrap_or(false);
        if !applied {
            conn.execute_batch(sql)?;
            conn.execute(
                "INSERT OR IGNORE INTO schema_migrations (version, applied_at_ms) VALUES (?1, 0)",
                params![ver],
            )?;
        }
    }
    conn.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_mem_claims_cover_bitemp
         ON mem_claims(claim_id, valid_from_ms, valid_to_ms, tx_from_ms, tx_to_ms);",
    )?;
    Ok(())
}

type ClaimRawRow = (
    String,
    String,
    String,
    String,
    String,
    String,
    String,
    String,
    Option<String>,
    i64,
    f64,
    f64,
    i64,
    i64,
    i64,
    i64,
    Option<i64>,
    i64,
    Option<i64>,
);

fn map_claim_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<ClaimRawRow> {
    Ok((
        r.get(0)?,
        r.get(1)?,
        r.get(2)?,
        r.get(3)?,
        r.get(4)?,
        r.get(5)?,
        r.get(6)?,
        r.get(7)?,
        r.get(8)?,
        r.get(9)?,
        r.get(10)?,
        r.get(11)?,
        r.get(12)?,
        r.get(13)?,
        r.get(14)?,
        r.get(15)?,
        r.get(16)?,
        r.get(17)?,
        r.get(18)?,
    ))
}

fn decode_claim_row(r: ClaimRawRow) -> Result<MemoryClaim, MemoryError> {
    let (
        cid_s,
        eid_s,
        entity_name,
        entity_kind_s,
        predicate,
        content_text,
        source_kind_s,
        source_ev_s,
        supersedes_s,
        confidence_bps,
        salience,
        decay_lambda,
        pinned,
        access_count,
        last_accessed_ms,
        valid_from_ms,
        valid_to_ms,
        tx_from_ms,
        tx_to_ms,
    ) = r;
    Ok(MemoryClaim {
        claim_id: ClaimId::from_str(&cid_s)
            .map_err(|e| MemoryError::CorruptRow(format!("claim_id: {e}")))?,
        entity_id: EntityId::from_str(&eid_s)
            .map_err(|e| MemoryError::CorruptRow(format!("entity_id: {e}")))?,
        entity_name,
        entity_kind: EntityKind::from_str_lossy(&entity_kind_s),
        predicate,
        content_text,
        source_kind: MemorySourceKind::from_db_str(&source_kind_s),
        source_event_id: EventId::from_str(&source_ev_s)
            .map_err(|e| MemoryError::CorruptRow(format!("source_event_id: {e}")))?,
        supersedes_claim_id: match supersedes_s {
            Some(s) => Some(
                ClaimId::from_str(&s)
                    .map_err(|e| MemoryError::CorruptRow(format!("supersedes_claim_id: {e}")))?,
            ),
            None => None,
        },
        confidence_bps: confidence_bps.clamp(0, 10_000) as u16,
        salience: salience as f32,
        decay_lambda: decay_lambda as f32,
        pinned: pinned != 0,
        access_count: access_count.max(0) as u64,
        last_accessed_ms,
        valid_from_ms,
        valid_to_ms,
        tx_from_ms,
        tx_to_ms,
    })
}

fn derive_closed_slice_claim_id(
    old_claim_id: ClaimId,
    source_event_id: EventId,
    valid_to_ms: TimestampMs,
    tx_from_ms: TimestampMs,
) -> ClaimId {
    let material = format!(
        "bitemp_closed_slice|{}|{}|{}|{}",
        old_claim_id, source_event_id, valid_to_ms, tx_from_ms
    );
    let digest = CasHash::from_bytes(material.as_bytes());
    let b = digest.as_bytes();
    let mut rand_bytes = [0u8; 16];
    rand_bytes[6..16].copy_from_slice(&b[..10]);
    let rand80 = u128::from_be_bytes(rand_bytes);
    ClaimId::from_parts(tx_from_ms.max(0) as u64, rand80)
}
