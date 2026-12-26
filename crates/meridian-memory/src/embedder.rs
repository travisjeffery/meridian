use meridian_types::MemoryConfig;
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use thiserror::Error;
use tracing::{info, warn};

/// Standard embedding dimensionality matching `nomic-embed-text-v1.5` and `bge-base-en-v1.5` (768-d).
pub const EMBED_DIM: usize = 768;

#[derive(Debug, Error)]
pub enum EmbedderError {
    #[error("onnx runtime error: {0}")]
    Onnx(String),
    #[error("tokenizer error: {0}")]
    Tokenizer(String),
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
}

pub trait Embedder: Send + Sync {
    fn dim(&self) -> usize {
        EMBED_DIM
    }

    fn backend_name(&self) -> &str;

    fn embed_document(&self, text: &str) -> Result<Vec<f32>, EmbedderError>;

    fn embed_query(&self, text: &str) -> Result<Vec<f32>, EmbedderError> {
        self.embed_document(text)
    }
}

/// Deterministic, zero-weight, 768-d local embedder used as automatic fallback when ONNX model
/// weights are absent (e.g. test/CI or fresh local setup).
///
/// Combines:
/// - Normalized word tokens (weighted 2.0)
/// - Morphological stems (weighted 1.5)
/// - Character 3-grams and 4-grams (weighted 0.7) for morphological/substring tolerance
/// - Word bigrams (weighted 1.2) for phrase semantics
/// Projected via deterministic BLAKE3 signed random hashing across 4 sparse coordinates per feature,
/// then L2-normalized to unit length.
#[derive(Debug, Clone, Default)]
pub struct DeterministicLocalEmbedder;

impl DeterministicLocalEmbedder {
    pub fn new() -> Self {
        Self
    }

    fn embed_internal(text: &str) -> Vec<f32> {
        let mut vec = vec![0.0f32; EMBED_DIM];
        let normalized = normalize_text(text);
        let tokens: Vec<&str> = normalized
            .split_whitespace()
            .filter(|t| !t.is_empty())
            .collect();

        if tokens.is_empty() {
            return vec;
        }

        for (idx, &tok) in tokens.iter().enumerate() {
            // Exact token
            project_feature(&mut vec, b"tok:", tok.as_bytes(), 2.0);

            // Light Porter-like stem
            let stem = light_stem(tok);
            if stem != tok {
                project_feature(&mut vec, b"stm:", stem.as_bytes(), 1.5);
            }

            // Character 3-grams for partial/alias overlap
            let padded = format!("^{tok}$");
            let bytes = padded.as_bytes();
            if bytes.len() >= 3 {
                for win in bytes.windows(3) {
                    project_feature(&mut vec, b"c3:", win, 0.45);
                }
            }
            if bytes.len() >= 4 {
                for win in bytes.windows(4) {
                    project_feature(&mut vec, b"c4:", win, 0.35);
                }
            }

            // Adjacent token bigrams
            if idx + 1 < tokens.len() {
                let bigram = format!("{tok}_{}", tokens[idx + 1]);
                project_feature(&mut vec, b"bi:", bigram.as_bytes(), 1.2);
            }
        }

        l2_normalize(&mut vec);
        vec
    }
}

impl Embedder for DeterministicLocalEmbedder {
    fn backend_name(&self) -> &str {
        "deterministic_local_768d"
    }

    fn embed_document(&self, text: &str) -> Result<Vec<f32>, EmbedderError> {
        Ok(Self::embed_internal(text))
    }

    fn embed_query(&self, text: &str) -> Result<Vec<f32>, EmbedderError> {
        Ok(Self::embed_internal(text))
    }
}

/// Minimal WordPiece tokenizer supporting standard HuggingFace `vocab.txt` (BGE / Nomic BERT models).
#[derive(Debug, Clone)]
struct WordPieceTokenizer {
    vocab: HashMap<String, i64>,
    cls_id: i64,
    sep_id: i64,
    unk_id: i64,
    max_len: usize,
}

impl WordPieceTokenizer {
    fn load(path: &Path) -> Result<Self, EmbedderError> {
        let raw = std::fs::read_to_string(path)?;
        let mut vocab = HashMap::new();
        if path
            .extension()
            .and_then(|e| e.to_str())
            .map(|e| e.eq_ignore_ascii_case("json"))
            .unwrap_or(false)
        {
            let v: serde_json::Value = serde_json::from_str(&raw)
                .map_err(|e| EmbedderError::Tokenizer(format!("invalid tokenizer.json: {e}")))?;
            if let Some(obj) = v
                .get("model")
                .and_then(|m| m.get("vocab"))
                .and_then(|m| m.as_object())
            {
                for (tok, id) in obj {
                    if let Some(n) = id.as_i64() {
                        vocab.insert(tok.clone(), n);
                    }
                }
            }
        } else {
            for (idx, line) in raw.lines().enumerate() {
                let tok = line.trim();
                if !tok.is_empty() {
                    vocab.insert(tok.to_string(), idx as i64);
                }
            }
        }
        if vocab.is_empty() {
            return Err(EmbedderError::Tokenizer(
                "tokenizer vocabulary is empty".into(),
            ));
        }
        let cls_id = *vocab
            .get("[CLS]")
            .or_else(|| vocab.get("<s>"))
            .unwrap_or(&101);
        let sep_id = *vocab
            .get("[SEP]")
            .or_else(|| vocab.get("</s>"))
            .unwrap_or(&102);
        let unk_id = *vocab
            .get("[UNK]")
            .or_else(|| vocab.get("<unk>"))
            .unwrap_or(&100);
        Ok(Self {
            vocab,
            cls_id,
            sep_id,
            unk_id,
            max_len: 512,
        })
    }

    fn encode(&self, text: &str) -> (Vec<i64>, Vec<i64>, Vec<i64>) {
        let mut ids = Vec::with_capacity(64);
        ids.push(self.cls_id);
        let lower = text.to_ascii_lowercase();
        for word in lower.split(|c: char| !c.is_alphanumeric()) {
            if word.is_empty() {
                continue;
            }
            if ids.len() + 1 >= self.max_len {
                break;
            }
            if let Some(&id) = self.vocab.get(word) {
                ids.push(id);
                continue;
            }
            let chars: Vec<char> = word.chars().collect();
            let mut start = 0;
            let mut sub_ids = Vec::new();
            let mut bad = false;
            while start < chars.len() {
                let mut end = chars.len();
                let mut found = None;
                while start < end {
                    let mut piece: String = chars[start..end].iter().collect();
                    if start > 0 {
                        piece = format!("##{piece}");
                    }
                    if let Some(&id) = self.vocab.get(&piece) {
                        found = Some(id);
                        break;
                    }
                    end -= 1;
                }
                match found {
                    Some(id) => {
                        sub_ids.push(id);
                        start = end;
                    }
                    None => {
                        bad = true;
                        break;
                    }
                }
            }
            if bad {
                ids.push(self.unk_id);
            } else {
                for sid in sub_ids {
                    if ids.len() + 1 >= self.max_len {
                        break;
                    }
                    ids.push(sid);
                }
            }
        }
        ids.push(self.sep_id);
        let len = ids.len();
        let attention_mask = vec![1i64; len];
        let token_type_ids = vec![0i64; len];
        (ids, attention_mask, token_type_ids)
    }
}

/// Local ONNX embedding engine using `ort` (`load-dynamic`) for `nomic-embed-text-v1.5`
/// or `bge-base-en-v1.5`.
pub struct OnnxEmbedder {
    session: Mutex<ort::session::Session>,
    tokenizer: WordPieceTokenizer,
    backend_label: String,
    is_nomic: bool,
    has_token_type_ids: bool,
}

impl OnnxEmbedder {
    pub fn try_load(
        model_path: &Path,
        tokenizer_path: &Path,
        ort_dylib_path: Option<&Path>,
    ) -> Result<Self, EmbedderError> {
        if !model_path.exists() {
            return Err(EmbedderError::Onnx(format!(
                "ONNX model not found at {}",
                model_path.display()
            )));
        }
        let tokenizer = WordPieceTokenizer::load(tokenizer_path)?;

        let env = if let Some(dylib) = ort_dylib_path {
            if !dylib.exists() {
                return Err(EmbedderError::Onnx(format!(
                    "ORT dylib not found at {}",
                    dylib.display()
                )));
            }
            ort::init_from(dylib)
                .map_err(|e| EmbedderError::Onnx(format!("failed loading ORT dylib: {e}")))?
                .build()
                .map_err(|e| EmbedderError::Onnx(e.to_string()))?
        } else if let Ok(env_path) = std::env::var("ORT_DYLIB_PATH") {
            let p = Path::new(&env_path);
            if !p.exists() {
                return Err(EmbedderError::Onnx(format!(
                    "ORT_DYLIB_PATH not found at {}",
                    p.display()
                )));
            }
            ort::init_from(p)
                .map_err(|e| EmbedderError::Onnx(format!("failed loading ORT_DYLIB_PATH: {e}")))?
                .build()
                .map_err(|e| EmbedderError::Onnx(e.to_string()))?
        } else {
            // Try common system paths before giving up cleanly to deterministic fallback
            let candidates = [
                "/usr/lib/libonnxruntime.so",
                "/usr/local/lib/libonnxruntime.so",
                "/usr/lib64/libonnxruntime.so",
            ];
            let mut built = None;
            for cand in candidates {
                if Path::new(cand).exists() {
                    if let Ok(builder) = ort::init_from(cand) {
                        if let Ok(e) = builder.build() {
                            built = Some(e);
                            break;
                        }
                    }
                }
            }
            built.ok_or_else(|| {
                EmbedderError::Onnx(
                    "libonnxruntime.so not found (set ORT_DYLIB_PATH or memory.ort_dylib_path)"
                        .into(),
                )
            })?
        };

        let session = ort::session::Session::builder(&env)
            .map_err(|e| EmbedderError::Onnx(e.to_string()))?
            .with_intra_threads(4)
            .map_err(|e| EmbedderError::Onnx(e.to_string()))?
            .commit_from_file(model_path)
            .map_err(|e| EmbedderError::Onnx(e.to_string()))?;

        let has_token_type_ids = session
            .inputs()
            .iter()
            .any(|inp| inp.name() == "token_type_ids");
        let file_name = model_path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("onnx-model")
            .to_string();
        let is_nomic = file_name.to_ascii_lowercase().contains("nomic");

        Ok(Self {
            session: Mutex::new(session),
            tokenizer,
            backend_label: format!("onnx:{file_name}"),
            is_nomic,
            has_token_type_ids,
        })
    }

    fn run_embedding(&self, text: &str) -> Result<Vec<f32>, EmbedderError> {
        let (input_ids, attention_mask, token_type_ids) = self.tokenizer.encode(text);
        let seq_len = input_ids.len();

        let ids_tensor = ort::value::Tensor::from_array(([1usize, seq_len], input_ids))
            .map_err(|e| EmbedderError::Onnx(e.to_string()))?;
        let mask_tensor =
            ort::value::Tensor::from_array(([1usize, seq_len], attention_mask.clone()))
                .map_err(|e| EmbedderError::Onnx(e.to_string()))?;

        let mut session = self
            .session
            .lock()
            .map_err(|_| EmbedderError::Onnx("session lock poisoned".into()))?;

        let outputs = if self.has_token_type_ids {
            let tt_tensor = ort::value::Tensor::from_array(([1usize, seq_len], token_type_ids))
                .map_err(|e| EmbedderError::Onnx(e.to_string()))?;
            session
                .run(ort::inputs![
                    "input_ids" => ids_tensor,
                    "attention_mask" => mask_tensor,
                    "token_type_ids" => tt_tensor
                ])
                .map_err(|e| EmbedderError::Onnx(e.to_string()))?
        } else {
            session
                .run(ort::inputs![
                    "input_ids" => ids_tensor,
                    "attention_mask" => mask_tensor
                ])
                .map_err(|e| EmbedderError::Onnx(e.to_string()))?
        };

        let (_, first_output) = outputs
            .iter()
            .next()
            .ok_or_else(|| EmbedderError::Onnx("ONNX model produced zero outputs".into()))?;
        let (shape, data) = first_output
            .try_extract_tensor::<f32>()
            .map_err(|e| EmbedderError::Onnx(e.to_string()))?;

        let dims: Vec<usize> = shape.iter().map(|&d| d.max(0) as usize).collect();
        let mut pooled = vec![0.0f32; EMBED_DIM];
        if dims.len() == 3 {
            // [1, seq_len, hidden] -> masked mean pooling
            let tokens = dims[1];
            let hidden = dims[2];
            let copy_dim = hidden.min(EMBED_DIM);
            let mut active = 0.0f32;
            for t in 0..tokens {
                if attention_mask.get(t).copied().unwrap_or(0) == 0 {
                    continue;
                }
                active += 1.0;
                let base = t * hidden;
                for d in 0..copy_dim {
                    pooled[d] += data[base + d];
                }
            }
            if active > 0.0 {
                for v in pooled.iter_mut().take(copy_dim) {
                    *v /= active;
                }
            }
        } else if dims.len() == 2 {
            // [1, hidden] already pooled
            let copy_dim = dims[1].min(EMBED_DIM);
            pooled[..copy_dim].copy_from_slice(&data[..copy_dim]);
        } else {
            return Err(EmbedderError::Onnx(format!(
                "unexpected ONNX output tensor shape: {dims:?}"
            )));
        }

        l2_normalize(&mut pooled);
        Ok(pooled)
    }
}

impl Embedder for OnnxEmbedder {
    fn backend_name(&self) -> &str {
        &self.backend_label
    }

    fn embed_document(&self, text: &str) -> Result<Vec<f32>, EmbedderError> {
        if self.is_nomic {
            self.run_embedding(&format!("search_document: {text}"))
        } else {
            self.run_embedding(text)
        }
    }

    fn embed_query(&self, text: &str) -> Result<Vec<f32>, EmbedderError> {
        if self.is_nomic {
            self.run_embedding(&format!("search_query: {text}"))
        } else {
            self.run_embedding(text)
        }
    }
}

/// Automatically selects `OnnxEmbedder` when configured model weights & runtime are present,
/// falling back cleanly to `DeterministicLocalEmbedder` in test/CI or weight-less environments.
pub fn build_embedder(cfg: &MemoryConfig) -> Arc<dyn Embedder> {
    if let Some(ref model_path) = cfg.onnx_model_path {
        let tok_path = cfg.onnx_tokenizer_path.clone().unwrap_or_else(|| {
            model_path
                .parent()
                .map(|p| p.join("vocab.txt"))
                .unwrap_or_else(|| Path::new("vocab.txt").to_path_buf())
        });
        match OnnxEmbedder::try_load(model_path, &tok_path, cfg.ort_dylib_path.as_deref()) {
            Ok(onnx) => {
                info!(backend = onnx.backend_name(), "loaded local ONNX embedder");
                return Arc::new(onnx);
            }
            Err(e) => {
                warn!(
                    error = %e,
                    model = %model_path.display(),
                    "ONNX embedder unavailable; falling back to deterministic local 768d embedder"
                );
            }
        }
    }
    Arc::new(DeterministicLocalEmbedder::new())
}

fn normalize_text(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut prev_space = true;
    for ch in input.chars() {
        if ch.is_alphanumeric() {
            for lower in ch.to_lowercase() {
                out.push(lower);
            }
            prev_space = false;
        } else if !prev_space {
            out.push(' ');
            prev_space = true;
        }
    }
    out
}

fn light_stem(tok: &str) -> &str {
    if tok.len() <= 4 {
        return tok;
    }
    for suffix in ["ing", "ed", "es", "s", "ly"] {
        if let Some(stripped) = tok.strip_suffix(suffix) {
            if stripped.len() >= 3 {
                return stripped;
            }
        }
    }
    tok
}

fn project_feature(vec: &mut [f32], prefix: &[u8], feat: &[u8], weight: f32) {
    let mut hasher = blake3::Hasher::new();
    hasher.update(prefix);
    hasher.update(feat);
    let digest = hasher.finalize();
    let b = digest.as_bytes();
    // 4 sparse signed random projections per feature -> low collision & fast similarity
    for k in 0..4 {
        let off = k * 4;
        let idx = (u16::from_le_bytes([b[off], b[off + 1]]) as usize) % EMBED_DIM;
        let sign = if (b[off + 2] & 1) == 0 {
            1.0f32
        } else {
            -1.0f32
        };
        vec[idx] += sign * weight;
    }
}

pub fn l2_normalize(vec: &mut [f32]) {
    let norm_sq: f32 = vec.iter().map(|&x| x * x).sum();
    if norm_sq > 1e-12 {
        let inv = norm_sq.sqrt().recip();
        for x in vec.iter_mut() {
            *x *= inv;
        }
    }
}
