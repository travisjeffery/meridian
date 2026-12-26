use meridian_types::{CasHash, TimestampMs};
use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use thiserror::Error;
use ulid::Ulid;

const MAGIC_RAW: &[u8; 4] = b"MRAW";
const MAGIC_ZSTD: &[u8; 4] = b"MZST";

#[derive(Debug, Error)]
pub enum CasError {
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
    #[error("blob not found: {0}")]
    NotFound(CasHash),
    #[error("blob integrity mismatch for {expected}: computed {actual}")]
    IntegrityMismatch { expected: CasHash, actual: CasHash },
    #[error("corrupt blob framing for {0}")]
    CorruptFraming(CasHash),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CasBlobMeta {
    pub hash: CasHash,
    pub media_type: String,
    pub raw_bytes: u64,
    pub stored_bytes: u64,
    pub encoding: String,
    pub created_at_ms: TimestampMs,
}

#[derive(Debug, Clone)]
enum CasBackend {
    Disk(PathBuf),
    Memory {
        root: PathBuf,
        blobs: Arc<RwLock<HashMap<CasHash, Vec<u8>>>>,
    },
}

/// Content-addressed BLAKE3 blob store with atomic fsync+rename disk persistence
/// (for production) and an exact-parity in-memory backend (for high-speed DST),
/// both using identical zstd/raw framing and BLAKE3 integrity verification.
#[derive(Debug, Clone)]
pub struct CasStore {
    backend: CasBackend,
}

impl CasStore {
    pub fn open(root: impl AsRef<Path>) -> Result<Self, CasError> {
        let root = root.as_ref().to_path_buf();
        fs::create_dir_all(root.join(".tmp"))?;
        Ok(Self {
            backend: CasBackend::Disk(root),
        })
    }

    pub fn open_in_memory() -> Self {
        Self {
            backend: CasBackend::Memory {
                root: PathBuf::from(":memory:/cas"),
                blobs: Arc::new(RwLock::new(HashMap::new())),
            },
        }
    }

    pub fn root(&self) -> &Path {
        match &self.backend {
            CasBackend::Disk(p) => p,
            CasBackend::Memory { root, .. } => root,
        }
    }

    pub fn blob_path(&self, hash: &CasHash) -> PathBuf {
        let hex = hash.to_hex();
        self.root().join(&hex[0..2]).join(&hex[2..4]).join(&hex)
    }

    pub fn put(
        &self,
        media_type: &str,
        data: &[u8],
        now_ms: TimestampMs,
    ) -> Result<CasBlobMeta, CasError> {
        let hash = CasHash::from_bytes(data);
        let compressible = is_compressible(media_type) && data.len() >= 128;

        let (encoding, payload) = if compressible {
            let compressed = zstd::bulk::compress(data, 3)?;
            if compressed.len() < data.len() {
                ("zstd".to_string(), compressed)
            } else {
                ("raw".to_string(), data.to_vec())
            }
        } else {
            ("raw".to_string(), data.to_vec())
        };

        let stored_bytes = (4 + payload.len()) as u64;
        let magic = if encoding == "zstd" {
            MAGIC_ZSTD
        } else {
            MAGIC_RAW
        };

        match &self.backend {
            CasBackend::Disk(root) => {
                let final_path = self.blob_path(&hash);
                // Content-addressed blobs are immutable; skip write if already present.
                if !final_path.exists() {
                    if let Some(parent) = final_path.parent() {
                        fs::create_dir_all(parent)?;
                    }
                    let tmp_name = format!("{}.tmp", Ulid::new());
                    let tmp_path = root.join(".tmp").join(tmp_name);
                    {
                        let mut f = File::create(&tmp_path)?;
                        f.write_all(magic)?;
                        f.write_all(&payload)?;
                        f.sync_all()?;
                    }
                    // Atomic rename into sharded final location
                    match fs::rename(&tmp_path, &final_path) {
                        Ok(()) => {}
                        Err(e) if final_path.exists() => {
                            let _ = fs::remove_file(&tmp_path);
                            let _ = e;
                        }
                        Err(e) => {
                            let _ = fs::remove_file(&tmp_path);
                            return Err(e.into());
                        }
                    }
                }
            }
            CasBackend::Memory { blobs, .. } => {
                let mut map = blobs.write().expect("cas mem lock");
                map.entry(hash).or_insert_with(|| {
                    let mut framed = Vec::with_capacity(4 + payload.len());
                    framed.extend_from_slice(magic);
                    framed.extend_from_slice(&payload);
                    framed
                });
            }
        }

        Ok(CasBlobMeta {
            hash,
            media_type: media_type.to_string(),
            raw_bytes: data.len() as u64,
            stored_bytes,
            encoding,
            created_at_ms: now_ms,
        })
    }

    pub fn get(&self, hash: &CasHash) -> Result<Vec<u8>, CasError> {
        let raw_file = match &self.backend {
            CasBackend::Disk(_) => {
                let path = self.blob_path(hash);
                if !path.exists() {
                    return Err(CasError::NotFound(*hash));
                }
                let mut buf = Vec::new();
                File::open(&path)?.read_to_end(&mut buf)?;
                buf
            }
            CasBackend::Memory { blobs, .. } => {
                let map = blobs.read().expect("cas mem lock");
                map.get(hash).cloned().ok_or(CasError::NotFound(*hash))?
            }
        };

        if raw_file.len() < 4 {
            return Err(CasError::CorruptFraming(*hash));
        }
        let (magic, body) = raw_file.split_at(4);
        let decoded = if magic == MAGIC_RAW {
            body.to_vec()
        } else if magic == MAGIC_ZSTD {
            zstd::stream::decode_all(body)?
        } else {
            return Err(CasError::CorruptFraming(*hash));
        };

        let actual = CasHash::from_bytes(&decoded);
        if actual != *hash {
            return Err(CasError::IntegrityMismatch {
                expected: *hash,
                actual,
            });
        }
        Ok(decoded)
    }

    pub fn exists(&self, hash: &CasHash) -> bool {
        match &self.backend {
            CasBackend::Disk(_) => self.blob_path(hash).exists(),
            CasBackend::Memory { blobs, .. } => {
                blobs.read().expect("cas mem lock").contains_key(hash)
            }
        }
    }

    pub fn clear_in_memory(&self) {
        if let CasBackend::Memory { blobs, .. } = &self.backend {
            blobs.write().expect("cas mem lock").clear();
        }
    }
}

fn is_compressible(media_type: &str) -> bool {
    let lower = media_type.to_ascii_lowercase();
    lower.starts_with("text/")
        || lower.starts_with("application/json")
        || lower.contains("+json")
        || lower.starts_with("image/svg+xml")
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    #[test]
    fn cas_roundtrip_dedup_and_integrity_check() {
        let dir = tempdir().unwrap();
        let cas = CasStore::open(dir.path().join("cas")).unwrap();

        let text = "Meridian content-addressed store test payload. ".repeat(32);
        let meta1 = cas.put("text/plain", text.as_bytes(), 1000).unwrap();
        assert_eq!(meta1.encoding, "zstd");
        assert!(meta1.stored_bytes < meta1.raw_bytes);

        let meta2 = cas.put("text/plain", text.as_bytes(), 2000).unwrap();
        assert_eq!(meta1.hash, meta2.hash);

        let loaded = cas.get(&meta1.hash).unwrap();
        assert_eq!(loaded, text.as_bytes());

        // Tamper with stored blob -> must fail BLAKE3 verification
        let path = cas.blob_path(&meta1.hash);
        let mut raw = fs::read(&path).unwrap();
        let last = raw.len() - 1;
        raw[last] ^= 0xFF;
        fs::write(&path, raw).unwrap();
        assert!(cas.get(&meta1.hash).is_err());
    }
}
