use crate::{Storage, StorageError};
use meridian_kernel::KernelState;
use meridian_types::{
    BackupCasEntry, BackupManifest, CasHash, RestoreVerificationReport, TimestampMs,
};
use rusqlite::params;
use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;
use ulid::Ulid;

pub const BACKUP_FORMAT_VERSION: u32 = 1;
pub const BACKUP_DB_FILENAME: &str = "meridian.db";
pub const BACKUP_MANIFEST_FILENAME: &str = "manifest.json";

/// Atomically backs up a Meridian SQLite WAL database (`VACUUM INTO`) and all CAS blobs
/// into `dest_dir`, writing a BLAKE3-verified `manifest.json`.
pub fn create_atomic_backup(
    storage: &Storage,
    dest_dir: impl AsRef<Path>,
    now_ms: TimestampMs,
) -> Result<BackupManifest, StorageError> {
    let dest_dir = dest_dir.as_ref();
    fs::create_dir_all(dest_dir)?;

    let db_tmp = dest_dir.join(format!("{BACKUP_DB_FILENAME}.{}.tmp", Ulid::new()));
    let db_final = dest_dir.join(BACKUP_DB_FILENAME);
    if db_tmp.exists() {
        let _ = fs::remove_file(&db_tmp);
    }

    // 1. Atomic SQLite VACUUM INTO under writer lock, capturing event_count + projection_hash
    // consistent with the exact snapshot written to disk.
    let (event_count, projection_hash_hex) = {
        let conn = storage.writer.lock().expect("writer mutex poisoned");
        let count: i64 = conn.query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))?;
        let tmp_str = db_tmp.to_string_lossy().to_string();
        conn.execute("VACUUM INTO ?1", params![tmp_str])?;
        (count.max(0) as usize, String::new())
    };
    let _ = projection_hash_hex;

    // Atomically swap vacuumed DB into place
    if db_final.exists() {
        fs::remove_file(&db_final)?;
    }
    fs::rename(&db_tmp, &db_final)?;

    // Compute exact projection hash from the vacuumed snapshot DB (guarantees 100% consistency
    // even if concurrent writes occur right after VACUUM INTO releases the lock).
    let (db_blake3_hex, db_bytes) = blake3_file(&db_final)?;

    // 2. Copy all CAS blobs (excluding `.tmp`) and record BLAKE3 digests
    let src_cas = storage.cas().root();
    let dst_cas = dest_dir.join("cas");
    fs::create_dir_all(&dst_cas)?;

    let mut cas_entries = Vec::new();
    if src_cas.exists() {
        copy_cas_tree(src_cas, src_cas, &dst_cas, &mut cas_entries)?;
    }
    cas_entries.sort_by(|a, b| a.rel_path.cmp(&b.rel_path));

    // Open the backup copy in an isolated temp verify view or directly read its projection hash
    // without touching WAL of the backup file (read via copy in temp dir so backup dir stays pristine).
    let snap_hash = {
        let tmp_inspect = tempfile::tempdir()?;
        let inspect_db = tmp_inspect.path().join(BACKUP_DB_FILENAME);
        fs::copy(&db_final, &inspect_db)?;
        let inspect_storage = Storage::open(tmp_inspect.path())?;
        inspect_storage.compute_projection_hash()?.to_hex()
    };

    let manifest = BackupManifest {
        format_version: BACKUP_FORMAT_VERSION,
        created_at_ms: now_ms,
        db_filename: BACKUP_DB_FILENAME.to_string(),
        db_blake3_hex,
        db_bytes,
        event_count,
        projection_hash_hex: snap_hash,
        cas_blob_count: cas_entries.len(),
        cas_entries,
    };

    let manifest_bytes = serde_json::to_vec_pretty(&manifest)?;
    let manifest_tmp = dest_dir.join(format!("{BACKUP_MANIFEST_FILENAME}.{}.tmp", Ulid::new()));
    {
        let mut f = File::create(&manifest_tmp)?;
        f.write_all(&manifest_bytes)?;
        f.sync_all()?;
    }
    fs::rename(&manifest_tmp, dest_dir.join(BACKUP_MANIFEST_FILENAME))?;

    Ok(manifest)
}

/// Verifies a Meridian backup directory end-to-end:
/// 1. Parses `manifest.json` and checks format version.
/// 2. Verifies BLAKE3 hash & byte size of `meridian.db` and every CAS blob file.
/// 3. Restores into an isolated temporary directory (or explicit `restore_target`).
/// 4. Runs SQLite `PRAGMA integrity_check`, validates every CAS blob content hash,
///    hydrates a fresh `KernelState`, rebuilds projections from `events`, and confirms
///    projection hash equality with the backup manifest.
pub fn verify_and_restore_backup(
    backup_dir: impl AsRef<Path>,
    restore_target: Option<&Path>,
) -> Result<RestoreVerificationReport, StorageError> {
    let started = Instant::now();
    let backup_dir = backup_dir.as_ref();
    let manifest_path = backup_dir.join(BACKUP_MANIFEST_FILENAME);
    if !manifest_path.exists() {
        return Err(StorageError::CorruptRow(format!(
            "backup manifest not found at {}",
            manifest_path.display()
        )));
    }

    let manifest_raw = fs::read(&manifest_path)?;
    let manifest: BackupManifest = serde_json::from_slice(&manifest_raw)?;
    if manifest.format_version != BACKUP_FORMAT_VERSION {
        return Err(StorageError::CorruptRow(format!(
            "unsupported backup format_version {}",
            manifest.format_version
        )));
    }

    // Verify SQLite backup file hash and size
    let src_db = backup_dir.join(&manifest.db_filename);
    if !src_db.exists() {
        return Err(StorageError::CorruptRow(format!(
            "backup database missing at {}",
            src_db.display()
        )));
    }
    let (actual_db_hash, actual_db_bytes) = blake3_file(&src_db)?;
    if actual_db_hash != manifest.db_blake3_hex || actual_db_bytes != manifest.db_bytes {
        return Err(StorageError::CorruptRow(format!(
            "backup DB BLAKE3 mismatch: expected {} ({}B), got {} ({}B)",
            manifest.db_blake3_hex, manifest.db_bytes, actual_db_hash, actual_db_bytes
        )));
    }

    // Verify all CAS entries in manifest + reject unexpected tampered files
    let src_cas = backup_dir.join("cas");
    let mut expected_rel_paths = BTreeSet::new();
    for entry in &manifest.cas_entries {
        if entry.rel_path.contains("..") || Path::new(&entry.rel_path).is_absolute() {
            return Err(StorageError::CorruptRow(format!(
                "invalid relative CAS path in manifest: {}",
                entry.rel_path
            )));
        }
        let full = src_cas.join(&entry.rel_path);
        if !full.exists() {
            return Err(StorageError::CorruptRow(format!(
                "missing CAS blob in backup: {}",
                entry.rel_path
            )));
        }
        let (h, bytes) = blake3_file(&full)?;
        if h != entry.blake3_hex || bytes != entry.bytes {
            return Err(StorageError::CorruptRow(format!(
                "CAS blob {} BLAKE3 mismatch: expected {}, got {}",
                entry.rel_path, entry.blake3_hex, h
            )));
        }
        expected_rel_paths.insert(entry.rel_path.clone());
    }

    if src_cas.exists() {
        let mut actual_rel_paths = Vec::new();
        collect_rel_files(&src_cas, &src_cas, &mut actual_rel_paths)?;
        for rel in actual_rel_paths {
            if !expected_rel_paths.contains(&rel) {
                return Err(StorageError::CorruptRow(format!(
                    "unexpected unmanifested CAS file in backup: {rel}"
                )));
            }
        }
    }

    // Restore into isolated directory
    let _owned_temp: Option<tempfile::TempDir>;
    let target_dir: PathBuf = match restore_target {
        Some(dir) => {
            _owned_temp = None;
            fs::create_dir_all(dir)?;
            dir.to_path_buf()
        }
        None => {
            let td = tempfile::tempdir()?;
            let p = td.path().to_path_buf();
            _owned_temp = Some(td);
            p
        }
    };

    fs::copy(&src_db, target_dir.join(BACKUP_DB_FILENAME))?;
    let dst_cas = target_dir.join("cas");
    fs::create_dir_all(&dst_cas)?;
    for entry in &manifest.cas_entries {
        let src = src_cas.join(&entry.rel_path);
        let dst = dst_cas.join(&entry.rel_path);
        if let Some(parent) = dst.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::copy(&src, &dst)?;
    }

    // Open restored storage, run PRAGMA integrity_check, verify CAS decoding, hydrate kernel,
    // rebuild projections, and verify bit-identical projection hash.
    let restored = Storage::open(&target_dir)?;
    let sqlite_integrity = restored.verify_integrity()?;
    if sqlite_integrity.trim() != "ok" {
        return Err(StorageError::CorruptRow(format!(
            "restored SQLite integrity_check failed: {sqlite_integrity}"
        )));
    }

    // Verify every restored CAS blob decodes cleanly and passes content BLAKE3 check
    let mut cas_blobs_verified = 0usize;
    for entry in &manifest.cas_entries {
        if let Some(file_name) = Path::new(&entry.rel_path)
            .file_name()
            .and_then(|s| s.to_str())
        {
            if let Ok(hash) = CasHash::from_hex(file_name) {
                let _ = restored.cas().get(&hash)?;
                cas_blobs_verified += 1;
            }
        }
    }

    let mut kernel_state = KernelState::with_defaults(0);
    let events_replayed = restored.hydrate_kernel(&mut kernel_state)?;
    if events_replayed != manifest.event_count {
        return Err(StorageError::CorruptRow(format!(
            "event count mismatch after restore: manifest={}, replayed={events_replayed}",
            manifest.event_count
        )));
    }

    let _ = restored.rebuild_projections()?;
    let projection_hash_hex = restored.compute_projection_hash()?.to_hex();
    let projection_match = projection_hash_hex == manifest.projection_hash_hex;
    if !projection_match {
        return Err(StorageError::CorruptRow(format!(
            "projection hash mismatch after restore: manifest={}, restored={projection_hash_hex}",
            manifest.projection_hash_hex
        )));
    }

    let elapsed_ms = started.elapsed().as_millis() as u64;

    Ok(RestoreVerificationReport {
        backup_dir: backup_dir.display().to_string(),
        restored_dir: target_dir.display().to_string(),
        manifest_verified: true,
        db_blake3_verified: true,
        cas_blobs_verified,
        sqlite_integrity,
        events_replayed,
        projection_hash_hex,
        projection_match,
        kernel_hydrated: true,
        elapsed_ms,
    })
}

fn blake3_file(path: &Path) -> Result<(String, u64), StorageError> {
    let mut f = File::open(path)?;
    let mut hasher = blake3::Hasher::new();
    let mut buf = [0u8; 65_536];
    let mut total = 0u64;
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total += n as u64;
    }
    Ok((hasher.finalize().to_hex().to_string(), total))
}

fn copy_cas_tree(
    root: &Path,
    cur: &Path,
    dst_root: &Path,
    out: &mut Vec<BackupCasEntry>,
) -> Result<(), StorageError> {
    for entry in fs::read_dir(cur)? {
        let entry = entry?;
        let name = entry.file_name();
        if name == ".tmp" {
            continue;
        }
        let path = entry.path();
        let meta = entry.metadata()?;
        if meta.is_dir() {
            copy_cas_tree(root, &path, dst_root, out)?;
        } else if meta.is_file() {
            let rel = path
                .strip_prefix(root)
                .map_err(|e| StorageError::CorruptRow(e.to_string()))?;
            let rel_str = rel.to_string_lossy().replace('\\', "/");
            let dst = dst_root.join(rel);
            if let Some(parent) = dst.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::copy(&path, &dst)?;
            let (blake3_hex, bytes) = blake3_file(&dst)?;
            out.push(BackupCasEntry {
                rel_path: rel_str,
                blake3_hex,
                bytes,
            });
        }
    }
    Ok(())
}

fn collect_rel_files(root: &Path, cur: &Path, out: &mut Vec<String>) -> Result<(), StorageError> {
    for entry in fs::read_dir(cur)? {
        let entry = entry?;
        let name = entry.file_name();
        if name == ".tmp" {
            continue;
        }
        let path = entry.path();
        let meta = entry.metadata()?;
        if meta.is_dir() {
            collect_rel_files(root, &path, out)?;
        } else if meta.is_file() {
            let rel = path
                .strip_prefix(root)
                .map_err(|e| StorageError::CorruptRow(e.to_string()))?;
            out.push(rel.to_string_lossy().replace('\\', "/"));
        }
    }
    Ok(())
}
