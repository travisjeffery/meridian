PRAGMA foreign_keys = ON;

-- Migration 0009: Track thread title provenance so async Helium auto-titling never
-- overwrites a user-provided or user-manually-renamed title while staying 100% replay-deterministic.
ALTER TABLE threads ADD COLUMN title_source TEXT NOT NULL DEFAULT 'default'
    CHECK (title_source IN ('default', 'fallback_snippet', 'auto_helium', 'user'));
