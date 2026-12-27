PRAGMA foreign_keys = ON;

-- Media attachments for photos, inbound voice memos (STT), and outbound TTS audio clips.
-- Registered independently as schema_migrations version 7 (does not depend on version 6).
CREATE TABLE IF NOT EXISTS media_attachments (
    media_id          TEXT    PRIMARY KEY,
    thread_id         TEXT,
    message_id        TEXT,
    kind              TEXT    NOT NULL CHECK (kind IN ('image', 'audio_in', 'audio_out')),
    mime_type         TEXT    NOT NULL,
    byte_size         INTEGER NOT NULL,
    sha256            TEXT    NOT NULL,
    rel_path          TEXT    NOT NULL,
    transcript        TEXT,
    transcript_status TEXT,
    transcript_error  TEXT,
    cache_key         TEXT,
    duration_ms       INTEGER,
    created_at_ms     INTEGER NOT NULL
) STRICT;

CREATE INDEX IF NOT EXISTS idx_media_attachments_thread
    ON media_attachments(thread_id, created_at_ms ASC);
CREATE INDEX IF NOT EXISTS idx_media_attachments_message
    ON media_attachments(message_id, created_at_ms ASC);
CREATE INDEX IF NOT EXISTS idx_media_attachments_cache_key
    ON media_attachments(kind, cache_key) WHERE cache_key IS NOT NULL;

-- Link table enabling one media record (e.g., cached TTS audio_out) to associate with multiple messages.
CREATE TABLE IF NOT EXISTS message_media_links (
    message_id    TEXT    NOT NULL,
    media_id      TEXT    NOT NULL REFERENCES media_attachments(media_id) ON DELETE CASCADE,
    thread_id     TEXT    NOT NULL,
    position      INTEGER NOT NULL DEFAULT 0,
    created_at_ms INTEGER NOT NULL,
    PRIMARY KEY (message_id, media_id)
) STRICT;

CREATE INDEX IF NOT EXISTS idx_message_media_links_thread
    ON message_media_links(thread_id, created_at_ms ASC);
CREATE INDEX IF NOT EXISTS idx_message_media_links_media
    ON message_media_links(media_id);
