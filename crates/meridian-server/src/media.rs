use crate::{AppState, runtime};
use axum::Json;
use axum::Router;
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, FromRequest, Multipart, Path, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use futures_util::StreamExt;
use meridian_harness::process::kill_process_group_and_reap;
use meridian_storage::Storage;
use meridian_types::{
    MediaAttachmentDto, MediaAttachmentRecord, MediaConfig, MediaEngineMode, MediaId, MediaKind,
    MessageId, SecretScrubber, ThreadId, TimestampMs,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::path::{Path as StdPath, PathBuf};
use std::process::Stdio;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::process::Command;
use ulid::Ulid;

/// Safe environment variable allowlist forwarded to local ffmpeg/ffprobe/STT/TTS subprocesses.
/// Never forwards API keys, `MCP_MUX_TOKEN`, `AWS_*`, or other credentials.
const ALLOWED_MEDIA_ENV_VARS: &[&str] = &[
    "PATH",
    "HOME",
    "USER",
    "LOGNAME",
    "TERM",
    "LANG",
    "LC_ALL",
    "TMPDIR",
    "XDG_CONFIG_HOME",
    "XDG_DATA_HOME",
    "XDG_STATE_HOME",
    "XDG_CACHE_HOME",
    "XDG_RUNTIME_DIR",
    "SSL_CERT_FILE",
    "SSL_CERT_DIR",
    "HF_HOME",
    "HUGGINGFACE_HUB_CACHE",
];

const MAX_FFPROBE_TIMEOUT_SECS: u64 = 10;
const MAX_FFMPEG_TIMEOUT_SECS: u64 = 60;
const MAX_SUBPROCESS_OUTPUT_BYTES: usize = 512 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaFormat {
    Png,
    Jpeg,
    Webp,
    Gif,
    Webm,
    Mp4,
    Mpeg,
    Ogg,
    Wav,
}

impl MediaFormat {
    pub fn canonical_mime(self) -> &'static str {
        match self {
            Self::Png => "image/png",
            Self::Jpeg => "image/jpeg",
            Self::Webp => "image/webp",
            Self::Gif => "image/gif",
            Self::Webm => "audio/webm",
            Self::Mp4 => "audio/mp4",
            Self::Mpeg => "audio/mpeg",
            Self::Ogg => "audio/ogg",
            Self::Wav => "audio/wav",
        }
    }

    pub fn extension(self) -> &'static str {
        match self {
            Self::Png => "png",
            Self::Jpeg => "jpg",
            Self::Webp => "webp",
            Self::Gif => "gif",
            Self::Webm => "webm",
            Self::Mp4 => "m4a",
            Self::Mpeg => "mp3",
            Self::Ogg => "ogg",
            Self::Wav => "wav",
        }
    }

    pub fn is_image(self) -> bool {
        matches!(self, Self::Png | Self::Jpeg | Self::Webp | Self::Gif)
    }

    pub fn is_audio(self) -> bool {
        !self.is_image()
    }

    pub fn default_upload_kind(self) -> MediaKind {
        if self.is_image() {
            MediaKind::Image
        } else {
            MediaKind::AudioIn
        }
    }
}

/// Normalizes a MIME type (stripping parameters such as `;codecs=opus`) and validates it
/// against the strict allowlist. SVG and non-media types are unconditionally rejected.
pub fn parse_allowed_mime(raw: &str) -> Option<MediaFormat> {
    let base = raw.split(';').next()?.trim().to_ascii_lowercase();
    match base.as_str() {
        "image/png" => Some(MediaFormat::Png),
        "image/jpeg" => Some(MediaFormat::Jpeg),
        "image/webp" => Some(MediaFormat::Webp),
        "image/gif" => Some(MediaFormat::Gif),
        "audio/webm" => Some(MediaFormat::Webm),
        "audio/mp4" | "audio/m4a" | "audio/x-m4a" => Some(MediaFormat::Mp4),
        "audio/mpeg" => Some(MediaFormat::Mpeg),
        "audio/ogg" => Some(MediaFormat::Ogg),
        "audio/wav" | "audio/x-wav" => Some(MediaFormat::Wav),
        _ => None,
    }
}

/// Sniffs magic bytes to identify the true file container/format.
pub fn sniff_magic_bytes(data: &[u8]) -> Option<MediaFormat> {
    if data.len() >= 8 && &data[0..8] == b"\x89PNG\r\n\x1a\n" {
        return Some(MediaFormat::Png);
    }
    if data.len() >= 3 && data[0] == 0xFF && data[1] == 0xD8 && data[2] == 0xFF {
        return Some(MediaFormat::Jpeg);
    }
    if data.len() >= 6 && (&data[0..6] == b"GIF87a" || &data[0..6] == b"GIF89a") {
        return Some(MediaFormat::Gif);
    }
    if data.len() >= 12 && &data[0..4] == b"RIFF" && &data[8..12] == b"WEBP" {
        return Some(MediaFormat::Webp);
    }
    if data.len() >= 12 && &data[0..4] == b"RIFF" && &data[8..12] == b"WAVE" {
        return Some(MediaFormat::Wav);
    }
    if data.len() >= 4 && data[0..4] == [0x1A, 0x45, 0xDF, 0xA3] {
        return Some(MediaFormat::Webm);
    }
    if data.len() >= 8 && &data[4..8] == b"ftyp" {
        return Some(MediaFormat::Mp4);
    }
    if data.len() >= 4 && &data[0..4] == b"OggS" {
        return Some(MediaFormat::Ogg);
    }
    if data.len() >= 3 && &data[0..3] == b"ID3" {
        return Some(MediaFormat::Mpeg);
    }
    // Raw MPEG audio frame sync (11-bit sync, valid version != 01, valid layer != 00)
    if data.len() >= 2
        && data[0] == 0xFF
        && (data[1] & 0xE0) == 0xE0
        && (data[1] & 0x18) != 0x08
        && (data[1] & 0x06) != 0x00
    {
        return Some(MediaFormat::Mpeg);
    }
    None
}

#[derive(Debug, Error)]
pub enum MediaError {
    #[error("media support is disabled in configuration ([media] enabled = false)")]
    Disabled,
    #[error("empty upload body")]
    EmptyBody,
    #[error("invalid request: {0}")]
    BadRequest(String),
    #[error("unsupported media type: {0}")]
    UnsupportedMediaType(String),
    #[error("media payload exceeds maximum allowed size of {limit} bytes")]
    PayloadTooLarge { limit: usize },
    #[error("media not found: {0}")]
    NotFound(String),
    #[error("stt_unavailable: {0}")]
    SttUnavailable(String),
    #[error("tts_unavailable: {0}")]
    TtsUnavailable(String),
    #[error("transcription failed: {0}")]
    SttFailed(String),
    #[error("speech synthesis failed: {0}")]
    TtsFailed(String),
    #[error("storage error: {0}")]
    Storage(#[from] meridian_storage::StorageError),
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
}

impl MediaError {
    pub fn into_http_response(self) -> Response {
        match self {
            Self::Disabled => (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "media_disabled", "detail": self.to_string() })),
            )
                .into_response(),
            Self::EmptyBody => (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "empty_body", "detail": "upload body cannot be empty" })),
            )
                .into_response(),
            Self::BadRequest(msg) => (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": "bad_request", "detail": msg })),
            )
                .into_response(),
            Self::UnsupportedMediaType(msg) => (
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                Json(json!({ "error": "unsupported_media_type", "detail": msg })),
            )
                .into_response(),
            Self::PayloadTooLarge { limit } => (
                StatusCode::PAYLOAD_TOO_LARGE,
                Json(json!({
                    "error": "payload_too_large",
                    "detail": format!("media payload exceeds maximum allowed size of {limit} bytes"),
                    "max_bytes": limit,
                })),
            )
                .into_response(),
            Self::NotFound(msg) => (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": "not_found", "detail": msg })),
            )
                .into_response(),
            Self::SttUnavailable(detail) => (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "stt_unavailable", "detail": detail })),
            )
                .into_response(),
            Self::TtsUnavailable(detail) => (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({ "error": "tts_unavailable", "detail": detail })),
            )
                .into_response(),
            Self::SttFailed(detail) => (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "error": "stt_failed", "detail": detail })),
            )
                .into_response(),
            Self::TtsFailed(detail) => (
                StatusCode::BAD_GATEWAY,
                Json(json!({ "error": "tts_failed", "detail": detail })),
            )
                .into_response(),
            Self::Storage(e) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "storage_error", "detail": e.to_string() })),
            )
                .into_response(),
            Self::Io(e) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": "io_error", "detail": e.to_string() })),
            )
                .into_response(),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct EngineProbeStatus {
    pub mode: String,
    pub available: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub engine: Option<String>,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct MediaStatusResponse {
    pub enabled: bool,
    pub ffmpeg_available: bool,
    pub ffprobe_available: bool,
    pub max_image_bytes: usize,
    pub max_audio_bytes: usize,
    pub stt: EngineProbeStatus,
    pub tts: EngineProbeStatus,
}

#[derive(Debug, Clone)]
enum ResolvedSttEngine {
    Command(Vec<String>),
    Http {
        endpoint: String,
        model: String,
        api_key_env: Option<String>,
    },
    WhisperCli {
        bin: PathBuf,
        model_path: Option<PathBuf>,
    },
    Whisper {
        bin: PathBuf,
        model: String,
    },
    FasterWhisper {
        bin: PathBuf,
        model: String,
    },
}

impl ResolvedSttEngine {
    fn label(&self) -> &'static str {
        match self {
            Self::Command(_) => "command",
            Self::Http { .. } => "http",
            Self::WhisperCli { .. } => "whisper-cli",
            Self::Whisper { .. } => "whisper",
            Self::FasterWhisper { .. } => "faster-whisper",
        }
    }

    fn needs_wav_input(&self) -> bool {
        !matches!(self, Self::Http { .. })
    }
}

#[derive(Debug, Clone)]
enum ResolvedTtsEngine {
    Command(Vec<String>),
    Http {
        endpoint: String,
        model: String,
        api_key_env: Option<String>,
    },
    Piper {
        bin: PathBuf,
        model_path: PathBuf,
    },
    Espeak {
        bin: PathBuf,
    },
    Kokoro {
        bin: PathBuf,
    },
}

impl ResolvedTtsEngine {
    fn label(&self) -> &'static str {
        match self {
            Self::Command(_) => "command",
            Self::Http { .. } => "http",
            Self::Piper { .. } => "piper",
            Self::Espeak { .. } => "espeak-ng",
            Self::Kokoro { .. } => "kokoro",
        }
    }

    fn cache_fingerprint(&self) -> String {
        match self {
            Self::Command(argv) => format!("command:{}", argv.join("\x1f")),
            Self::Http {
                endpoint, model, ..
            } => format!("http:{endpoint}:{model}"),
            Self::Piper { bin, model_path } => {
                format!("piper:{}:{}", bin.display(), model_path.display())
            }
            Self::Espeak { bin } => format!("espeak:{}", bin.display()),
            Self::Kokoro { bin } => format!("kokoro:{}", bin.display()),
        }
    }
}

#[derive(Clone)]
pub struct MediaService {
    data_dir: PathBuf,
    config: MediaConfig,
    storage: Storage,
    scrubber: Arc<SecretScrubber>,
    http: reqwest::Client,
}

impl MediaService {
    pub fn new(
        data_dir: PathBuf,
        config: MediaConfig,
        storage: Storage,
        scrubber: Arc<SecretScrubber>,
    ) -> Self {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(
                config.stt.timeout_secs.max(config.tts.timeout_secs).max(30),
            ))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            data_dir,
            config,
            storage,
            scrubber,
            http,
        }
    }

    pub fn config(&self) -> &MediaConfig {
        &self.config
    }

    pub fn media_dir(&self) -> PathBuf {
        self.data_dir.join("media")
    }

    pub fn status(&self) -> MediaStatusResponse {
        let ffmpeg_available = resolve_executable(&self.config.ffmpeg_bin).is_some();
        let ffprobe_available = resolve_executable(&self.config.ffprobe_bin).is_some();

        let stt = match self.detect_stt_engine() {
            Ok(eng) => EngineProbeStatus {
                mode: self.config.stt.engine.to_string(),
                available: true,
                engine: Some(eng.label().to_string()),
                detail: format!("ready ({})", eng.label()),
            },
            Err(MediaError::SttUnavailable(detail)) => EngineProbeStatus {
                mode: self.config.stt.engine.to_string(),
                available: false,
                engine: None,
                detail,
            },
            Err(e) => EngineProbeStatus {
                mode: self.config.stt.engine.to_string(),
                available: false,
                engine: None,
                detail: e.to_string(),
            },
        };

        let tts = match self.detect_tts_engine() {
            Ok(eng) => EngineProbeStatus {
                mode: self.config.tts.engine.to_string(),
                available: true,
                engine: Some(eng.label().to_string()),
                detail: format!("ready ({})", eng.label()),
            },
            Err(MediaError::TtsUnavailable(detail)) => EngineProbeStatus {
                mode: self.config.tts.engine.to_string(),
                available: false,
                engine: None,
                detail,
            },
            Err(e) => EngineProbeStatus {
                mode: self.config.tts.engine.to_string(),
                available: false,
                engine: None,
                detail: e.to_string(),
            },
        };

        MediaStatusResponse {
            enabled: self.config.enabled,
            ffmpeg_available,
            ffprobe_available,
            max_image_bytes: self.config.max_image_bytes,
            max_audio_bytes: self.config.max_audio_bytes,
            stt,
            tts,
        }
    }

    /// Validates MIME type, magic bytes, emptiness, and byte size cap, then stores the file
    /// atomically under `<data_dir>/media/<media_id>.<ext>` and inserts a DB record.
    #[allow(clippy::too_many_arguments)]
    pub fn store_validated_media(
        &self,
        declared_mime: &str,
        bytes: &[u8],
        kind_override: Option<MediaKind>,
        thread_id: Option<ThreadId>,
        cache_key: Option<String>,
        duration_ms: Option<i64>,
        now_ms: TimestampMs,
    ) -> Result<MediaAttachmentRecord, MediaError> {
        if !self.config.enabled {
            return Err(MediaError::Disabled);
        }
        if bytes.is_empty() {
            return Err(MediaError::EmptyBody);
        }

        let format = parse_allowed_mime(declared_mime).ok_or_else(|| {
            MediaError::UnsupportedMediaType(format!(
                "MIME type '{declared_mime}' is not in the media allowlist"
            ))
        })?;

        let cap = if format.is_image() {
            self.config.max_image_bytes
        } else {
            self.config.max_audio_bytes
        };
        if bytes.len() > cap {
            return Err(MediaError::PayloadTooLarge { limit: cap });
        }

        let sniffed = sniff_magic_bytes(bytes).ok_or_else(|| {
            MediaError::UnsupportedMediaType(format!(
                "file magic bytes did not match any supported media signature (declared '{declared_mime}')"
            ))
        })?;
        if sniffed != format {
            return Err(MediaError::UnsupportedMediaType(format!(
                "magic-byte mismatch: declared '{}' ({}) but detected '{}'",
                declared_mime,
                format.canonical_mime(),
                sniffed.canonical_mime()
            )));
        }

        let kind = kind_override.unwrap_or_else(|| format.default_upload_kind());
        if kind.is_image() != format.is_image() {
            return Err(MediaError::UnsupportedMediaType(format!(
                "media kind '{}' incompatible with format '{}'",
                kind,
                format.canonical_mime()
            )));
        }

        let media_id = MediaId::new_random();
        let ext = format.extension();
        let rel_path = format!("media/{media_id}.{ext}");
        let sha256 = hex::encode(Sha256::digest(bytes));

        let dir = self.media_dir();
        std::fs::create_dir_all(&dir)?;
        let final_path = dir.join(format!("{media_id}.{ext}"));
        let tmp_path = dir.join(format!(".{media_id}.{ext}.tmp"));
        std::fs::write(&tmp_path, bytes)?;
        std::fs::rename(&tmp_path, &final_path)?;

        let rec = MediaAttachmentRecord {
            media_id,
            thread_id,
            message_id: None,
            kind,
            mime_type: format.canonical_mime().to_string(),
            byte_size: bytes.len() as u64,
            sha256,
            rel_path,
            transcript: None,
            transcript_status: None,
            transcript_error: None,
            cache_key,
            duration_ms,
            created_at_ms: now_ms,
        };
        self.storage.insert_media_attachment(&rec)?;
        Ok(rec)
    }

    /// Resolves and verifies that a stored media record points strictly inside `<data_dir>/media`
    /// with a server-generated `<media_id>.<ext>` path (rejects path traversal).
    pub fn resolve_verified_path(
        &self,
        rec: &MediaAttachmentRecord,
    ) -> Result<PathBuf, MediaError> {
        let Some(file_name) = rec.rel_path.strip_prefix("media/") else {
            return Err(MediaError::BadRequest("invalid stored media path".into()));
        };
        if file_name.is_empty()
            || file_name.contains('/')
            || file_name.contains('\\')
            || file_name.contains("..")
            || !file_name.starts_with(&format!("{}.", rec.media_id))
        {
            return Err(MediaError::BadRequest(
                "stored media path failed safety verification".into(),
            ));
        }

        let media_root = self.media_dir();
        let candidate = media_root.join(file_name);
        if !candidate.is_file() {
            return Err(MediaError::NotFound(format!(
                "media file missing for {}",
                rec.media_id
            )));
        }
        let canon_root = std::fs::canonicalize(&media_root)?;
        let canon_file = std::fs::canonicalize(&candidate)?;
        if !canon_file.starts_with(&canon_root) {
            return Err(MediaError::BadRequest(
                "media path escapes media directory".into(),
            ));
        }
        Ok(canon_file)
    }

    fn detect_stt_engine(&self) -> Result<ResolvedSttEngine, MediaError> {
        let cfg = &self.config.stt;
        match cfg.engine {
            MediaEngineMode::Disabled => Err(MediaError::SttUnavailable(
                "STT is disabled in configuration ([media.stt] engine = \"disabled\")".into(),
            )),
            MediaEngineMode::Command => {
                if cfg.command.is_empty() {
                    return Err(MediaError::SttUnavailable(
                        "no STT command configured in [media.stt].command".into(),
                    ));
                }
                if resolve_executable(&cfg.command[0]).is_none() {
                    return Err(MediaError::SttUnavailable(format!(
                        "configured STT command '{}' was not found or is not executable",
                        cfg.command[0]
                    )));
                }
                Ok(ResolvedSttEngine::Command(cfg.command.clone()))
            }
            MediaEngineMode::Http => {
                let endpoint = cfg
                    .endpoint
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        MediaError::SttUnavailable(
                            "no STT HTTP endpoint configured in [media.stt].endpoint".into(),
                        )
                    })?;
                Ok(ResolvedSttEngine::Http {
                    endpoint: endpoint.to_string(),
                    model: cfg.model.clone(),
                    api_key_env: cfg.api_key_env.clone(),
                })
            }
            MediaEngineMode::Auto => {
                if !cfg.command.is_empty() {
                    if resolve_executable(&cfg.command[0]).is_some() {
                        return Ok(ResolvedSttEngine::Command(cfg.command.clone()));
                    }
                    return Err(MediaError::SttUnavailable(format!(
                        "configured STT command '{}' was not found or is not executable",
                        cfg.command[0]
                    )));
                }
                if let Some(endpoint) = cfg
                    .endpoint
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    return Ok(ResolvedSttEngine::Http {
                        endpoint: endpoint.to_string(),
                        model: cfg.model.clone(),
                        api_key_env: cfg.api_key_env.clone(),
                    });
                }
                if let Some(bin) = resolve_executable(&cfg.whisper_cli_bin) {
                    return Ok(ResolvedSttEngine::WhisperCli {
                        bin,
                        model_path: cfg.whisper_model_path.clone(),
                    });
                }
                if let Some(bin) = resolve_executable(&cfg.whisper_bin) {
                    return Ok(ResolvedSttEngine::Whisper {
                        bin,
                        model: cfg.model.clone(),
                    });
                }
                if let Some(bin) = resolve_executable(&cfg.faster_whisper_bin) {
                    return Ok(ResolvedSttEngine::FasterWhisper {
                        bin,
                        model: cfg.model.clone(),
                    });
                }
                Err(MediaError::SttUnavailable(
                    "no STT engine configured; install whisper-cli, whisper, or faster-whisper, or set [media.stt] command/endpoint".into(),
                ))
            }
        }
    }

    fn detect_tts_engine(&self) -> Result<ResolvedTtsEngine, MediaError> {
        let cfg = &self.config.tts;
        match cfg.engine {
            MediaEngineMode::Disabled => Err(MediaError::TtsUnavailable(
                "TTS is disabled in configuration ([media.tts] engine = \"disabled\")".into(),
            )),
            MediaEngineMode::Command => {
                if cfg.command.is_empty() {
                    return Err(MediaError::TtsUnavailable(
                        "no TTS command configured in [media.tts].command".into(),
                    ));
                }
                if resolve_executable(&cfg.command[0]).is_none() {
                    return Err(MediaError::TtsUnavailable(format!(
                        "configured TTS command '{}' was not found or is not executable",
                        cfg.command[0]
                    )));
                }
                Ok(ResolvedTtsEngine::Command(cfg.command.clone()))
            }
            MediaEngineMode::Http => {
                let endpoint = cfg
                    .endpoint
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        MediaError::TtsUnavailable(
                            "no TTS HTTP endpoint configured in [media.tts].endpoint".into(),
                        )
                    })?;
                Ok(ResolvedTtsEngine::Http {
                    endpoint: endpoint.to_string(),
                    model: cfg.model.clone(),
                    api_key_env: cfg.api_key_env.clone(),
                })
            }
            MediaEngineMode::Auto => {
                if !cfg.command.is_empty() {
                    if resolve_executable(&cfg.command[0]).is_some() {
                        return Ok(ResolvedTtsEngine::Command(cfg.command.clone()));
                    }
                    return Err(MediaError::TtsUnavailable(format!(
                        "configured TTS command '{}' was not found or is not executable",
                        cfg.command[0]
                    )));
                }
                if let Some(endpoint) = cfg
                    .endpoint
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    return Ok(ResolvedTtsEngine::Http {
                        endpoint: endpoint.to_string(),
                        model: cfg.model.clone(),
                        api_key_env: cfg.api_key_env.clone(),
                    });
                }
                if let Some(bin) = resolve_executable(&cfg.piper_bin)
                    && let Some(ref model_path) = cfg.piper_model_path
                    && model_path.is_file()
                {
                    return Ok(ResolvedTtsEngine::Piper {
                        bin,
                        model_path: model_path.clone(),
                    });
                }
                if let Some(bin) =
                    resolve_executable(&cfg.espeak_bin).or_else(|| resolve_executable("espeak"))
                {
                    return Ok(ResolvedTtsEngine::Espeak { bin });
                }
                if let Some(bin) = resolve_executable(&cfg.kokoro_bin) {
                    return Ok(ResolvedTtsEngine::Kokoro { bin });
                }
                Err(MediaError::TtsUnavailable(
                    "no TTS engine configured; install piper (with [media.tts].piper_model_path), espeak-ng, or kokoro, or set [media.tts] command/endpoint".into(),
                ))
            }
        }
    }

    pub async fn probe_audio_duration_ms(&self, path: &StdPath) -> Option<i64> {
        // Fast pure-Rust WAV header check first
        if let Ok(head) = std::fs::read(path)
            && let Some(ms) = parse_wav_duration_ms(&head)
        {
            return Some(ms);
        }
        let ffprobe = resolve_executable(&self.config.ffprobe_bin)?;
        let out = run_isolated_subprocess(
            &ffprobe.to_string_lossy(),
            &[
                "-v".into(),
                "error".into(),
                "-show_entries".into(),
                "format=duration".into(),
                "-of".into(),
                "default=noprint_wrappers=1:nokey=1".into(),
                path.to_string_lossy().into_owned(),
            ],
            None,
            MAX_FFPROBE_TIMEOUT_SECS,
        )
        .await
        .ok()?;
        if !out.success {
            return None;
        }
        let secs = out.stdout.trim().parse::<f64>().ok()?;
        if secs.is_finite() && secs >= 0.0 {
            Some((secs * 1000.0).round() as i64)
        } else {
            None
        }
    }

    /// Transcribes a stored `audio_in` record using the configured/auto-detected STT engine.
    pub async fn transcribe_media(
        &self,
        rec: &MediaAttachmentRecord,
    ) -> Result<String, MediaError> {
        let engine = self.detect_stt_engine()?;
        let abs_path = self.resolve_verified_path(rec)?;
        let work_dir = tempfile::tempdir()?;

        let mut input_path = abs_path.clone();
        let format = parse_allowed_mime(&rec.mime_type).unwrap_or(MediaFormat::Wav);
        if engine.needs_wav_input()
            && format != MediaFormat::Wav
            && let Some(ffmpeg) = resolve_executable(&self.config.ffmpeg_bin)
        {
            let wav_path = work_dir.path().join("input_16k.wav");
            let conv = run_isolated_subprocess(
                &ffmpeg.to_string_lossy(),
                &[
                    "-nostdin".into(),
                    "-y".into(),
                    "-i".into(),
                    abs_path.to_string_lossy().into_owned(),
                    "-ar".into(),
                    "16000".into(),
                    "-ac".into(),
                    "1".into(),
                    "-c:a".into(),
                    "pcm_s16le".into(),
                    wav_path.to_string_lossy().into_owned(),
                ],
                None,
                MAX_FFMPEG_TIMEOUT_SECS,
            )
            .await
            .map_err(|e| MediaError::SttFailed(format!("ffmpeg conversion failed: {e}")))?;
            if conv.success && wav_path.is_file() {
                input_path = wav_path;
            } else {
                return Err(MediaError::SttFailed(format!(
                    "ffmpeg conversion to 16kHz mono WAV failed: {}",
                    self.scrubber.scrub(conv.stderr.trim())
                )));
            }
        }

        let timeout = self.config.stt.timeout_secs;
        let lang = self.config.stt.language.as_deref();

        match engine {
            ResolvedSttEngine::Http {
                endpoint,
                model,
                api_key_env,
            } => {
                let bytes = tokio::fs::read(&input_path).await?;
                let file_ext = if input_path == abs_path {
                    format.extension()
                } else {
                    "wav"
                };
                let file_mime = if input_path == abs_path {
                    format.canonical_mime()
                } else {
                    "audio/wav"
                };
                self.run_http_stt(
                    &endpoint,
                    &model,
                    api_key_env.as_deref(),
                    lang,
                    &bytes,
                    file_ext,
                    file_mime,
                    timeout,
                )
                .await
            }
            ResolvedSttEngine::Command(template) => {
                let out_dir = work_dir.path().join("out");
                std::fs::create_dir_all(&out_dir)?;
                let input_s = input_path.to_string_lossy().into_owned();
                let out_dir_s = out_dir.to_string_lossy().into_owned();
                let lang_s = lang.unwrap_or("auto");
                let bin = template[0].clone();
                let args: Vec<String> = template[1..]
                    .iter()
                    .map(|a| {
                        a.replace("{input}", &input_s)
                            .replace("{output_dir}", &out_dir_s)
                            .replace("{language}", lang_s)
                    })
                    .collect();
                let res = run_isolated_subprocess(&bin, &args, None, timeout)
                    .await
                    .map_err(|e| MediaError::SttFailed(self.scrubber.scrub(&e)))?;
                if !res.success {
                    return Err(MediaError::SttFailed(format!(
                        "STT command exited {:?}: {}",
                        res.exit_code,
                        self.scrubber.scrub(res.stderr.trim())
                    )));
                }
                let transcript = extract_cli_transcript(&out_dir, &res.stdout);
                Ok(self.scrubber.scrub(&transcript))
            }
            ResolvedSttEngine::WhisperCli { bin, model_path } => {
                let out_dir = work_dir.path().join("out");
                std::fs::create_dir_all(&out_dir)?;
                let out_prefix = out_dir.join("transcript");
                let mut args = Vec::new();
                if let Some(mp) = model_path {
                    args.push("-m".into());
                    args.push(mp.to_string_lossy().into_owned());
                }
                if let Some(l) = lang {
                    args.push("-l".into());
                    args.push(l.to_string());
                }
                args.push("-f".into());
                args.push(input_path.to_string_lossy().into_owned());
                args.push("-otxt".into());
                args.push("-of".into());
                args.push(out_prefix.to_string_lossy().into_owned());
                args.push("--no-timestamps".into());

                let res = run_isolated_subprocess(&bin.to_string_lossy(), &args, None, timeout)
                    .await
                    .map_err(|e| MediaError::SttFailed(self.scrubber.scrub(&e)))?;
                if !res.success {
                    return Err(MediaError::SttFailed(format!(
                        "whisper-cli exited {:?}: {}",
                        res.exit_code,
                        self.scrubber.scrub(res.stderr.trim())
                    )));
                }
                let transcript = extract_cli_transcript(&out_dir, &res.stdout);
                Ok(self.scrubber.scrub(&transcript))
            }
            ResolvedSttEngine::Whisper { bin, model }
            | ResolvedSttEngine::FasterWhisper { bin, model } => {
                let out_dir = work_dir.path().join("out");
                std::fs::create_dir_all(&out_dir)?;
                let mut args = vec![
                    input_path.to_string_lossy().into_owned(),
                    "--output_dir".into(),
                    out_dir.to_string_lossy().into_owned(),
                    "--output_format".into(),
                    "txt".into(),
                ];
                if !model.trim().is_empty() && model != "whisper-1" {
                    args.push("--model".into());
                    args.push(model);
                }
                if let Some(l) = lang {
                    args.push("--language".into());
                    args.push(l.to_string());
                }
                let res = run_isolated_subprocess(&bin.to_string_lossy(), &args, None, timeout)
                    .await
                    .map_err(|e| MediaError::SttFailed(self.scrubber.scrub(&e)))?;
                if !res.success {
                    return Err(MediaError::SttFailed(format!(
                        "STT CLI exited {:?}: {}",
                        res.exit_code,
                        self.scrubber.scrub(res.stderr.trim())
                    )));
                }
                let transcript = extract_cli_transcript(&out_dir, &res.stdout);
                Ok(self.scrubber.scrub(&transcript))
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_http_stt(
        &self,
        endpoint: &str,
        model: &str,
        api_key_env: Option<&str>,
        language: Option<&str>,
        audio_bytes: &[u8],
        ext: &str,
        mime: &str,
        timeout_secs: u64,
    ) -> Result<String, MediaError> {
        let url = format!("{}/audio/transcriptions", endpoint.trim_end_matches('/'));
        let boundary = format!("meridian-boundary-{}", Ulid::new());
        let mut body = Vec::with_capacity(audio_bytes.len() + 512);

        // file part
        body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
        body.extend_from_slice(
            format!(
                "Content-Disposition: form-data; name=\"file\"; filename=\"audio.{ext}\"\r\n\
                 Content-Type: {mime}\r\n\r\n"
            )
            .as_bytes(),
        );
        body.extend_from_slice(audio_bytes);
        body.extend_from_slice(b"\r\n");

        // model part
        body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
        body.extend_from_slice(b"Content-Disposition: form-data; name=\"model\"\r\n\r\n");
        body.extend_from_slice(model.as_bytes());
        body.extend_from_slice(b"\r\n");

        // optional language part
        if let Some(lang) = language {
            body.extend_from_slice(format!("--{boundary}\r\n").as_bytes());
            body.extend_from_slice(b"Content-Disposition: form-data; name=\"language\"\r\n\r\n");
            body.extend_from_slice(lang.as_bytes());
            body.extend_from_slice(b"\r\n");
        }
        body.extend_from_slice(format!("--{boundary}--\r\n").as_bytes());

        let mut req = self
            .http
            .post(&url)
            .timeout(Duration::from_secs(timeout_secs))
            .header(
                header::CONTENT_TYPE,
                format!("multipart/form-data; boundary={boundary}"),
            )
            .body(body);

        if let Some(env_name) = api_key_env
            && let Ok(key) = std::env::var(env_name)
            && !key.trim().is_empty()
        {
            req = req.bearer_auth(key.trim());
        }

        let resp = req
            .send()
            .await
            .map_err(|e| MediaError::SttFailed(self.scrubber.scrub(&e.to_string())))?;
        let status = resp.status();
        let text_body = resp
            .text()
            .await
            .map_err(|e| MediaError::SttFailed(self.scrubber.scrub(&e.to_string())))?;
        if !status.is_success() {
            return Err(MediaError::SttFailed(format!(
                "HTTP STT endpoint returned {}: {}",
                status.as_u16(),
                self.scrubber.scrub(text_body.trim())
            )));
        }

        if let Ok(val) = serde_json::from_str::<serde_json::Value>(&text_body)
            && let Some(t) = val.get("text").and_then(|v| v.as_str())
        {
            return Ok(self.scrubber.scrub(t.trim()));
        }
        Ok(self.scrubber.scrub(text_body.trim()))
    }

    /// Generates (or retrieves from cache) an `audio_out` clip for speakable text, optionally
    /// linking the clip to `message_id` / `thread_id`.
    pub async fn synthesize_tts(
        &self,
        raw_text: &str,
        voice_override: Option<&str>,
        message_link: Option<(ThreadId, MessageId)>,
        now_ms: TimestampMs,
    ) -> Result<(MediaAttachmentRecord, bool), MediaError> {
        if !self.config.enabled {
            return Err(MediaError::Disabled);
        }
        let speakable = markdown_to_speakable_text(raw_text, self.config.tts.max_text_chars);
        if speakable.is_empty() {
            return Err(MediaError::BadRequest(
                "no speakable text available for TTS".into(),
            ));
        }

        let engine = self.detect_tts_engine()?;
        let voice = voice_override
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(self.config.tts.voice.as_str())
            .to_string();
        let target_format = self.config.tts.format.trim().to_ascii_lowercase();

        let cache_key = compute_tts_cache_key(
            &engine.cache_fingerprint(),
            &voice,
            &target_format,
            &speakable,
        );

        // Reuse cached clip if present and still on disk
        if let Some(cached) = self.storage.find_cached_tts(&cache_key)?
            && self.resolve_verified_path(&cached).is_ok()
        {
            if let Some((tid, mid)) = message_link {
                let _ = self
                    .storage
                    .link_media_to_message(tid, mid, cached.media_id, now_ms);
            }
            return Ok((cached, true));
        }

        let work_dir = tempfile::tempdir()?;
        let timeout = self.config.tts.timeout_secs;
        let raw_audio = match &engine {
            ResolvedTtsEngine::Http {
                endpoint,
                model,
                api_key_env,
            } => {
                self.run_http_tts(
                    endpoint,
                    model,
                    api_key_env.as_deref(),
                    &voice,
                    &target_format,
                    &speakable,
                    timeout,
                )
                .await?
            }
            ResolvedTtsEngine::Command(template) => {
                let text_file = work_dir.path().join("tts_input.txt");
                let out_file = work_dir.path().join("tts_output.audio");
                tokio::fs::write(&text_file, speakable.as_bytes()).await?;
                let uses_text_file = template.iter().any(|a| a.contains("{text_file}"));
                let uses_output_file = template.iter().any(|a| a.contains("{output}"));
                let text_s = text_file.to_string_lossy().into_owned();
                let out_s = out_file.to_string_lossy().into_owned();
                let bin = template[0].clone();
                let args: Vec<String> = template[1..]
                    .iter()
                    .map(|a| {
                        a.replace("{text_file}", &text_s)
                            .replace("{output}", &out_s)
                            .replace("{voice}", &voice)
                    })
                    .collect();
                let stdin_bytes = if uses_text_file {
                    None
                } else {
                    Some(speakable.as_bytes())
                };
                let res = run_isolated_subprocess_raw(&bin, &args, stdin_bytes, timeout)
                    .await
                    .map_err(|e| MediaError::TtsFailed(self.scrubber.scrub(&e)))?;
                if !res.success {
                    return Err(MediaError::TtsFailed(format!(
                        "TTS command exited {:?}: {}",
                        res.exit_code,
                        self.scrubber.scrub(&String::from_utf8_lossy(&res.stderr))
                    )));
                }
                if uses_output_file && out_file.is_file() {
                    tokio::fs::read(&out_file).await?
                } else if !res.stdout.is_empty() {
                    res.stdout
                } else if out_file.is_file() {
                    tokio::fs::read(&out_file).await?
                } else {
                    return Err(MediaError::TtsFailed(
                        "TTS command succeeded but produced no audio output".into(),
                    ));
                }
            }
            ResolvedTtsEngine::Piper { bin, model_path } => {
                let out_file = work_dir.path().join("piper.wav");
                let args = vec![
                    "--model".into(),
                    model_path.to_string_lossy().into_owned(),
                    "--output_file".into(),
                    out_file.to_string_lossy().into_owned(),
                ];
                let res = run_isolated_subprocess_raw(
                    &bin.to_string_lossy(),
                    &args,
                    Some(speakable.as_bytes()),
                    timeout,
                )
                .await
                .map_err(|e| MediaError::TtsFailed(self.scrubber.scrub(&e)))?;
                if !res.success || !out_file.is_file() {
                    return Err(MediaError::TtsFailed(format!(
                        "piper exited {:?}: {}",
                        res.exit_code,
                        self.scrubber.scrub(&String::from_utf8_lossy(&res.stderr))
                    )));
                }
                tokio::fs::read(&out_file).await?
            }
            ResolvedTtsEngine::Espeak { bin } => {
                let text_file = work_dir.path().join("espeak_input.txt");
                let out_file = work_dir.path().join("espeak.wav");
                tokio::fs::write(&text_file, speakable.as_bytes()).await?;
                let mut args = Vec::new();
                if !voice.is_empty() && voice != "alloy" {
                    args.push("-v".into());
                    args.push(voice.clone());
                }
                args.push("-w".into());
                args.push(out_file.to_string_lossy().into_owned());
                args.push("-f".into());
                args.push(text_file.to_string_lossy().into_owned());
                let res = run_isolated_subprocess_raw(&bin.to_string_lossy(), &args, None, timeout)
                    .await
                    .map_err(|e| MediaError::TtsFailed(self.scrubber.scrub(&e)))?;
                if !res.success || !out_file.is_file() {
                    return Err(MediaError::TtsFailed(format!(
                        "espeak exited {:?}: {}",
                        res.exit_code,
                        self.scrubber.scrub(&String::from_utf8_lossy(&res.stderr))
                    )));
                }
                tokio::fs::read(&out_file).await?
            }
            ResolvedTtsEngine::Kokoro { bin } => {
                let text_file = work_dir.path().join("kokoro_input.txt");
                let out_file = work_dir.path().join("kokoro.wav");
                tokio::fs::write(&text_file, speakable.as_bytes()).await?;
                let mut args = Vec::new();
                if !voice.is_empty() && voice != "alloy" {
                    args.push("--voice".into());
                    args.push(voice.clone());
                }
                args.push("-i".into());
                args.push(text_file.to_string_lossy().into_owned());
                args.push("-o".into());
                args.push(out_file.to_string_lossy().into_owned());
                let res = run_isolated_subprocess_raw(&bin.to_string_lossy(), &args, None, timeout)
                    .await
                    .map_err(|e| MediaError::TtsFailed(self.scrubber.scrub(&e)))?;
                if !res.success || !out_file.is_file() {
                    return Err(MediaError::TtsFailed(format!(
                        "kokoro exited {:?}: {}",
                        res.exit_code,
                        self.scrubber.scrub(&String::from_utf8_lossy(&res.stderr))
                    )));
                }
                tokio::fs::read(&out_file).await?
            }
        };

        if raw_audio.is_empty() {
            return Err(MediaError::TtsFailed(
                "TTS engine returned empty audio".into(),
            ));
        }

        let detected_fmt = sniff_magic_bytes(&raw_audio)
            .filter(|f| f.is_audio())
            .ok_or_else(|| {
                MediaError::TtsFailed("TTS output did not match a valid audio signature".into())
            })?;

        // Transcode to Safari-safe MP3/M4A via ffmpeg when available and requested;
        // otherwise keep valid WAV/MP3/M4A directly.
        let (final_bytes, final_fmt) = self
            .maybe_transcode_safari_safe(&raw_audio, detected_fmt, &target_format, work_dir.path())
            .await;

        let thread_id = message_link.map(|(tid, _)| tid);
        let rec = self.store_validated_media(
            final_fmt.canonical_mime(),
            &final_bytes,
            Some(MediaKind::AudioOut),
            thread_id,
            Some(cache_key),
            None,
            now_ms,
        )?;

        let abs_path = self.resolve_verified_path(&rec)?;
        let duration_ms = self.probe_audio_duration_ms(&abs_path).await;
        let final_rec = if duration_ms.is_some() {
            self.storage
                .update_media_transcript(rec.media_id, None, "audio_out", None, duration_ms)?
                .unwrap_or(rec)
        } else {
            rec
        };

        if let Some((tid, mid)) = message_link {
            let _ = self
                .storage
                .link_media_to_message(tid, mid, final_rec.media_id, now_ms);
        }

        Ok((final_rec, false))
    }

    async fn maybe_transcode_safari_safe(
        &self,
        bytes: &[u8],
        detected: MediaFormat,
        preferred_format: &str,
        work_dir: &StdPath,
    ) -> (Vec<u8>, MediaFormat) {
        let want = match preferred_format {
            "mp3" => MediaFormat::Mpeg,
            "m4a" => MediaFormat::Mp4,
            "wav" => MediaFormat::Wav,
            _ => MediaFormat::Mpeg,
        };
        if detected == want {
            return (bytes.to_vec(), detected);
        }
        // Only transcode when ffmpeg is available and target is Safari-safe MP3 or M4A
        let Some(ffmpeg) = resolve_executable(&self.config.ffmpeg_bin) else {
            return (bytes.to_vec(), detected);
        };
        let in_path = work_dir.join(format!("tts_in.{}", detected.extension()));
        if tokio::fs::write(&in_path, bytes).await.is_err() {
            return (bytes.to_vec(), detected);
        }
        let out_path = work_dir.join(format!("tts_out.{}", want.extension()));
        let mut args = vec![
            "-nostdin".into(),
            "-y".into(),
            "-i".into(),
            in_path.to_string_lossy().into_owned(),
        ];
        match want {
            MediaFormat::Mpeg => {
                args.extend([
                    "-codec:a".into(),
                    "libmp3lame".into(),
                    "-q:a".into(),
                    "4".into(),
                ]);
            }
            MediaFormat::Mp4 => {
                args.extend([
                    "-codec:a".into(),
                    "aac".into(),
                    "-b:a".into(),
                    "128k".into(),
                    "-movflags".into(),
                    "+faststart".into(),
                ]);
            }
            MediaFormat::Wav => {
                args.extend(["-c:a".into(), "pcm_s16le".into()]);
            }
            _ => return (bytes.to_vec(), detected),
        }
        args.push(out_path.to_string_lossy().into_owned());

        if let Ok(res) = run_isolated_subprocess(
            &ffmpeg.to_string_lossy(),
            &args,
            None,
            MAX_FFMPEG_TIMEOUT_SECS,
        )
        .await
            && res.success
            && let Ok(converted) = tokio::fs::read(&out_path).await
            && sniff_magic_bytes(&converted) == Some(want)
        {
            return (converted, want);
        }
        (bytes.to_vec(), detected)
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_http_tts(
        &self,
        endpoint: &str,
        model: &str,
        api_key_env: Option<&str>,
        voice: &str,
        response_format: &str,
        text: &str,
        timeout_secs: u64,
    ) -> Result<Vec<u8>, MediaError> {
        let url = format!("{}/audio/speech", endpoint.trim_end_matches('/'));
        let payload = json!({
            "model": model,
            "input": text,
            "voice": voice,
            "response_format": response_format,
        });
        let mut req = self
            .http
            .post(&url)
            .timeout(Duration::from_secs(timeout_secs))
            .json(&payload);

        if let Some(env_name) = api_key_env
            && let Ok(key) = std::env::var(env_name)
            && !key.trim().is_empty()
        {
            req = req.bearer_auth(key.trim());
        }

        let resp = req
            .send()
            .await
            .map_err(|e| MediaError::TtsFailed(self.scrubber.scrub(&e.to_string())))?;
        let status = resp.status();
        if !status.is_success() {
            let err_txt = resp.text().await.unwrap_or_default();
            return Err(MediaError::TtsFailed(format!(
                "HTTP TTS endpoint returned {}: {}",
                status.as_u16(),
                self.scrubber.scrub(err_txt.trim())
            )));
        }

        let cap = self.config.max_audio_bytes;
        let mut out = Vec::new();
        let mut stream = resp.bytes_stream();
        while let Some(chunk_res) = stream.next().await {
            let chunk = chunk_res
                .map_err(|e| MediaError::TtsFailed(self.scrubber.scrub(&e.to_string())))?;
            if out.len().saturating_add(chunk.len()) > cap {
                return Err(MediaError::PayloadTooLarge { limit: cap });
            }
            out.extend_from_slice(&chunk);
        }
        Ok(out)
    }
}

// =============================================================================
// HTTP Routes (`/api/v1/media/*`)
// =============================================================================

pub fn attach_media_routes(api: Router<AppState>, cfg: &MediaConfig) -> Router<AppState> {
    let upload_body_limit = cfg
        .max_image_bytes
        .max(cfg.max_audio_bytes)
        .saturating_add(1024 * 1024);

    let upload_routes = Router::new()
        .route("/media/upload", post(post_media_upload))
        .route("/media/voice", post(post_media_voice))
        .layer(DefaultBodyLimit::max(upload_body_limit));

    api.merge(upload_routes)
        .route("/media/status", get(get_media_status))
        .route("/media/tts", post(post_media_tts))
        .route("/media/{id}", get(get_media_content))
        .route("/media/{id}/transcribe", post(post_media_transcribe))
}

#[derive(Deserialize, Default)]
struct UploadQuery {
    #[serde(default)]
    thread_id: Option<String>,
    #[serde(default)]
    duration_ms: Option<i64>,
}

struct ExtractedUpload {
    declared_mime: String,
    bytes: Vec<u8>,
    thread_id: Option<ThreadId>,
    duration_ms: Option<i64>,
}

async fn extract_upload_payload(
    state: &AppState,
    req: Request,
    audio_only: bool,
) -> Result<ExtractedUpload, MediaError> {
    let media_cfg = &state.runtime.config().media;
    if !media_cfg.enabled {
        return Err(MediaError::Disabled);
    }

    let query: UploadQuery = req
        .uri()
        .query()
        .and_then(serde_urlencoded_parse)
        .unwrap_or_default();

    let content_type = req
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();

    let max_cap = if audio_only {
        media_cfg.max_audio_bytes
    } else {
        media_cfg.max_image_bytes.max(media_cfg.max_audio_bytes)
    };

    if content_type
        .to_ascii_lowercase()
        .starts_with("multipart/form-data")
    {
        let mut mp = Multipart::from_request(req, state)
            .await
            .map_err(|e| MediaError::BadRequest(format!("invalid multipart body: {e}")))?;

        let mut file_bytes: Option<Vec<u8>> = None;
        let mut file_mime: Option<String> = None;
        let mut field_thread_id = query.thread_id;
        let mut field_duration_ms = query.duration_ms;

        while let Some(mut field) = mp
            .next_field()
            .await
            .map_err(|e| MediaError::BadRequest(format!("multipart parse error: {e}")))?
        {
            let name = field.name().unwrap_or("").to_string();
            match name.as_str() {
                "file" => {
                    let ct = field.content_type().unwrap_or("").trim().to_string();
                    let fmt = parse_allowed_mime(&ct).ok_or_else(|| {
                        MediaError::UnsupportedMediaType(format!("MIME type '{ct}' is not allowed"))
                    })?;
                    if audio_only && !fmt.is_audio() {
                        return Err(MediaError::UnsupportedMediaType(format!(
                            "voice endpoint requires an audio MIME type, got '{ct}'"
                        )));
                    }
                    let exact_cap = if fmt.is_image() {
                        media_cfg.max_image_bytes
                    } else {
                        media_cfg.max_audio_bytes
                    };
                    let mut buf = Vec::new();
                    while let Some(chunk) = field.chunk().await.map_err(|e| {
                        MediaError::BadRequest(format!("multipart chunk error: {e}"))
                    })? {
                        if buf.len().saturating_add(chunk.len()) > exact_cap {
                            return Err(MediaError::PayloadTooLarge { limit: exact_cap });
                        }
                        buf.extend_from_slice(&chunk);
                    }
                    file_mime = Some(ct);
                    file_bytes = Some(buf);
                }
                "thread_id" => {
                    if let Ok(txt) = field.text().await {
                        let trimmed = txt.trim().to_string();
                        if !trimmed.is_empty() {
                            field_thread_id = Some(trimmed);
                        }
                    }
                }
                "duration_ms" => {
                    if let Ok(txt) = field.text().await
                        && let Ok(ms) = txt.trim().parse::<i64>()
                        && (0..=3_600_000).contains(&ms)
                    {
                        field_duration_ms = Some(ms);
                    }
                }
                _ => {
                    // Drain unknown small fields safely
                    let _ = field.bytes().await;
                }
            }
        }

        let bytes = file_bytes.ok_or_else(|| {
            MediaError::BadRequest("multipart upload requires a 'file' field".into())
        })?;
        let declared_mime = file_mime.unwrap_or_default();
        let thread_id = parse_optional_thread_id(field_thread_id.as_deref())?;

        Ok(ExtractedUpload {
            declared_mime,
            bytes,
            thread_id,
            duration_ms: field_duration_ms,
        })
    } else {
        let fmt = parse_allowed_mime(&content_type).ok_or_else(|| {
            MediaError::UnsupportedMediaType(format!(
                "Content-Type '{content_type}' is not in the media allowlist"
            ))
        })?;
        if audio_only && !fmt.is_audio() {
            return Err(MediaError::UnsupportedMediaType(format!(
                "voice endpoint requires an audio Content-Type, got '{content_type}'"
            )));
        }
        let exact_cap = if fmt.is_image() {
            media_cfg.max_image_bytes
        } else {
            media_cfg.max_audio_bytes
        }
        .min(max_cap);

        if let Some(cl) = req
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.trim().parse::<usize>().ok())
            && cl > exact_cap
        {
            return Err(MediaError::PayloadTooLarge { limit: exact_cap });
        }

        let thread_id = parse_optional_thread_id(query.thread_id.as_deref())?;
        let mut buf = Vec::new();
        let mut stream = req.into_body().into_data_stream();
        while let Some(chunk_res) = stream.next().await {
            let chunk =
                chunk_res.map_err(|e| MediaError::BadRequest(format!("body read error: {e}")))?;
            if buf.len().saturating_add(chunk.len()) > exact_cap {
                return Err(MediaError::PayloadTooLarge { limit: exact_cap });
            }
            buf.extend_from_slice(&chunk);
        }

        Ok(ExtractedUpload {
            declared_mime: content_type,
            bytes: buf,
            thread_id,
            duration_ms: query
                .duration_ms
                .filter(|&ms| (0..=3_600_000).contains(&ms)),
        })
    }
}

fn parse_optional_thread_id(raw: Option<&str>) -> Result<Option<ThreadId>, MediaError> {
    match raw.map(str::trim).filter(|s| !s.is_empty()) {
        Some(s) => ThreadId::from_str(s)
            .map(Some)
            .map_err(|_| MediaError::BadRequest(format!("invalid thread_id '{s}'"))),
        None => Ok(None),
    }
}

fn serde_urlencoded_parse(query: &str) -> Option<UploadQuery> {
    let mut out = UploadQuery::default();
    for pair in query.split('&') {
        if pair.is_empty() {
            continue;
        }
        let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
        let val = percent_decode(v);
        match k {
            "thread_id" if !val.is_empty() => out.thread_id = Some(val),
            "duration_ms" => {
                if let Ok(ms) = val.parse::<i64>() {
                    out.duration_ms = Some(ms);
                }
            }
            _ => {}
        }
    }
    Some(out)
}

fn percent_decode(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex_nibble(bytes[i + 1]), hex_nibble(bytes[i + 2])) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        } else if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

async fn get_media_status(State(state): State<AppState>) -> impl IntoResponse {
    (StatusCode::OK, Json(state.runtime.media().status()))
}

async fn post_media_upload(State(state): State<AppState>, req: Request) -> Response {
    let extracted = match extract_upload_payload(&state, req, false).await {
        Ok(e) => e,
        Err(err) => return err.into_http_response(),
    };

    match state.runtime.media().store_validated_media(
        &extracted.declared_mime,
        &extracted.bytes,
        None,
        extracted.thread_id,
        None,
        extracted.duration_ms,
        runtime::now_ms(),
    ) {
        Ok(rec) => {
            let dto: MediaAttachmentDto = rec.to_api_dto();
            (StatusCode::CREATED, Json(dto)).into_response()
        }
        Err(err) => err.into_http_response(),
    }
}

async fn post_media_voice(State(state): State<AppState>, req: Request) -> Response {
    let extracted = match extract_upload_payload(&state, req, true).await {
        Ok(e) => e,
        Err(err) => return err.into_http_response(),
    };

    let media = state.runtime.media();
    let rec = match media.store_validated_media(
        &extracted.declared_mime,
        &extracted.bytes,
        Some(MediaKind::AudioIn),
        extracted.thread_id,
        None,
        extracted.duration_ms,
        runtime::now_ms(),
    ) {
        Ok(r) => r,
        Err(err) => return err.into_http_response(),
    };

    // Probe duration if ffprobe/WAV header gives a precise value
    let probed_duration = if let Ok(abs_path) = media.resolve_verified_path(&rec) {
        media.probe_audio_duration_ms(&abs_path).await
    } else {
        None
    };
    let final_duration = probed_duration.or(extracted.duration_ms);

    // Run STT, degrading gracefully while preserving the stored playable clip
    match media.transcribe_media(&rec).await {
        Ok(transcript) => {
            let clean = transcript.trim().to_string();
            let updated = state
                .runtime
                .storage()
                .update_media_transcript(rec.media_id, Some(&clean), "ok", None, final_duration)
                .ok()
                .flatten()
                .unwrap_or(rec);
            (
                StatusCode::CREATED,
                Json(json!({
                    "media_id": updated.media_id,
                    "kind": updated.kind,
                    "mime_type": updated.mime_type,
                    "url": updated.url(),
                    "byte_size": updated.byte_size,
                    "duration_ms": updated.duration_ms,
                    "transcript": updated.transcript,
                    "transcript_status": "ok",
                })),
            )
                .into_response()
        }
        Err(MediaError::SttUnavailable(detail)) => {
            let updated = state
                .runtime
                .storage()
                .update_media_transcript(
                    rec.media_id,
                    None,
                    "unavailable",
                    Some(&detail),
                    final_duration,
                )
                .ok()
                .flatten()
                .unwrap_or(rec);
            (
                StatusCode::CREATED,
                Json(json!({
                    "media_id": updated.media_id,
                    "kind": updated.kind,
                    "mime_type": updated.mime_type,
                    "url": updated.url(),
                    "byte_size": updated.byte_size,
                    "duration_ms": updated.duration_ms,
                    "transcript": null,
                    "transcript_status": "unavailable",
                    "transcript_error": detail,
                    "error": "stt_unavailable",
                    "detail": detail,
                })),
            )
                .into_response()
        }
        Err(err) => {
            let detail = err.to_string();
            let updated = state
                .runtime
                .storage()
                .update_media_transcript(
                    rec.media_id,
                    None,
                    "failed",
                    Some(&detail),
                    final_duration,
                )
                .ok()
                .flatten()
                .unwrap_or(rec);
            (
                StatusCode::CREATED,
                Json(json!({
                    "media_id": updated.media_id,
                    "kind": updated.kind,
                    "mime_type": updated.mime_type,
                    "url": updated.url(),
                    "byte_size": updated.byte_size,
                    "duration_ms": updated.duration_ms,
                    "transcript": null,
                    "transcript_status": "failed",
                    "transcript_error": detail,
                    "error": "stt_failed",
                    "detail": detail,
                })),
            )
                .into_response()
        }
    }
}

async fn post_media_transcribe(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    let Ok(media_id) = MediaId::from_str(&id) else {
        return MediaError::BadRequest("invalid media_id".into()).into_http_response();
    };
    let rec = match state.runtime.storage().get_media_attachment(media_id) {
        Ok(Some(r)) => r,
        Ok(None) => return MediaError::NotFound("media not found".into()).into_http_response(),
        Err(e) => return MediaError::Storage(e).into_http_response(),
    };
    if !rec.kind.is_audio() {
        return MediaError::BadRequest("only audio media can be transcribed".into())
            .into_http_response();
    }

    match state.runtime.media().transcribe_media(&rec).await {
        Ok(transcript) => {
            let updated = state
                .runtime
                .storage()
                .update_media_transcript(rec.media_id, Some(&transcript), "ok", None, None)
                .ok()
                .flatten()
                .unwrap_or(rec);
            (StatusCode::OK, Json(updated.to_api_dto())).into_response()
        }
        Err(err) => err.into_http_response(),
    }
}

#[derive(Deserialize)]
struct TtsPostReq {
    #[serde(default)]
    message_id: Option<String>,
    #[serde(default)]
    text: Option<String>,
    #[serde(default)]
    voice: Option<String>,
}

async fn post_media_tts(State(state): State<AppState>, Json(req): Json<TtsPostReq>) -> Response {
    let mut message_link: Option<(ThreadId, MessageId)> = None;
    let resolved_text = if let Some(ref mid_s) = req.message_id {
        let Ok(mid) = MessageId::from_str(mid_s.trim()) else {
            return MediaError::BadRequest("invalid message_id".into()).into_http_response();
        };
        let msg = match state.runtime.storage().get_message(mid) {
            Ok(Some(m)) => m,
            Ok(None) => {
                return MediaError::NotFound(format!("message '{mid}' not found"))
                    .into_http_response();
            }
            Err(e) => return MediaError::Storage(e).into_http_response(),
        };
        message_link = Some((msg.thread_id, msg.message_id));
        req.text
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(msg.content_text.as_str())
            .to_string()
    } else if let Some(txt) = req.text {
        txt
    } else {
        return MediaError::BadRequest("provide either 'message_id' or 'text'".into())
            .into_http_response();
    };

    match state
        .runtime
        .media()
        .synthesize_tts(
            &resolved_text,
            req.voice.as_deref(),
            message_link,
            runtime::now_ms(),
        )
        .await
    {
        Ok((rec, cached)) => {
            let status = if cached {
                StatusCode::OK
            } else {
                StatusCode::CREATED
            };
            (
                status,
                Json(json!({
                    "media_id": rec.media_id,
                    "kind": rec.kind,
                    "mime_type": rec.mime_type,
                    "url": rec.url(),
                    "byte_size": rec.byte_size,
                    "duration_ms": rec.duration_ms,
                    "created_at_ms": rec.created_at_ms,
                    "cached": cached,
                })),
            )
                .into_response()
        }
        Err(err) => err.into_http_response(),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ParsedRange {
    Full,
    Partial { start: u64, end: u64 },
    Unsatisfiable,
}

fn parse_single_byte_range(raw: Option<&str>, total_len: u64) -> ParsedRange {
    let Some(header_val) = raw else {
        return ParsedRange::Full;
    };
    let trimmed = header_val.trim();
    let Some(spec) = trimmed
        .strip_prefix("bytes=")
        .or_else(|| trimmed.strip_prefix("BYTES="))
    else {
        return ParsedRange::Full;
    };
    let spec = spec.trim();
    if spec.is_empty() || spec.contains(',') {
        return ParsedRange::Unsatisfiable;
    }
    if total_len == 0 {
        return ParsedRange::Unsatisfiable;
    }
    let Some((start_s, end_s)) = spec.split_once('-') else {
        return ParsedRange::Unsatisfiable;
    };
    let start_s = start_s.trim();
    let end_s = end_s.trim();

    if start_s.is_empty() {
        // Suffix byte range: bytes=-N
        let Ok(suffix) = end_s.parse::<u64>() else {
            return ParsedRange::Unsatisfiable;
        };
        if suffix == 0 {
            return ParsedRange::Unsatisfiable;
        }
        let start = total_len.saturating_sub(suffix);
        return ParsedRange::Partial {
            start,
            end: total_len - 1,
        };
    }

    let Ok(start) = start_s.parse::<u64>() else {
        return ParsedRange::Unsatisfiable;
    };
    if start >= total_len {
        return ParsedRange::Unsatisfiable;
    }

    if end_s.is_empty() {
        return ParsedRange::Partial {
            start,
            end: total_len - 1,
        };
    }

    let Ok(raw_end) = end_s.parse::<u64>() else {
        return ParsedRange::Unsatisfiable;
    };
    if raw_end < start {
        return ParsedRange::Unsatisfiable;
    }
    let end = raw_end.min(total_len - 1);
    ParsedRange::Partial { start, end }
}

async fn get_media_content(
    State(state): State<AppState>,
    Path(id): Path<String>,
    req_headers: HeaderMap,
) -> Response {
    let Ok(media_id) = MediaId::from_str(&id) else {
        return MediaError::BadRequest("invalid media_id".into()).into_http_response();
    };
    let rec = match state.runtime.storage().get_media_attachment(media_id) {
        Ok(Some(r)) => r,
        Ok(None) => return MediaError::NotFound("media not found".into()).into_http_response(),
        Err(e) => return MediaError::Storage(e).into_http_response(),
    };

    // Never serve SVG or any MIME outside the strict allowlist
    let Some(format) = parse_allowed_mime(&rec.mime_type) else {
        return MediaError::UnsupportedMediaType("stored media type not allowed".into())
            .into_http_response();
    };

    let abs_path = match state.runtime.media().resolve_verified_path(&rec) {
        Ok(p) => p,
        Err(e) => return e.into_http_response(),
    };

    let meta = match tokio::fs::metadata(&abs_path).await {
        Ok(m) => m,
        Err(e) => return MediaError::Io(e).into_http_response(),
    };
    let total_len = meta.len();

    let range_hdr = req_headers.get(header::RANGE).and_then(|v| v.to_str().ok());
    let parsed = parse_single_byte_range(range_hdr, total_len);

    let mut headers = HeaderMap::new();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(format.canonical_mime()),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, max-age=86400"),
    );
    headers.insert(
        header::CONTENT_DISPOSITION,
        HeaderValue::from_static("inline"),
    );
    headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));

    match parsed {
        ParsedRange::Unsatisfiable => {
            if let Ok(hv) = HeaderValue::from_str(&format!("bytes */{total_len}")) {
                headers.insert(header::CONTENT_RANGE, hv);
            }
            (StatusCode::RANGE_NOT_SATISFIABLE, headers, Body::empty()).into_response()
        }
        ParsedRange::Partial { start, end } => {
            let slice_len = end - start + 1;
            let mut file = match tokio::fs::File::open(&abs_path).await {
                Ok(f) => f,
                Err(e) => return MediaError::Io(e).into_http_response(),
            };
            if let Err(e) = file.seek(std::io::SeekFrom::Start(start)).await {
                return MediaError::Io(e).into_http_response();
            }
            let mut buf = vec![0u8; slice_len as usize];
            if let Err(e) = file.read_exact(&mut buf).await {
                return MediaError::Io(e).into_http_response();
            }
            if let Ok(hv) = HeaderValue::from_str(&format!("bytes {start}-{end}/{total_len}")) {
                headers.insert(header::CONTENT_RANGE, hv);
            }
            if let Ok(hv) = HeaderValue::from_str(&slice_len.to_string()) {
                headers.insert(header::CONTENT_LENGTH, hv);
            }
            (StatusCode::PARTIAL_CONTENT, headers, Body::from(buf)).into_response()
        }
        ParsedRange::Full => {
            let bytes = match tokio::fs::read(&abs_path).await {
                Ok(b) => b,
                Err(e) => return MediaError::Io(e).into_http_response(),
            };
            if let Ok(hv) = HeaderValue::from_str(&bytes.len().to_string()) {
                headers.insert(header::CONTENT_LENGTH, hv);
            }
            (StatusCode::OK, headers, Body::from(bytes)).into_response()
        }
    }
}

// =============================================================================
// Markdown-to-Speakable Text, Cache Keys, Executable & Subprocess Helpers
// =============================================================================

/// Converts Markdown into concise, speakable plain text for TTS synthesis.
/// Replaces fenced code blocks with `"code block"`, unwraps links `[label](url)` -> `label`,
/// strips inline formatting and HTML tags, collapses whitespace, and caps length on a UTF-8 boundary.
pub fn markdown_to_speakable_text(raw: &str, max_chars: usize) -> String {
    let mut out = String::with_capacity(raw.len().min(max_chars));
    let mut in_fence = false;
    let mut fence_marker: Option<char> = None;

    for line in raw.lines() {
        let trimmed = line.trim();
        if !in_fence && (trimmed.starts_with("```") || trimmed.starts_with("~~~")) {
            in_fence = true;
            fence_marker = trimmed.chars().next();
            if !out.ends_with(' ') && !out.is_empty() {
                out.push(' ');
            }
            out.push_str("Code block. ");
            continue;
        }
        if in_fence {
            if let Some(m) = fence_marker
                && trimmed.starts_with(&m.to_string().repeat(3))
            {
                in_fence = false;
                fence_marker = None;
            }
            continue;
        }
        if trimmed.is_empty() {
            if !out.ends_with(' ') && !out.is_empty() {
                out.push(' ');
            }
            continue;
        }
        // Skip markdown horizontal rules and table separator lines
        if trimmed
            .chars()
            .all(|c| matches!(c, '-' | '_' | '*' | '|' | ':' | ' '))
            && trimmed.len() >= 3
        {
            continue;
        }

        // Strip heading markers, blockquote markers, and list bullets
        let mut clean = trimmed.trim_start_matches(['#', '>', ' ']);
        if let Some(rest) = clean
            .strip_prefix("- ")
            .or_else(|| clean.strip_prefix("* "))
            .or_else(|| clean.strip_prefix("+ "))
        {
            clean = rest;
        } else if let Some(dot_pos) = clean.find(". ")
            && dot_pos <= 4
            && clean[..dot_pos].chars().all(|c| c.is_ascii_digit())
        {
            clean = &clean[dot_pos + 2..];
        }

        let stripped = strip_inline_markdown(clean);
        if !stripped.is_empty() {
            if !out.is_empty() && !out.ends_with(' ') {
                out.push(' ');
            }
            out.push_str(&stripped);
        }
    }

    // Collapse whitespace
    let collapsed: String = out.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.chars().count() <= max_chars {
        collapsed
    } else {
        let truncated: String = collapsed.chars().take(max_chars).collect();
        truncated.trim_end().to_string()
    }
}

fn strip_inline_markdown(input: &str) -> String {
    let mut s = input.to_string();

    // Replace markdown images ![alt](url) -> alt (or "image")
    while let Some(img_start) = s.find("![") {
        let rest = &s[img_start + 2..];
        let Some(alt_end) = rest.find("](") else {
            break;
        };
        let after_alt = &rest[alt_end + 2..];
        let Some(url_end) = after_alt.find(')') else {
            break;
        };
        let alt = rest[..alt_end].trim();
        let replacement = if alt.is_empty() {
            "image".to_string()
        } else {
            alt.to_string()
        };
        let end_idx = img_start + 2 + alt_end + 2 + url_end + 1;
        s.replace_range(img_start..end_idx, &replacement);
    }

    // Replace markdown links [label](url) -> label
    while let Some(link_start) = s.find('[') {
        let rest = &s[link_start + 1..];
        let Some(label_end) = rest.find("](") else {
            break;
        };
        let after_label = &rest[label_end + 2..];
        let Some(url_end) = after_label.find(')') else {
            break;
        };
        let label = rest[..label_end].trim().to_string();
        let end_idx = link_start + 1 + label_end + 2 + url_end + 1;
        s.replace_range(link_start..end_idx, &label);
    }

    // Strip HTML tags
    let mut no_html = String::with_capacity(s.len());
    let mut in_tag = false;
    for ch in s.chars() {
        match ch {
            '<' => in_tag = true,
            '>' if in_tag => in_tag = false,
            _ if !in_tag => no_html.push(ch),
            _ => {}
        }
    }

    // Replace bare URLs with "link" and table pipes with comma-space
    let mut words = Vec::new();
    for raw_tok in no_html.split_whitespace() {
        if raw_tok.starts_with("http://") || raw_tok.starts_with("https://") {
            words.push("link".to_string());
        } else if raw_tok == "|" {
            continue;
        } else {
            let cleaned = raw_tok
                .replace("**", "")
                .replace("__", "")
                .replace("~~", "")
                .replace('`', "")
                .replace('|', ", ");
            let trimmed = cleaned.trim_matches(['*', '_']);
            if !trimmed.is_empty() {
                words.push(trimmed.to_string());
            }
        }
    }
    words.join(" ")
}

fn compute_tts_cache_key(
    engine_fingerprint: &str,
    voice: &str,
    format: &str,
    speakable_text: &str,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"meridian-tts-v1\x00");
    hasher.update(engine_fingerprint.as_bytes());
    hasher.update(b"\x00");
    hasher.update(voice.as_bytes());
    hasher.update(b"\x00");
    hasher.update(format.as_bytes());
    hasher.update(b"\x00");
    hasher.update(speakable_text.as_bytes());
    hex::encode(hasher.finalize())
}

fn extract_cli_transcript(out_dir: &StdPath, stdout: &str) -> String {
    if let Ok(entries) = std::fs::read_dir(out_dir) {
        let mut txt_files: Vec<PathBuf> = entries
            .filter_map(|e| e.ok().map(|x| x.path()))
            .filter(|p| {
                p.is_file()
                    && p.extension()
                        .and_then(|e| e.to_str())
                        .is_some_and(|e| e.eq_ignore_ascii_case("txt"))
            })
            .collect();
        txt_files.sort();
        for p in txt_files {
            if let Ok(content) = std::fs::read_to_string(&p) {
                let cleaned = clean_whisper_transcript(&content);
                if !cleaned.is_empty() {
                    return cleaned;
                }
            }
        }
    }
    clean_whisper_transcript(stdout)
}

fn clean_whisper_transcript(raw: &str) -> String {
    let mut parts = Vec::new();
    for line in raw.lines() {
        let mut trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        // Strip leading whisper timestamp markers like `[00:00:00.000 --> 00:00:02.500]`
        if trimmed.starts_with('[')
            && let Some(close) = trimmed.find(']')
        {
            let inside = &trimmed[1..close];
            if inside.contains("-->") {
                trimmed = trimmed[close + 1..].trim();
            }
        }
        if !trimmed.is_empty() {
            parts.push(trimmed);
        }
    }
    parts.join(" ")
}

/// Parses exact duration in milliseconds from a standard PCM RIFF/WAVE header when possible.
fn parse_wav_duration_ms(data: &[u8]) -> Option<i64> {
    if data.len() < 44 || &data[0..4] != b"RIFF" || &data[8..12] != b"WAVE" {
        return None;
    }
    let mut offset = 12usize;
    let mut byte_rate: Option<u32> = None;
    let mut data_bytes: Option<u32> = None;

    while offset + 8 <= data.len() {
        let chunk_id = &data[offset..offset + 4];
        let chunk_size = u32::from_le_bytes(data[offset + 4..offset + 8].try_into().ok()?);
        let body_start = offset + 8;
        if chunk_id == b"fmt " && body_start + 12 <= data.len() {
            byte_rate = Some(u32::from_le_bytes(
                data[body_start + 8..body_start + 12].try_into().ok()?,
            ));
        } else if chunk_id == b"data" {
            data_bytes = Some(chunk_size);
        }
        if byte_rate.is_some() && data_bytes.is_some() {
            break;
        }
        let step = (chunk_size as usize).saturating_add(chunk_size as usize & 1);
        offset = body_start.saturating_add(step);
    }

    let br = byte_rate.filter(|&v| v > 0)?;
    let db = data_bytes?;
    Some(((db as f64 / br as f64) * 1000.0).round() as i64)
}

pub fn resolve_executable(bin: &str) -> Option<PathBuf> {
    let trimmed = bin.trim();
    if trimmed.is_empty() {
        return None;
    }
    let candidate = StdPath::new(trimmed);
    if trimmed.contains('/') || candidate.is_absolute() {
        return is_executable_file(candidate).then(|| candidate.to_path_buf());
    }
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let full = dir.join(trimmed);
        if is_executable_file(&full) {
            return Some(full);
        }
    }
    None
}

fn is_executable_file(path: &StdPath) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        (meta.permissions().mode() & 0o111) != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

struct SubprocessOutput {
    success: bool,
    exit_code: Option<i32>,
    stdout: String,
    stderr: String,
}

struct SubprocessRawOutput {
    success: bool,
    exit_code: Option<i32>,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

fn build_isolated_media_command(bin: &str, args: &[String], has_stdin: bool) -> Command {
    let mut cmd = Command::new(bin);
    cmd.env_clear();
    for key in ALLOWED_MEDIA_ENV_VARS {
        if let Ok(val) = std::env::var(key)
            && !val.is_empty()
        {
            cmd.env(key, val);
        }
    }
    cmd.args(args)
        .stdin(if has_stdin {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    #[cfg(unix)]
    {
        cmd.process_group(0);
    }
    cmd
}

async fn run_isolated_subprocess(
    bin: &str,
    args: &[String],
    stdin_data: Option<&[u8]>,
    timeout_secs: u64,
) -> Result<SubprocessOutput, String> {
    let raw = run_isolated_subprocess_raw(bin, args, stdin_data, timeout_secs).await?;
    Ok(SubprocessOutput {
        success: raw.success,
        exit_code: raw.exit_code,
        stdout: String::from_utf8_lossy(&raw.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&raw.stderr).into_owned(),
    })
}

async fn run_isolated_subprocess_raw(
    bin: &str,
    args: &[String],
    stdin_data: Option<&[u8]>,
    timeout_secs: u64,
) -> Result<SubprocessRawOutput, String> {
    let mut cmd = build_isolated_media_command(bin, args, stdin_data.is_some());
    let mut child = cmd
        .spawn()
        .map_err(|e| format!("failed to spawn '{bin}': {e}"))?;

    if let Some(input) = stdin_data
        && let Some(mut stdin) = child.stdin.take()
    {
        let owned = input.to_vec();
        tokio::spawn(async move {
            let _ = stdin.write_all(&owned).await;
            let _ = stdin.shutdown().await;
        });
    }

    let stdout_pipe = child
        .stdout
        .take()
        .ok_or_else(|| "missing subprocess stdout".to_string())?;
    let stderr_pipe = child
        .stderr
        .take()
        .ok_or_else(|| "missing subprocess stderr".to_string())?;

    let stdout_task = tokio::spawn(read_bounded_stream(stdout_pipe, 25 * 1024 * 1024));
    let stderr_task = tokio::spawn(read_bounded_stream(
        stderr_pipe,
        MAX_SUBPROCESS_OUTPUT_BYTES,
    ));

    let timeout = Duration::from_secs(timeout_secs.max(1));
    let status = match tokio::time::timeout(timeout, child.wait()).await {
        Ok(Ok(st)) => st,
        Ok(Err(e)) => {
            kill_process_group_and_reap(&mut child).await;
            let _ = stdout_task.await;
            let _ = stderr_task.await;
            return Err(format!("waiting on '{bin}' failed: {e}"));
        }
        Err(_) => {
            kill_process_group_and_reap(&mut child).await;
            let _ = stdout_task.await;
            let _ = stderr_task.await;
            return Err(format!("command '{bin}' timed out after {timeout_secs}s"));
        }
    };

    let stdout = stdout_task.await.unwrap_or_default();
    let stderr = stderr_task.await.unwrap_or_default();

    Ok(SubprocessRawOutput {
        success: status.success(),
        exit_code: status.code(),
        stdout,
        stderr,
    })
}

async fn read_bounded_stream<R: tokio::io::AsyncRead + Unpin>(
    mut reader: R,
    cap: usize,
) -> Vec<u8> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 8192];
    loop {
        match reader.read(&mut chunk).await {
            Ok(0) => break,
            Ok(n) => {
                if buf.len() < cap {
                    let take = n.min(cap - buf.len());
                    buf.extend_from_slice(&chunk[..take]);
                }
            }
            Err(_) => break,
        }
    }
    buf
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AppState, RuntimeHandle, build_router};
    use axum::http::Method;
    use meridian_mcp::McpMuxClient;
    use meridian_types::MeridianConfig;
    use tempfile::tempdir;
    use tower::ServiceExt;

    fn tiny_png() -> Vec<u8> {
        // Valid 8-byte PNG signature + minimal IHDR bytes
        let mut v = b"\x89PNG\r\n\x1a\n".to_vec();
        v.extend_from_slice(&[0, 0, 0, 13, b'I', b'H', b'D', b'R', 0, 0, 0, 1, 0, 0, 0, 1]);
        v
    }

    fn tiny_wav(sample_count: usize) -> Vec<u8> {
        let data_size = (sample_count * 2) as u32; // 16-bit mono
        let byte_rate: u32 = 16_000 * 2;
        let riff_size = 36 + data_size;
        let mut out = Vec::with_capacity(44 + data_size as usize);
        out.extend_from_slice(b"RIFF");
        out.extend_from_slice(&riff_size.to_le_bytes());
        out.extend_from_slice(b"WAVE");
        out.extend_from_slice(b"fmt ");
        out.extend_from_slice(&16u32.to_le_bytes());
        out.extend_from_slice(&1u16.to_le_bytes()); // PCM
        out.extend_from_slice(&1u16.to_le_bytes()); // mono
        out.extend_from_slice(&16_000u32.to_le_bytes()); // sample rate
        out.extend_from_slice(&byte_rate.to_le_bytes());
        out.extend_from_slice(&2u16.to_le_bytes()); // block align
        out.extend_from_slice(&16u16.to_le_bytes()); // bits per sample
        out.extend_from_slice(b"data");
        out.extend_from_slice(&data_size.to_le_bytes());
        out.resize(44 + data_size as usize, 0);
        out
    }

    fn tiny_mp3() -> Vec<u8> {
        let mut v = b"ID3\x03\x00\x00\x00\x00\x00\x00".to_vec();
        v.extend_from_slice(&[0xFF, 0xFB, 0x90, 0x00, 0x00, 0x00]);
        v
    }

    async fn test_app(cfg_fn: impl FnOnce(&mut MeridianConfig)) -> (Router, tempfile::TempDir) {
        let tmp = tempdir().unwrap();
        let mut cfg = MeridianConfig {
            data_dir: tmp.path().to_path_buf(),
            ..MeridianConfig::default()
        };
        cfg.auth.require_csrf = false;
        cfg.auth.require_session_cookie = false;
        cfg.harness.primary = meridian_types::HarnessKind::Mock;
        cfg.proactive.seed_defaults = false;
        cfg.watches.enabled = false;
        cfg_fn(&mut cfg);
        let storage = Storage::open(&cfg.data_dir).unwrap();
        let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
        let scrubber = Arc::new(SecretScrubber::new());
        let rt = RuntimeHandle::spawn(cfg, storage, mcp, scrubber).unwrap();
        let app = build_router(AppState::new(rt));
        (app, tmp)
    }

    #[test]
    fn mime_allowlist_and_magic_byte_sniffing() {
        assert_eq!(parse_allowed_mime("image/png"), Some(MediaFormat::Png));
        assert_eq!(
            parse_allowed_mime("audio/webm;codecs=opus"),
            Some(MediaFormat::Webm)
        );
        assert_eq!(parse_allowed_mime("audio/x-m4a"), Some(MediaFormat::Mp4));
        assert_eq!(parse_allowed_mime("audio/x-wav"), Some(MediaFormat::Wav));
        assert_eq!(parse_allowed_mime("image/svg+xml"), None);
        assert_eq!(parse_allowed_mime("text/html"), None);

        assert_eq!(sniff_magic_bytes(&tiny_png()), Some(MediaFormat::Png));
        assert_eq!(
            sniff_magic_bytes(&[0xFF, 0xD8, 0xFF, 0xE0]),
            Some(MediaFormat::Jpeg)
        );
        assert_eq!(sniff_magic_bytes(b"GIF89a1234"), Some(MediaFormat::Gif));
        assert_eq!(
            sniff_magic_bytes(b"RIFF\x00\x00\x00\x00WEBP"),
            Some(MediaFormat::Webp)
        );
        assert_eq!(
            sniff_magic_bytes(&[0x1A, 0x45, 0xDF, 0xA3, 0x9F]),
            Some(MediaFormat::Webm)
        );
        assert_eq!(
            sniff_magic_bytes(b"\x00\x00\x00\x18ftypM4A "),
            Some(MediaFormat::Mp4)
        );
        assert_eq!(sniff_magic_bytes(b"OggS\x00\x02"), Some(MediaFormat::Ogg));
        assert_eq!(sniff_magic_bytes(&tiny_wav(160)), Some(MediaFormat::Wav));
        assert_eq!(sniff_magic_bytes(&tiny_mp3()), Some(MediaFormat::Mpeg));
        assert_eq!(
            sniff_magic_bytes(&[0xFF, 0xFB, 0x90, 0x64]),
            Some(MediaFormat::Mpeg)
        );
        assert_eq!(sniff_magic_bytes(b"<svg></svg>"), None);
    }

    #[test]
    fn markdown_stripping_for_tts_is_clean_and_bounded() {
        let md = "# Status Update\n\nAll **pods** in [prod-core](https://example.com/p) are healthy.\n\n```rust\nfn main() { println!(\"secret\"); }\n```\n\n- Check `api-gateway` latency\n- See https://grafana.internal/dash";
        let spoken = markdown_to_speakable_text(md, 4000);
        assert!(spoken.contains("Status Update"));
        assert!(spoken.contains("All pods in prod-core are healthy."));
        assert!(spoken.contains("Code block."));
        assert!(!spoken.contains("fn main()"));
        assert!(spoken.contains("Check api-gateway latency"));
        assert!(spoken.contains("See link"));

        let capped = markdown_to_speakable_text("Hello world, this is a long sentence", 11);
        assert_eq!(capped, "Hello world");
    }

    #[tokio::test]
    async fn upload_validation_range_serving_and_security_headers() {
        let (app, tmp) = test_app(|cfg| {
            cfg.media.max_image_bytes = 2048;
            cfg.media.max_audio_bytes = 4096;
        })
        .await;

        // 1. Empty body rejected (400)
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/media/upload")
                    .header(header::CONTENT_TYPE, "image/png")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        // 2. Disallowed MIME (SVG) rejected (415)
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/media/upload")
                    .header(header::CONTENT_TYPE, "image/svg+xml")
                    .body(Body::from("<svg onload=alert(1)></svg>"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);

        // 3. Magic-byte mismatch rejected (415)
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/media/upload")
                    .header(header::CONTENT_TYPE, "image/png")
                    .body(Body::from(vec![0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10]))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);

        // 4. Oversize image rejected (413)
        let mut big_png = tiny_png();
        big_png.resize(3000, 0x42);
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/media/upload")
                    .header(header::CONTENT_TYPE, "image/png")
                    .body(Body::from(big_png))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);

        // 5. Valid multipart PNG upload with traversal filename is stored under server ULID path
        let png = tiny_png();
        let boundary = "----testboundary123";
        let mut mp_body = Vec::new();
        mp_body.extend_from_slice(
            format!(
                "--{boundary}\r\n\
                 Content-Disposition: form-data; name=\"file\"; filename=\"../../etc/passwd.exe\"\r\n\
                 Content-Type: image/png\r\n\r\n"
            )
            .as_bytes(),
        );
        mp_body.extend_from_slice(&png);
        mp_body.extend_from_slice(format!("\r\n--{boundary}--\r\n").as_bytes());

        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/media/upload")
                    .header(
                        header::CONTENT_TYPE,
                        format!("multipart/form-data; boundary={boundary}"),
                    )
                    .body(Body::from(mp_body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);
        let body_bytes = axum::body::to_bytes(resp.into_body(), 64 * 1024)
            .await
            .unwrap();
        let uploaded: serde_json::Value = serde_json::from_slice(&body_bytes).unwrap();
        let media_id = uploaded["media_id"].as_str().unwrap().to_string();
        assert_eq!(uploaded["kind"], "image");
        assert_eq!(uploaded["mime_type"], "image/png");
        assert_eq!(uploaded["byte_size"], png.len() as u64);
        assert_eq!(uploaded["url"], format!("/api/v1/media/{media_id}"));
        assert!(
            tmp.path()
                .join("media")
                .join(format!("{media_id}.png"))
                .is_file()
        );

        // 6. Full GET 200 with required security headers
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(format!("/api/v1/media/{media_id}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.headers()[header::CONTENT_TYPE], "image/png");
        assert_eq!(resp.headers()[header::X_CONTENT_TYPE_OPTIONS], "nosniff");
        assert_eq!(resp.headers()[header::ACCEPT_RANGES], "bytes");
        assert_eq!(
            resp.headers()[header::CACHE_CONTROL],
            "private, max-age=86400"
        );
        assert_eq!(resp.headers()[header::CONTENT_DISPOSITION], "inline");
        let full_body = axum::body::to_bytes(resp.into_body(), 64 * 1024)
            .await
            .unwrap();
        assert_eq!(full_body.as_ref(), png.as_slice());

        // 7. Partial Range 206 (bytes=0-7)
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(format!("/api/v1/media/{media_id}"))
                    .header(header::RANGE, "bytes=0-7")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            resp.headers()[header::CONTENT_RANGE],
            format!("bytes 0-7/{}", png.len())
        );
        let slice = axum::body::to_bytes(resp.into_body(), 64 * 1024)
            .await
            .unwrap();
        assert_eq!(slice.as_ref(), &png[0..8]);

        // 8. Suffix Range 206 (bytes=-4)
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(format!("/api/v1/media/{media_id}"))
                    .header(header::RANGE, "bytes=-4")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            resp.headers()[header::CONTENT_RANGE],
            format!("bytes {}-{}/{}", png.len() - 4, png.len() - 1, png.len())
        );
        let suffix = axum::body::to_bytes(resp.into_body(), 64 * 1024)
            .await
            .unwrap();
        assert_eq!(suffix.as_ref(), &png[png.len() - 4..]);

        // 9. Unsatisfiable Range 416
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(format!("/api/v1/media/{media_id}"))
                    .header(header::RANGE, "bytes=99999-100000")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(
            resp.headers()[header::CONTENT_RANGE],
            format!("bytes */{}", png.len())
        );

        // 10. Path traversal ID rejected (400)
        let resp = app
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/api/v1/media/..%2Fmeridian.db")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stt_and_tts_command_stubs_timeout_missing_engine_and_caching() {
        use std::os::unix::fs::PermissionsExt;

        let stub_dir = tempdir().unwrap();

        // 1. Stub STT executable writing transcript .txt into {output_dir}
        let stt_stub = stub_dir.path().join("stub-stt.sh");
        std::fs::write(
            &stt_stub,
            "#!/usr/bin/env sh\n\
             OUT_DIR=\"$2\"\n\
             printf '[00:00:00.000 --> 00:00:01.500] Check prod cluster latency\\n' > \"$OUT_DIR/out.txt\"\n",
        )
        .unwrap();
        std::fs::set_permissions(&stt_stub, std::fs::Permissions::from_mode(0o755)).unwrap();

        // 2. Stub TTS executable writing a valid WAV file to {output}
        let sample_wav = tiny_wav(1600);
        let wav_template_path = stub_dir.path().join("canned.wav");
        std::fs::write(&wav_template_path, &sample_wav).unwrap();
        let tts_stub = stub_dir.path().join("stub-tts.sh");
        std::fs::write(
            &tts_stub,
            format!(
                "#!/usr/bin/env sh\n\
                 cp \"{}\" \"$2\"\n",
                wav_template_path.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&tts_stub, std::fs::Permissions::from_mode(0o755)).unwrap();

        let (app, _tmp) = test_app(|cfg| {
            cfg.media.stt.engine = MediaEngineMode::Command;
            cfg.media.stt.command = vec![
                stt_stub.to_string_lossy().into_owned(),
                "{input}".into(),
                "{output_dir}".into(),
            ];
            cfg.media.tts.engine = MediaEngineMode::Command;
            cfg.media.tts.command = vec![
                tts_stub.to_string_lossy().into_owned(),
                "{text_file}".into(),
                "{output}".into(),
            ];
            cfg.media.tts.format = "wav".into();
        })
        .await;

        // Upload voice clip -> transcribed cleanly
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/media/voice")
                    .header(header::CONTENT_TYPE, "audio/wav")
                    .body(Body::from(sample_wav.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);
        let body: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), 64 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body["transcript_status"], "ok");
        assert_eq!(body["transcript"], "Check prod cluster latency");
        assert_eq!(body["duration_ms"], 100);

        // TTS synthesis + caching returns identical media_id on repeat call
        let tts_req_body = serde_json::to_vec(&json!({
            "text": "**Hello** from [Meridian](https://meridian.local)!"
        }))
        .unwrap();
        let r1 = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/media/tts")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(tts_req_body.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(r1.status(), StatusCode::CREATED);
        let j1: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(r1.into_body(), 64 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(j1["cached"], false);
        assert_eq!(j1["kind"], "audio_out");
        let first_id = j1["media_id"].as_str().unwrap().to_string();

        let r2 = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/media/tts")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(tts_req_body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(r2.status(), StatusCode::OK);
        let j2: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(r2.into_body(), 64 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(j2["cached"], true);
        assert_eq!(j2["media_id"], first_id);

        // 3. Missing engine -> graceful unavailable error, voice clip STILL stored & playable
        let (app_missing, _tmp2) = test_app(|cfg| {
            cfg.media.stt.engine = MediaEngineMode::Command;
            cfg.media.stt.command =
                vec!["/nonexistent/meridian-missing-stt".into(), "{input}".into()];
            cfg.media.tts.engine = MediaEngineMode::Command;
            cfg.media.tts.command = vec![
                "/nonexistent/meridian-missing-tts".into(),
                "{output}".into(),
            ];
        })
        .await;

        let vr = app_missing
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/media/voice")
                    .header(header::CONTENT_TYPE, "audio/wav")
                    .body(Body::from(sample_wav.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(vr.status(), StatusCode::CREATED);
        let vj: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(vr.into_body(), 64 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(vj["transcript_status"], "unavailable");
        assert_eq!(vj["error"], "stt_unavailable");
        let stored_voice_id = vj["media_id"].as_str().unwrap();

        // Stored voice clip is playable via GET /api/v1/media/:id
        let play = app_missing
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(format!("/api/v1/media/{stored_voice_id}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(play.status(), StatusCode::OK);

        // Explicit re-transcribe returns 503 stt_unavailable
        let tr = app_missing
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/api/v1/media/{stored_voice_id}/transcribe"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(tr.status(), StatusCode::SERVICE_UNAVAILABLE);

        // TTS unavailable returns 503 tts_unavailable
        let tts_unavail = app_missing
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/media/tts")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"text":"hello"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(tts_unavail.status(), StatusCode::SERVICE_UNAVAILABLE);
        let tts_err: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(tts_unavail.into_body(), 64 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(tts_err["error"], "tts_unavailable");

        // 4. Command timeout handling
        let slow_stt = stub_dir.path().join("slow-stt.sh");
        std::fs::write(&slow_stt, "#!/usr/bin/env sh\nsleep 5\n").unwrap();
        std::fs::set_permissions(&slow_stt, std::fs::Permissions::from_mode(0o755)).unwrap();

        let (app_timeout, _tmp3) = test_app(|cfg| {
            cfg.media.stt.engine = MediaEngineMode::Command;
            cfg.media.stt.command = vec![slow_stt.to_string_lossy().into_owned(), "{input}".into()];
            cfg.media.stt.timeout_secs = 1;
        })
        .await;

        let vr_to = app_timeout
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/media/voice")
                    .header(header::CONTENT_TYPE, "audio/wav")
                    .body(Body::from(sample_wav))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(vr_to.status(), StatusCode::CREATED);
        let vj_to: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(vr_to.into_body(), 64 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(vj_to["transcript_status"], "failed");
        assert!(
            vj_to["detail"].as_str().unwrap_or("").contains("timed out"),
            "expected timeout detail, got: {vj_to}"
        );
    }

    #[tokio::test]
    async fn http_stt_and_tts_adapters_against_local_stub_server() {
        let mp3_bytes = tiny_mp3();
        let mp3_for_route = mp3_bytes.clone();

        let stub_router = Router::new()
            .route(
                "/v1/audio/transcriptions",
                post(|headers: HeaderMap, body: axum::body::Bytes| async move {
                    let ct = headers
                        .get(header::CONTENT_TYPE)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    assert!(ct.starts_with("multipart/form-data"));
                    let auth = headers
                        .get(header::AUTHORIZATION)
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    assert_eq!(auth, "Bearer test-stt-key-secret");
                    let body_str = String::from_utf8_lossy(&body);
                    assert!(body_str.contains("name=\"file\""));
                    assert!(body_str.contains("name=\"model\""));
                    Json(json!({ "text": "Transcribed via local HTTP stub" }))
                }),
            )
            .route(
                "/v1/audio/speech",
                post(
                    move |headers: HeaderMap, Json(payload): Json<serde_json::Value>| {
                        let mp3 = mp3_for_route.clone();
                        async move {
                            let auth = headers
                                .get(header::AUTHORIZATION)
                                .and_then(|v| v.to_str().ok())
                                .unwrap_or("");
                            assert_eq!(auth, "Bearer test-tts-key-secret");
                            assert_eq!(payload["voice"], "nova");
                            (StatusCode::OK, [(header::CONTENT_TYPE, "audio/mpeg")], mp3)
                        }
                    },
                ),
            );

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            let _ = axum::serve(listener, stub_router).await;
        });

        // SAFETY: isolated test env vars used solely inside this test
        unsafe {
            std::env::set_var("MERIDIAN_TEST_STT_KEY", "test-stt-key-secret");
            std::env::set_var("MERIDIAN_TEST_TTS_KEY", "test-tts-key-secret");
        }

        let base_url = format!("http://{addr}/v1");
        let (app, _tmp) = test_app(|cfg| {
            cfg.media.stt.engine = MediaEngineMode::Http;
            cfg.media.stt.endpoint = Some(base_url.clone());
            cfg.media.stt.api_key_env = Some("MERIDIAN_TEST_STT_KEY".into());
            cfg.media.tts.engine = MediaEngineMode::Http;
            cfg.media.tts.endpoint = Some(base_url.clone());
            cfg.media.tts.api_key_env = Some("MERIDIAN_TEST_TTS_KEY".into());
            cfg.media.tts.voice = "nova".into();
            cfg.media.tts.format = "mp3".into();
        })
        .await;

        let vr = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/media/voice")
                    .header(header::CONTENT_TYPE, "audio/wav")
                    .body(Body::from(tiny_wav(800)))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(vr.status(), StatusCode::CREATED);
        let vj: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(vr.into_body(), 64 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(vj["transcript_status"], "ok");
        assert_eq!(vj["transcript"], "Transcribed via local HTTP stub");

        let tr = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/media/tts")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"text":"Hello via HTTP TTS"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(tr.status(), StatusCode::CREATED);
        let tj: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(tr.into_body(), 64 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(tj["mime_type"], "audio/mpeg");
        let tts_url = tj["url"].as_str().unwrap();

        let fetched = app
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(tts_url)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(fetched.status(), StatusCode::OK);
        let fetched_bytes = axum::body::to_bytes(fetched.into_body(), 64 * 1024)
            .await
            .unwrap();
        assert_eq!(fetched_bytes.as_ref(), mp3_bytes.as_slice());

        server_task.abort();
    }

    #[tokio::test]
    async fn message_submission_links_media_forwards_paths_to_harness_and_rejects_cross_thread() {
        use meridian_harness::{
            AgyStreamJsonHarness, HarnessRouter, MockHarness, PiJsonHarness, StepRequest,
        };
        use std::sync::Mutex;

        let tmp = tempdir().unwrap();
        let mut cfg = MeridianConfig {
            data_dir: tmp.path().to_path_buf(),
            ..MeridianConfig::default()
        };
        cfg.auth.require_csrf = false;
        cfg.auth.require_session_cookie = false;
        cfg.harness.primary = meridian_types::HarnessKind::Mock;
        cfg.proactive.seed_defaults = false;
        cfg.watches.enabled = false;

        let storage = Storage::open(&cfg.data_dir).unwrap();
        let mcp = McpMuxClient::from_config(&cfg.mcp).unwrap();
        let scrubber = Arc::new(SecretScrubber::new());
        let captured = Arc::new(Mutex::new(Vec::<StepRequest>::new()));
        let mut router = HarnessRouter::from_config(&cfg.harness, scrubber.clone());
        router.register_backend(
            meridian_types::HarnessKind::Mock,
            Arc::new(MockHarness::recording(captured.clone())),
        );
        let rt =
            RuntimeHandle::spawn_with_harness_router(cfg, storage, mcp, router, scrubber).unwrap();
        let app = build_router(AppState::new(rt));

        // Create two threads
        let t1_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/threads")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"title":"Photo Thread"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        let t1_json: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(t1_resp.into_body(), 64 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        let thread1 = t1_json["thread"]["thread_id"].as_str().unwrap().to_string();

        let t2_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/threads")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"title":"Other Thread"}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        let t2_json: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(t2_resp.into_body(), 64 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        let thread2 = t2_json["thread"]["thread_id"].as_str().unwrap().to_string();

        // Upload a PNG image
        let up_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/media/upload")
                    .header(header::CONTENT_TYPE, "image/png")
                    .body(Body::from(tiny_png()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(up_resp.status(), StatusCode::CREATED);
        let up_json: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(up_resp.into_body(), 64 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        let media_id = up_json["media_id"].as_str().unwrap().to_string();

        // Submit message with EMPTY text + media_id -> allowed!
        let post_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/api/v1/threads/{thread1}/messages"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        serde_json::to_vec(&json!({
                            "text": "",
                            "media_ids": [media_id],
                        }))
                        .unwrap(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(post_resp.status(), StatusCode::ACCEPTED);

        // Wait briefly for mock harness to record the StepRequest
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while tokio::time::Instant::now() < deadline {
            if !captured.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let recorded = captured.lock().unwrap().clone();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].attachments.len(), 1);
        let att = &recorded[0].attachments[0];
        assert_eq!(att.media_id, media_id);
        assert_eq!(att.mime_type, "image/png");
        assert!(att.path.is_absolute());
        assert!(att.path.is_file());

        // Verify agy and pi builders accept the real captured StepRequest cleanly
        let agy =
            AgyStreamJsonHarness::new("agy".into(), None, None, Arc::new(SecretScrubber::new()));
        let agy_args = agy.build_args(&recorded[0]);
        assert!(agy_args.contains(&"--add-dir".to_string()));
        assert!(
            agy_args
                .last()
                .unwrap()
                .contains(&att.path.display().to_string())
        );

        let pi = PiJsonHarness::new("pi".into(), None, None, Arc::new(SecretScrubber::new()));
        let pi_args = pi.build_args(&recorded[0]);
        let sep = pi_args.iter().position(|a| a == "--").unwrap();
        assert_eq!(pi_args[sep + 1], format!("@{}", att.path.display()));

        // Verify GET /api/v1/threads/{thread1} returns attachments on the user message
        let detail_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(format!("/api/v1/threads/{thread1}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let detail_json: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(detail_resp.into_body(), 64 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        let msgs = detail_json["messages"].as_array().unwrap();
        let user_msg = msgs.iter().find(|m| m["role"] == "user").unwrap();
        let msg_atts = user_msg["attachments"].as_array().unwrap();
        assert_eq!(msg_atts.len(), 1);
        assert_eq!(msg_atts[0]["media_id"], media_id);
        assert_eq!(msg_atts[0]["url"], format!("/api/v1/media/{media_id}"));

        // Cross-thread reuse of already-attached media_id MUST be rejected (400)
        let cross_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri(format!("/api/v1/threads/{thread2}/messages"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        serde_json::to_vec(&json!({
                            "text": "stealing attachment",
                            "media_ids": [media_id],
                        }))
                        .unwrap(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(cross_resp.status(), StatusCode::BAD_REQUEST);

        // Wait for assistant message to complete and verify GET /api/v1/media/status works
        let status_resp = app
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri("/api/v1/media/status")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(status_resp.status(), StatusCode::OK);
    }
}
