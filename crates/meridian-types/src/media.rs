use crate::{MediaId, MessageId, ThreadId, TimestampMs};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaKind {
    Image,
    AudioIn,
    AudioOut,
}

impl MediaKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Image => "image",
            Self::AudioIn => "audio_in",
            Self::AudioOut => "audio_out",
        }
    }

    pub fn is_image(self) -> bool {
        matches!(self, Self::Image)
    }

    pub fn is_audio(self) -> bool {
        matches!(self, Self::AudioIn | Self::AudioOut)
    }
}

impl fmt::Display for MediaKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for MediaKind {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim() {
            "image" => Ok(Self::Image),
            "audio_in" => Ok(Self::AudioIn),
            "audio_out" => Ok(Self::AudioOut),
            other => Err(format!(
                "unknown media kind '{other}': expected image, audio_in, or audio_out"
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaAttachmentRecord {
    pub media_id: MediaId,
    pub thread_id: Option<ThreadId>,
    pub message_id: Option<MessageId>,
    pub kind: MediaKind,
    pub mime_type: String,
    pub byte_size: u64,
    pub sha256: String,
    pub rel_path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transcript: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transcript_status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transcript_error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<i64>,
    pub created_at_ms: TimestampMs,
}

impl MediaAttachmentRecord {
    pub fn url(&self) -> String {
        format!("/api/v1/media/{}", self.media_id)
    }

    /// Public API representation of an attachment (omits internal rel_path and cache_key).
    pub fn to_api_dto(&self) -> MediaAttachmentDto {
        MediaAttachmentDto {
            media_id: self.media_id,
            thread_id: self.thread_id,
            message_id: self.message_id,
            kind: self.kind,
            mime_type: self.mime_type.clone(),
            url: self.url(),
            byte_size: self.byte_size,
            transcript: self.transcript.clone(),
            transcript_status: self.transcript_status.clone(),
            transcript_error: self.transcript_error.clone(),
            duration_ms: self.duration_ms,
            created_at_ms: self.created_at_ms,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MediaAttachmentDto {
    pub media_id: MediaId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<ThreadId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message_id: Option<MessageId>,
    pub kind: MediaKind,
    pub mime_type: String,
    pub url: String,
    pub byte_size: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transcript: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transcript_status: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transcript_error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub duration_ms: Option<i64>,
    pub created_at_ms: TimestampMs,
}
