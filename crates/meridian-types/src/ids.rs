use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;
use std::str::FromStr;
use ulid::Ulid;

pub type TimestampMs = i64;

macro_rules! define_ulid_id {
    ($name:ident) => {
        #[derive(
            Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
        )]
        #[serde(transparent)]
        pub struct $name(pub Ulid);

        impl $name {
            pub fn from_parts(timestamp_ms: u64, random: u128) -> Self {
                Self(Ulid::from_parts(timestamp_ms, random))
            }

            pub fn as_bytes(&self) -> [u8; 16] {
                self.0.to_bytes()
            }

            pub fn new_random() -> Self {
                Self(Ulid::new())
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}", self.0)
            }
        }

        impl FromStr for $name {
            type Err = ulid::DecodeError;

            fn from_str(s: &str) -> Result<Self, Self::Err> {
                Ok(Self(Ulid::from_string(s)?))
            }
        }
    };
}

define_ulid_id!(EventId);
define_ulid_id!(ThreadId);
define_ulid_id!(TurnId);
define_ulid_id!(NodeId);
define_ulid_id!(CallId);
define_ulid_id!(MessageId);
define_ulid_id!(OutboxIntentId);
define_ulid_id!(TraceId);
define_ulid_id!(LeaseId);
define_ulid_id!(NotificationId);
define_ulid_id!(EntityId);
define_ulid_id!(ClaimId);
define_ulid_id!(EdgeId);
define_ulid_id!(EpisodeId);
define_ulid_id!(ProposalId);
define_ulid_id!(CompactionId);
define_ulid_id!(CadenceId);
define_ulid_id!(SentinelId);
define_ulid_id!(ProactiveRunId);
define_ulid_id!(ArtifactId);
define_ulid_id!(FeedbackId);
define_ulid_id!(ReflectorProposalId);
define_ulid_id!(WatchId);
define_ulid_id!(MediaId);

/// Content-addressed BLAKE3-256 digest.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CasHash(pub [u8; 32]);

impl CasHash {
    pub fn from_bytes(data: &[u8]) -> Self {
        Self(*blake3::hash(data).as_bytes())
    }

    pub fn to_hex(&self) -> String {
        hex::encode(self.0)
    }

    pub fn from_hex(s: &str) -> Result<Self, hex::FromHexError> {
        let mut out = [0u8; 32];
        hex::decode_to_slice(s, &mut out)?;
        Ok(Self(out))
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }
}

impl fmt::Debug for CasHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "CasHash({})", &self.to_hex()[..16])
    }
}

impl fmt::Display for CasHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.to_hex())
    }
}

impl Serialize for CasHash {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_hex())
    }
}

impl<'de> Deserialize<'de> for CasHash {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Self::from_hex(&s).map_err(serde::de::Error::custom)
    }
}
