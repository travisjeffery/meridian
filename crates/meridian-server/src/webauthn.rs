use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ciborium::Value as CborValue;
use meridian_storage::{Storage, WebAuthnCredentialRecord};
use meridian_types::{CasHash, OutboxIntentId, TimestampMs};
use p256::PublicKey;
use p256::ecdsa::signature::Verifier;
use p256::ecdsa::{Signature, VerifyingKey};
use p256::elliptic_curve::sec1::ToSec1Point;
use p256::pkcs8::DecodePublicKey;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use subtle::ConstantTimeEq;
use thiserror::Error;
use ulid::Ulid;

const REGISTRATION_TTL_MS: i64 = 5 * 60 * 1_000;
const STEPUP_CHALLENGE_TTL_MS: i64 = 2 * 60 * 1_000;
const STEPUP_TOKEN_TTL_MS: i64 = 60 * 1_000;

#[derive(Debug, Error)]
pub enum WebAuthnError {
    #[error("challenge not found or already consumed")]
    ChallengeNotFound,
    #[error("challenge expired")]
    ChallengeExpired,
    #[error("unknown passkey credential '{0}'")]
    UnknownCredential(String),
    #[error("clientDataJSON validation failed: {0}")]
    InvalidClientData(String),
    #[error("authenticatorData validation failed: {0}")]
    InvalidAuthenticatorData(String),
    #[error("public key decoding failed: {0}")]
    InvalidPublicKey(String),
    #[error("WebAuthn signature verification failed")]
    InvalidSignature,
    #[error("payload digest or revision mismatch for step-up challenge")]
    PayloadBindingMismatch,
    #[error("storage error: {0}")]
    Storage(#[from] meridian_storage::StorageError),
}

#[derive(Debug, Clone)]
struct PendingRegistration {
    challenge_b64url: String,
    rp_id: String,
    expires_at_ms: TimestampMs,
}

#[derive(Debug, Clone)]
struct PendingStepUp {
    intent_id: OutboxIntentId,
    payload_blake3: CasHash,
    revision: u32,
    challenge_b64url: String,
    rp_id: String,
    expires_at_ms: TimestampMs,
}

#[derive(Debug, Clone)]
struct VerifiedStepUp {
    intent_id: OutboxIntentId,
    payload_blake3: CasHash,
    revision: u32,
    expires_at_ms: TimestampMs,
}

#[derive(Debug, Clone, Serialize)]
pub struct RegistrationStartResponse {
    pub challenge_id: String,
    pub challenge: String,
    pub rp: serde_json::Value,
    pub user: serde_json::Value,
    #[serde(rename = "pubKeyCredParams")]
    pub pub_key_cred_params: Vec<serde_json::Value>,
    #[serde(rename = "authenticatorSelection")]
    pub authenticator_selection: serde_json::Value,
    pub timeout: u64,
    pub attestation: &'static str,
}

#[derive(Debug, Clone, Deserialize)]
pub struct RegistrationFinishRequest {
    pub challenge_id: String,
    pub credential_id: String,
    #[serde(default = "default_device_label")]
    pub device_label: String,
    pub client_data_json_b64: String,
    #[serde(default)]
    pub attestation_object_b64: Option<String>,
    #[serde(default)]
    pub public_key_spki_b64: Option<String>,
    #[serde(default)]
    pub public_key_sec1_b64: Option<String>,
}

fn default_device_label() -> String {
    "Passkey".to_string()
}

#[derive(Debug, Clone, Serialize)]
pub struct StepUpStartResponse {
    pub challenge_id: String,
    pub challenge: String,
    #[serde(rename = "rpId")]
    pub rp_id: String,
    #[serde(rename = "allowCredentials")]
    pub allow_credentials: Vec<serde_json::Value>,
    #[serde(rename = "userVerification")]
    pub user_verification: &'static str,
    pub timeout: u64,
    pub intent_id: OutboxIntentId,
    pub payload_blake3: String,
    pub revision: u32,
}

#[derive(Debug, Clone, Deserialize)]
pub struct StepUpFinishRequest {
    pub challenge_id: String,
    pub credential_id: String,
    pub client_data_json_b64: String,
    pub authenticator_data_b64: String,
    pub signature_b64: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct StepUpFinishResponse {
    pub verified: bool,
    pub stepup_token: String,
    pub intent_id: OutboxIntentId,
    pub payload_blake3: String,
    pub revision: u32,
    pub expires_at_ms: TimestampMs,
}

#[derive(Debug, Clone, Deserialize)]
struct ClientData {
    #[serde(rename = "type")]
    kind: String,
    challenge: String,
    origin: String,
}

/// Pure-Rust W3C WebAuthn Level 2 (ES256 / P-256) passkey verifier binding step-up
/// challenges cryptographically to `(intent_id, payload_blake3)` (docs/DESIGN.md §9.5).
#[derive(Clone)]
pub struct WebAuthnManager {
    rp_id: String,
    allowed_origin: Option<String>,
    pending_reg: Arc<Mutex<HashMap<String, PendingRegistration>>>,
    pending_stepup: Arc<Mutex<HashMap<String, PendingStepUp>>>,
    verified_tokens: Arc<Mutex<HashMap<String, VerifiedStepUp>>>,
}

impl WebAuthnManager {
    pub fn new(rp_id: String, allowed_origin: Option<String>) -> Self {
        Self {
            rp_id,
            allowed_origin,
            pending_reg: Arc::new(Mutex::new(HashMap::new())),
            pending_stepup: Arc::new(Mutex::new(HashMap::new())),
            verified_tokens: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn rp_id(&self) -> &str {
        &self.rp_id
    }

    pub fn start_registration(&self, now_ms: TimestampMs) -> RegistrationStartResponse {
        let challenge_id = Ulid::new().to_string();
        let challenge_bytes = random_32_bytes(b"meridian.webauthn.reg.v1");
        let challenge = URL_SAFE_NO_PAD.encode(challenge_bytes);

        let mut map = self.pending_reg.lock().expect("reg lock poisoned");
        map.retain(|_, v| v.expires_at_ms > now_ms);
        map.insert(
            challenge_id.clone(),
            PendingRegistration {
                challenge_b64url: challenge.clone(),
                rp_id: self.rp_id.clone(),
                expires_at_ms: now_ms.saturating_add(REGISTRATION_TTL_MS),
            },
        );

        RegistrationStartResponse {
            challenge_id,
            challenge,
            rp: serde_json::json!({
                "name": "Meridian",
                "id": self.rp_id,
            }),
            user: serde_json::json!({
                "id": URL_SAFE_NO_PAD.encode(b"meridian-owner"),
                "name": "owner@meridian.local",
                "displayName": "Meridian Owner",
            }),
            pub_key_cred_params: vec![serde_json::json!({ "type": "public-key", "alg": -7 })],
            authenticator_selection: serde_json::json!({
                "residentKey": "preferred",
                "userVerification": "required",
            }),
            timeout: REGISTRATION_TTL_MS as u64,
            attestation: "none",
        }
    }

    pub fn finish_registration(
        &self,
        storage: &Storage,
        req: RegistrationFinishRequest,
        now_ms: TimestampMs,
    ) -> Result<WebAuthnCredentialRecord, WebAuthnError> {
        let pending = self
            .pending_reg
            .lock()
            .expect("reg lock poisoned")
            .remove(&req.challenge_id)
            .ok_or(WebAuthnError::ChallengeNotFound)?;
        if now_ms > pending.expires_at_ms {
            return Err(WebAuthnError::ChallengeExpired);
        }

        let cd_bytes = decode_b64(&req.client_data_json_b64)
            .map_err(|e| WebAuthnError::InvalidClientData(e.to_string()))?;
        let cd: ClientData = serde_json::from_slice(&cd_bytes)
            .map_err(|e| WebAuthnError::InvalidClientData(e.to_string()))?;
        if cd.kind != "webauthn.create" {
            return Err(WebAuthnError::InvalidClientData(format!(
                "unexpected type '{}'",
                cd.kind
            )));
        }
        if !ct_str_eq(&cd.challenge, &pending.challenge_b64url) {
            return Err(WebAuthnError::InvalidClientData(
                "challenge mismatch".into(),
            ));
        }
        self.verify_origin(&cd.origin, &pending.rp_id)?;

        // Extract uncompressed 65-byte P-256 public key (SPKI -> attestationObject COSE -> raw SEC1)
        let sec1_bytes = if let Some(ref spki_b64) = req.public_key_spki_b64 {
            let der = decode_b64(spki_b64)
                .map_err(|e| WebAuthnError::InvalidPublicKey(format!("spki base64: {e}")))?;
            let pk = PublicKey::from_public_key_der(&der)
                .map_err(|e| WebAuthnError::InvalidPublicKey(format!("spki der: {e}")))?;
            pk.to_sec1_point(false).as_bytes().to_vec()
        } else if let Some(ref att_b64) = req.attestation_object_b64 {
            let att_bytes = decode_b64(att_b64)
                .map_err(|e| WebAuthnError::InvalidPublicKey(format!("attestation base64: {e}")))?;
            extract_p256_sec1_from_attestation_object(&att_bytes, &pending.rp_id)?
        } else if let Some(ref raw_b64) = req.public_key_sec1_b64 {
            decode_b64(raw_b64)
                .map_err(|e| WebAuthnError::InvalidPublicKey(format!("sec1 base64: {e}")))?
        } else {
            return Err(WebAuthnError::InvalidPublicKey(
                "missing public_key_spki_b64, attestation_object_b64, or public_key_sec1_b64"
                    .into(),
            ));
        };

        // Validate it is a genuine NIST P-256 curve point
        let _vk = VerifyingKey::from_sec1_bytes(&sec1_bytes)
            .map_err(|e| WebAuthnError::InvalidPublicKey(format!("invalid P-256 key: {e}")))?;

        let record = WebAuthnCredentialRecord {
            credential_id: req.credential_id.trim().to_string(),
            device_label: if req.device_label.trim().is_empty() {
                "Passkey".to_string()
            } else {
                req.device_label.trim().to_string()
            },
            rp_id: pending.rp_id,
            public_key_sec1_b64: URL_SAFE_NO_PAD.encode(&sec1_bytes),
            sign_count: 0,
            created_at_ms: now_ms,
            last_used_at_ms: None,
        };
        storage.insert_webauthn_credential(&record)?;
        Ok(record)
    }

    /// Starts a WebAuthn step-up ceremony whose challenge cryptographically binds
    /// a fresh nonce + `intent_id` + `payload_blake3` (docs/DESIGN.md §9.5).
    pub fn start_stepup(
        &self,
        storage: &Storage,
        intent_id: OutboxIntentId,
        payload_blake3: CasHash,
        revision: u32,
        now_ms: TimestampMs,
    ) -> Result<StepUpStartResponse, WebAuthnError> {
        let creds = storage.list_webauthn_credentials()?;
        let allow_credentials: Vec<serde_json::Value> = creds
            .iter()
            .map(|c| {
                serde_json::json!({
                    "type": "public-key",
                    "id": c.credential_id,
                })
            })
            .collect();

        let challenge_id = Ulid::new().to_string();
        let nonce = random_32_bytes(b"meridian.webauthn.stepup.nonce");
        let mut h = blake3::Hasher::new();
        h.update(b"meridian.webauthn.stepup.v1\0");
        h.update(&nonce);
        h.update(&intent_id.as_bytes());
        h.update(payload_blake3.as_bytes());
        h.update(&revision.to_be_bytes());
        let challenge = URL_SAFE_NO_PAD.encode(h.finalize().as_bytes());

        let mut map = self.pending_stepup.lock().expect("stepup lock poisoned");
        map.retain(|_, v| v.expires_at_ms > now_ms);
        map.insert(
            challenge_id.clone(),
            PendingStepUp {
                intent_id,
                payload_blake3,
                revision,
                challenge_b64url: challenge.clone(),
                rp_id: self.rp_id.clone(),
                expires_at_ms: now_ms.saturating_add(STEPUP_CHALLENGE_TTL_MS),
            },
        );

        Ok(StepUpStartResponse {
            challenge_id,
            challenge,
            rp_id: self.rp_id.clone(),
            allow_credentials,
            user_verification: "required",
            timeout: STEPUP_CHALLENGE_TTL_MS as u64,
            intent_id,
            payload_blake3: payload_blake3.to_hex(),
            revision,
        })
    }

    /// Verifies a signed WebAuthn P-256 assertion against the stored credential and payload-bound
    /// challenge, minting a single-use `stepup_token`.
    pub fn finish_stepup(
        &self,
        storage: &Storage,
        req: StepUpFinishRequest,
        now_ms: TimestampMs,
    ) -> Result<StepUpFinishResponse, WebAuthnError> {
        let pending = self
            .pending_stepup
            .lock()
            .expect("stepup lock poisoned")
            .remove(&req.challenge_id)
            .ok_or(WebAuthnError::ChallengeNotFound)?;
        if now_ms > pending.expires_at_ms {
            return Err(WebAuthnError::ChallengeExpired);
        }

        let cred = storage
            .get_webauthn_credential(&req.credential_id)?
            .ok_or_else(|| WebAuthnError::UnknownCredential(req.credential_id.clone()))?;

        // 1. Validate clientDataJSON
        let cd_bytes = decode_b64(&req.client_data_json_b64)
            .map_err(|e| WebAuthnError::InvalidClientData(e.to_string()))?;
        let cd: ClientData = serde_json::from_slice(&cd_bytes)
            .map_err(|e| WebAuthnError::InvalidClientData(e.to_string()))?;
        if cd.kind != "webauthn.get" {
            return Err(WebAuthnError::InvalidClientData(format!(
                "unexpected type '{}'",
                cd.kind
            )));
        }
        if !ct_str_eq(&cd.challenge, &pending.challenge_b64url) {
            return Err(WebAuthnError::InvalidClientData(
                "challenge mismatch".into(),
            ));
        }
        self.verify_origin(&cd.origin, &pending.rp_id)?;

        // 2. Validate authenticatorData (rpIdHash, UP/UV flags, signCount)
        let auth_data = decode_b64(&req.authenticator_data_b64)
            .map_err(|e| WebAuthnError::InvalidAuthenticatorData(e.to_string()))?;
        if auth_data.len() < 37 {
            return Err(WebAuthnError::InvalidAuthenticatorData(
                "authenticatorData shorter than 37 bytes".into(),
            ));
        }
        let expected_rp_hash = Sha256::digest(pending.rp_id.as_bytes());
        if auth_data[0..32]
            .ct_eq(expected_rp_hash.as_slice())
            .unwrap_u8()
            != 1
        {
            return Err(WebAuthnError::InvalidAuthenticatorData(
                "rpIdHash mismatch".into(),
            ));
        }
        let flags = auth_data[32];
        if (flags & 0x01) == 0 {
            return Err(WebAuthnError::InvalidAuthenticatorData(
                "User Present (UP) flag not set".into(),
            ));
        }
        if (flags & 0x04) == 0 {
            return Err(WebAuthnError::InvalidAuthenticatorData(
                "User Verified (UV) flag not set".into(),
            ));
        }
        let sign_count =
            u32::from_be_bytes([auth_data[33], auth_data[34], auth_data[35], auth_data[36]]);
        if (sign_count > 0 || cred.sign_count > 0) && sign_count <= cred.sign_count {
            return Err(WebAuthnError::InvalidAuthenticatorData(format!(
                "signCount rollback detected ({sign_count} <= {})",
                cred.sign_count
            )));
        }

        // 3. Verify ECDSA P-256 signature over (authenticatorData || SHA256(clientDataJSON))
        let sec1 = decode_b64(&cred.public_key_sec1_b64)
            .map_err(|e| WebAuthnError::InvalidPublicKey(e.to_string()))?;
        let vk = VerifyingKey::from_sec1_bytes(&sec1)
            .map_err(|e| WebAuthnError::InvalidPublicKey(e.to_string()))?;

        let sig_bytes =
            decode_b64(&req.signature_b64).map_err(|_| WebAuthnError::InvalidSignature)?;
        let sig = Signature::from_der(&sig_bytes)
            .or_else(|_| Signature::from_slice(&sig_bytes))
            .map_err(|_| WebAuthnError::InvalidSignature)?;

        let cd_hash = Sha256::digest(&cd_bytes);
        let mut signed_payload = Vec::with_capacity(auth_data.len() + 32);
        signed_payload.extend_from_slice(&auth_data);
        signed_payload.extend_from_slice(&cd_hash);

        vk.verify(&signed_payload, &sig)
            .map_err(|_| WebAuthnError::InvalidSignature)?;

        storage.update_webauthn_sign_count(&cred.credential_id, sign_count, now_ms)?;

        // 4. Mint single-use stepup_token bound strictly to (intent_id, payload_blake3, revision)
        let stepup_token = URL_SAFE_NO_PAD.encode(random_32_bytes(b"meridian.stepup.token"));
        let expires_at_ms = now_ms.saturating_add(STEPUP_TOKEN_TTL_MS);
        let mut tokens = self.verified_tokens.lock().expect("tokens lock poisoned");
        tokens.retain(|_, v| v.expires_at_ms > now_ms);
        tokens.insert(
            stepup_token.clone(),
            VerifiedStepUp {
                intent_id: pending.intent_id,
                payload_blake3: pending.payload_blake3,
                revision: pending.revision,
                expires_at_ms,
            },
        );

        Ok(StepUpFinishResponse {
            verified: true,
            stepup_token,
            intent_id: pending.intent_id,
            payload_blake3: pending.payload_blake3.to_hex(),
            revision: pending.revision,
            expires_at_ms,
        })
    }

    /// Consumes a verified single-use `stepup_token` and asserts it matches the exact
    /// `(intent_id, payload_blake3, revision)` being approved.
    pub fn consume_stepup_token(
        &self,
        token: &str,
        intent_id: OutboxIntentId,
        payload_blake3: CasHash,
        revision: u32,
        now_ms: TimestampMs,
    ) -> Result<(), WebAuthnError> {
        let verified = self
            .verified_tokens
            .lock()
            .expect("tokens lock poisoned")
            .remove(token)
            .ok_or(WebAuthnError::ChallengeNotFound)?;
        if now_ms > verified.expires_at_ms {
            return Err(WebAuthnError::ChallengeExpired);
        }
        if verified.intent_id != intent_id
            || verified.payload_blake3 != payload_blake3
            || verified.revision != revision
        {
            return Err(WebAuthnError::PayloadBindingMismatch);
        }
        Ok(())
    }

    fn verify_origin(&self, origin: &str, rp_id: &str) -> Result<(), WebAuthnError> {
        if let Some(ref allowed) = self.allowed_origin {
            if origin == allowed {
                return Ok(());
            }
            return Err(WebAuthnError::InvalidClientData(format!(
                "origin '{origin}' does not match configured '{allowed}'"
            )));
        }
        let parsed = url::Url::parse(origin)
            .map_err(|e| WebAuthnError::InvalidClientData(format!("invalid origin url: {e}")))?;
        let host = parsed.host_str().unwrap_or("");
        let valid = host == rp_id
            || (rp_id == "localhost" && matches!(host, "localhost" | "127.0.0.1" | "::1"));
        if !valid {
            return Err(WebAuthnError::InvalidClientData(format!(
                "origin host '{host}' does not match rp_id '{rp_id}'"
            )));
        }
        Ok(())
    }
}

/// Parses a WebAuthn CBOR `attestationObject`, extracts `authData`, and decodes the COSE EC2 P-256
/// public key (`-2` = x, `-3` = y) into an uncompressed 65-byte SEC1 point (`0x04 || x || y`).
fn extract_p256_sec1_from_attestation_object(
    att_bytes: &[u8],
    rp_id: &str,
) -> Result<Vec<u8>, WebAuthnError> {
    let val: CborValue = ciborium::from_reader(att_bytes)
        .map_err(|e| WebAuthnError::InvalidPublicKey(format!("attestation CBOR: {e}")))?;
    let map = val.as_map().ok_or_else(|| {
        WebAuthnError::InvalidPublicKey("attestationObject not a CBOR map".into())
    })?;

    let auth_data = map
        .iter()
        .find_map(|(k, v)| {
            if k.as_text() == Some("authData") {
                v.as_bytes()
            } else {
                None
            }
        })
        .ok_or_else(|| WebAuthnError::InvalidPublicKey("missing authData in attestation".into()))?;

    if auth_data.len() < 55 {
        return Err(WebAuthnError::InvalidAuthenticatorData(
            "attestation authData too short".into(),
        ));
    }
    let expected_rp_hash = Sha256::digest(rp_id.as_bytes());
    if auth_data[0..32]
        .ct_eq(expected_rp_hash.as_slice())
        .unwrap_u8()
        != 1
    {
        return Err(WebAuthnError::InvalidAuthenticatorData(
            "attestation rpIdHash mismatch".into(),
        ));
    }
    let flags = auth_data[32];
    if (flags & 0x40) == 0 {
        return Err(WebAuthnError::InvalidAuthenticatorData(
            "AT (attested credential data) flag missing".into(),
        ));
    }
    // authData layout: rpIdHash(32) | flags(1) | signCount(4) | aaguid(16) | credIdLen(2) | credId(L) | coseKey(...)
    let cred_id_len = u16::from_be_bytes([auth_data[53], auth_data[54]]) as usize;
    let cose_offset = 55 + cred_id_len;
    if auth_data.len() <= cose_offset {
        return Err(WebAuthnError::InvalidPublicKey(
            "missing COSE public key bytes".into(),
        ));
    }
    let cose_val: CborValue = ciborium::from_reader(&auth_data[cose_offset..])
        .map_err(|e| WebAuthnError::InvalidPublicKey(format!("COSE key CBOR: {e}")))?;
    let cose_map = cose_val
        .as_map()
        .ok_or_else(|| WebAuthnError::InvalidPublicKey("COSE key not a map".into()))?;

    let mut x_bytes: Option<&[u8]> = None;
    let mut y_bytes: Option<&[u8]> = None;
    for (k, v) in cose_map {
        if let Some(int) = k.as_integer() {
            let n: i128 = int.into();
            if n == -2 {
                x_bytes = v.as_bytes().map(|b| b.as_slice());
            } else if n == -3 {
                y_bytes = v.as_bytes().map(|b| b.as_slice());
            }
        }
    }
    let (Some(x), Some(y)) = (x_bytes, y_bytes) else {
        return Err(WebAuthnError::InvalidPublicKey(
            "COSE P-256 key missing x (-2) or y (-3) coordinates".into(),
        ));
    };
    if x.len() != 32 || y.len() != 32 {
        return Err(WebAuthnError::InvalidPublicKey(
            "COSE P-256 coordinates must be 32 bytes each".into(),
        ));
    }
    let mut sec1 = Vec::with_capacity(65);
    sec1.push(0x04);
    sec1.extend_from_slice(x);
    sec1.extend_from_slice(y);
    Ok(sec1)
}

fn decode_b64(raw: &str) -> Result<Vec<u8>, base64::DecodeError> {
    let trimmed = raw.trim().trim_end_matches('=');
    URL_SAFE_NO_PAD
        .decode(trimmed)
        .or_else(|_| base64::engine::general_purpose::STANDARD_NO_PAD.decode(trimmed))
}

fn ct_str_eq(a: &str, b: &str) -> bool {
    a.as_bytes().ct_eq(b.as_bytes()).unwrap_u8() == 1
}

fn random_32_bytes(domain: &[u8]) -> [u8; 32] {
    let mut h = blake3::Hasher::new();
    h.update(domain);
    h.update(&Ulid::new().to_bytes());
    h.update(&Ulid::new().to_bytes());
    *h.finalize().as_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;
    use p256::ecdsa::SigningKey;
    use p256::ecdsa::signature::Signer;
    use p256::elliptic_curve::Generate;
    use tempfile::tempdir;

    #[test]
    fn real_p256_webauthn_register_and_payload_bound_stepup_verification() {
        let dir = tempdir().unwrap();
        let storage = Storage::open(dir.path()).unwrap();
        let mgr = WebAuthnManager::new("localhost".into(), None);
        let now = 1_766_700_000_000;

        // 1. Register a real P-256 authenticator keypair
        let sk = SigningKey::generate();
        let pub_sec1 = sk.verifying_key().to_sec1_point(false).as_bytes().to_vec();

        let start_reg = mgr.start_registration(now);
        let reg_cd = serde_json::json!({
            "type": "webauthn.create",
            "challenge": start_reg.challenge,
            "origin": "http://127.0.0.1:8787"
        })
        .to_string();
        let cred = mgr
            .finish_registration(
                &storage,
                RegistrationFinishRequest {
                    challenge_id: start_reg.challenge_id,
                    credential_id: "cred-iphone-faceid".into(),
                    device_label: "iPhone Face ID".into(),
                    client_data_json_b64: URL_SAFE_NO_PAD.encode(reg_cd.as_bytes()),
                    attestation_object_b64: None,
                    public_key_spki_b64: None,
                    public_key_sec1_b64: Some(URL_SAFE_NO_PAD.encode(&pub_sec1)),
                },
                now + 500,
            )
            .unwrap();
        assert_eq!(cred.credential_id, "cred-iphone-faceid");

        // 2. Start step-up bound to exact (intent_id, payload_blake3, rev=1)
        let intent_id = OutboxIntentId::from_parts(now as u64, 10);
        let payload_hash = CasHash::from_bytes(br#"{"env":"prod"}"#);
        let stepup = mgr
            .start_stepup(&storage, intent_id, payload_hash, 1, now + 1_000)
            .unwrap();

        // Build genuine authenticatorData (rpIdHash || flags(UP|UV) || signCount=1)
        let mut auth_data = Vec::new();
        auth_data.extend_from_slice(&Sha256::digest(b"localhost"));
        auth_data.push(0x05); // UP | UV
        auth_data.extend_from_slice(&1u32.to_be_bytes());

        let get_cd = serde_json::json!({
            "type": "webauthn.get",
            "challenge": stepup.challenge,
            "origin": "http://127.0.0.1:8787"
        })
        .to_string();
        let mut to_sign = auth_data.clone();
        to_sign.extend_from_slice(&Sha256::digest(get_cd.as_bytes()));
        let sig: Signature = sk.sign(&to_sign);
        let sig_der = sig.to_der();

        let fin = mgr
            .finish_stepup(
                &storage,
                StepUpFinishRequest {
                    challenge_id: stepup.challenge_id,
                    credential_id: "cred-iphone-faceid".into(),
                    client_data_json_b64: URL_SAFE_NO_PAD.encode(get_cd.as_bytes()),
                    authenticator_data_b64: URL_SAFE_NO_PAD.encode(&auth_data),
                    signature_b64: URL_SAFE_NO_PAD.encode(sig_der.as_bytes()),
                },
                now + 2_000,
            )
            .unwrap();
        assert!(fin.verified);

        // Consuming token with WRONG payload hash MUST fail!
        let wrong_hash = CasHash::from_bytes(br#"{"env":"staging"}"#);
        assert!(matches!(
            mgr.consume_stepup_token(&fin.stepup_token, intent_id, wrong_hash, 1, now + 2_500),
            Err(WebAuthnError::PayloadBindingMismatch)
        ));

        // Issue fresh token and verify exact hash succeeds once, and replay fails!
        let stepup2 = mgr
            .start_stepup(&storage, intent_id, payload_hash, 1, now + 3_000)
            .unwrap();
        let mut auth_data2 = Vec::new();
        auth_data2.extend_from_slice(&Sha256::digest(b"localhost"));
        auth_data2.push(0x05);
        auth_data2.extend_from_slice(&2u32.to_be_bytes());
        let get_cd2 = serde_json::json!({
            "type": "webauthn.get",
            "challenge": stepup2.challenge,
            "origin": "http://localhost:8787"
        })
        .to_string();
        let mut to_sign2 = auth_data2.clone();
        to_sign2.extend_from_slice(&Sha256::digest(get_cd2.as_bytes()));
        let sig2: Signature = sk.sign(&to_sign2);

        let fin2 = mgr
            .finish_stepup(
                &storage,
                StepUpFinishRequest {
                    challenge_id: stepup2.challenge_id,
                    credential_id: "cred-iphone-faceid".into(),
                    client_data_json_b64: URL_SAFE_NO_PAD.encode(get_cd2.as_bytes()),
                    authenticator_data_b64: URL_SAFE_NO_PAD.encode(&auth_data2),
                    signature_b64: URL_SAFE_NO_PAD.encode(sig2.to_der().as_bytes()),
                },
                now + 3_500,
            )
            .unwrap();

        mgr.consume_stepup_token(&fin2.stepup_token, intent_id, payload_hash, 1, now + 4_000)
            .unwrap();
        // Replay of single-use token MUST fail!
        assert!(matches!(
            mgr.consume_stepup_token(&fin2.stepup_token, intent_id, payload_hash, 1, now + 4_100),
            Err(WebAuthnError::ChallengeNotFound)
        ));
    }

    #[test]
    fn finish_stepup_rejects_presence_only_assertion_without_uv_flag() {
        let dir = tempdir().unwrap();
        let storage = Storage::open(dir.path()).unwrap();
        let mgr = WebAuthnManager::new("localhost".into(), None);
        let now = 1_766_700_000_000;

        let sk = SigningKey::generate();
        let pub_sec1 = sk.verifying_key().to_sec1_point(false).as_bytes().to_vec();

        let start_reg = mgr.start_registration(now);
        let reg_cd = serde_json::json!({
            "type": "webauthn.create",
            "challenge": start_reg.challenge,
            "origin": "http://localhost:8787"
        })
        .to_string();
        mgr.finish_registration(
            &storage,
            RegistrationFinishRequest {
                challenge_id: start_reg.challenge_id,
                credential_id: "cred-up-only".into(),
                device_label: "Touch Key".into(),
                client_data_json_b64: URL_SAFE_NO_PAD.encode(reg_cd.as_bytes()),
                attestation_object_b64: None,
                public_key_spki_b64: None,
                public_key_sec1_b64: Some(URL_SAFE_NO_PAD.encode(&pub_sec1)),
            },
            now + 500,
        )
        .unwrap();

        let intent_id = OutboxIntentId::from_parts(now as u64, 42);
        let payload_hash = CasHash::from_bytes(br#"{"action":"deploy"}"#);
        let stepup = mgr
            .start_stepup(&storage, intent_id, payload_hash, 1, now + 1_000)
            .unwrap();

        // Presence-only assertion: UP (0x01) set, UV (0x04) NOT set, valid signature
        let mut auth_data = Vec::new();
        auth_data.extend_from_slice(&Sha256::digest(b"localhost"));
        auth_data.push(0x01); // UP only, missing UV
        auth_data.extend_from_slice(&1u32.to_be_bytes());

        let get_cd = serde_json::json!({
            "type": "webauthn.get",
            "challenge": stepup.challenge,
            "origin": "http://localhost:8787"
        })
        .to_string();
        let mut to_sign = auth_data.clone();
        to_sign.extend_from_slice(&Sha256::digest(get_cd.as_bytes()));
        let sig: Signature = sk.sign(&to_sign);

        let err = mgr
            .finish_stepup(
                &storage,
                StepUpFinishRequest {
                    challenge_id: stepup.challenge_id,
                    credential_id: "cred-up-only".into(),
                    client_data_json_b64: URL_SAFE_NO_PAD.encode(get_cd.as_bytes()),
                    authenticator_data_b64: URL_SAFE_NO_PAD.encode(&auth_data),
                    signature_b64: URL_SAFE_NO_PAD.encode(sig.to_der().as_bytes()),
                },
                now + 2_000,
            )
            .expect_err("presence-only assertion without UV flag must be rejected");
        match err {
            WebAuthnError::InvalidAuthenticatorData(msg) => {
                assert!(
                    msg.contains("User Verified") || msg.contains("UV"),
                    "unexpected error message: {msg}"
                );
            }
            other => panic!("expected InvalidAuthenticatorData, got {other:?}"),
        }

        // Credential sign_count must not advance on rejected assertion
        let stored = storage
            .get_webauthn_credential("cred-up-only")
            .unwrap()
            .unwrap();
        assert_eq!(stored.sign_count, 0);
    }
}
