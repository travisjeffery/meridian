use aes_gcm::aead::Aead;
use aes_gcm::{Aes128Gcm, KeyInit, Nonce};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hkdf::Hkdf;
use meridian_types::NotificationUrgency;
use p256::ecdh::EphemeralSecret;
use p256::ecdsa::signature::Signer;
use p256::ecdsa::{Signature, SigningKey};
use p256::elliptic_curve::Generate;
use p256::elliptic_curve::sec1::ToSec1Point;
use p256::{PublicKey, SecretKey};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use thiserror::Error;
use url::Url;

const RECORD_SIZE: u32 = 4096;

#[derive(Debug, Error)]
pub enum WebPushError {
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid vapid key: {0}")]
    VapidKey(String),
    #[error("invalid subscriber key: {0}")]
    SubscriberKey(String),
    #[error("encryption error: {0}")]
    Crypto(String),
    #[error("invalid push endpoint url: {0}")]
    Url(#[from] url::ParseError),
    #[error("http error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("push endpoint rejected request with HTTP {status}: {body}")]
    EndpointRejected { status: u16, body: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PushSubscriptionTarget {
    pub sub_id: String,
    pub endpoint: String,
    pub p256dh_b64: String,
    pub auth_b64: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WebPushPayload {
    pub title: String,
    pub body: String,
    pub urgency: String,
    pub route: String,
    pub tag: String,
}

/// Pure-Rust RFC 8030 / RFC 8291 (`aes128gcm`) / RFC 8292 (VAPID ES256) Web Push sender
/// supporting iPhone Safari Home Screen PWAs and modern browsers over Tailscale HTTPS.
#[derive(Clone)]
pub struct WebPushClient {
    signing_key: SigningKey,
    public_key_uncompressed: Vec<u8>,
    subject: String,
    http: reqwest::Client,
}

impl std::fmt::Debug for WebPushClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebPushClient")
            .field("vapid_public_key", &self.vapid_public_key_b64url())
            .field("subject", &self.subject)
            .finish()
    }
}

impl WebPushClient {
    /// Loads or generates a persistent P-256 VAPID keypair at `key_path` (`0600` on Unix).
    /// Key material is NEVER stored in SQLite or logged.
    pub fn load_or_generate(key_path: &Path, subject: String) -> Result<Self, WebPushError> {
        let secret_bytes: [u8; 32] = if key_path.exists() {
            let raw = std::fs::read_to_string(key_path)?;
            let decoded = URL_SAFE_NO_PAD
                .decode(raw.trim())
                .map_err(|e| WebPushError::VapidKey(e.to_string()))?;
            decoded
                .try_into()
                .map_err(|_| WebPushError::VapidKey("expected 32-byte P-256 scalar".into()))?
        } else {
            if let Some(parent) = key_path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let generated = random_p256_secret_key();
            let raw_bytes: [u8; 32] = generated.to_bytes().into();
            let encoded = URL_SAFE_NO_PAD.encode(raw_bytes);
            std::fs::write(key_path, encoded)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(key_path, std::fs::Permissions::from_mode(0o600))?;
            }
            raw_bytes
        };

        Self::from_secret_bytes(&secret_bytes, subject)
    }

    pub fn from_secret_bytes(
        secret_bytes: &[u8; 32],
        subject: String,
    ) -> Result<Self, WebPushError> {
        let signing_key = SigningKey::from_bytes(secret_bytes.into())
            .map_err(|e| WebPushError::VapidKey(e.to_string()))?;
        let public_key_uncompressed = signing_key
            .verifying_key()
            .to_sec1_point(false)
            .as_bytes()
            .to_vec();
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .connect_timeout(Duration::from_secs(5))
            .build()?;

        Ok(Self {
            signing_key,
            public_key_uncompressed,
            subject,
            http,
        })
    }

    /// Returns the 65-byte uncompressed P-256 VAPID applicationServerKey encoded as base64url
    /// for `PushManager.subscribe({ applicationServerKey })` on iPhone Safari.
    pub fn vapid_public_key_b64url(&self) -> String {
        URL_SAFE_NO_PAD.encode(&self.public_key_uncompressed)
    }

    /// Builds an RFC 8292 VAPID ES256 Authorization header (`vapid t=<jwt>, k=<pub>`).
    pub fn build_vapid_authorization(
        &self,
        endpoint: &str,
        now_secs: u64,
    ) -> Result<String, WebPushError> {
        let url = Url::parse(endpoint)?;
        let scheme = url.scheme();
        let host = url
            .host_str()
            .ok_or_else(|| WebPushError::VapidKey("push endpoint missing host".into()))?;
        let aud = match url.port() {
            Some(p) => format!("{scheme}://{host}:{p}"),
            None => format!("{scheme}://{host}"),
        };
        let exp = now_secs.saturating_add(12 * 3600);

        let header_json = serde_json::json!({ "typ": "JWT", "alg": "ES256" }).to_string();
        let claims_json = serde_json::json!({
            "aud": aud,
            "exp": exp,
            "sub": self.subject,
        })
        .to_string();

        let signing_input = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(header_json.as_bytes()),
            URL_SAFE_NO_PAD.encode(claims_json.as_bytes())
        );

        let sig: Signature = self.signing_key.sign(signing_input.as_bytes());
        let jwt = format!("{signing_input}.{}", URL_SAFE_NO_PAD.encode(sig.to_bytes()));
        Ok(format!(
            "vapid t={jwt}, k={}",
            self.vapid_public_key_b64url()
        ))
    }

    /// Encrypts `plaintext` according to RFC 8291 (`aes128gcm`) using ECDH P-256 + HKDF-SHA256 + AES-128-GCM.
    pub fn encrypt_aes128gcm(
        &self,
        p256dh_b64: &str,
        auth_b64: &str,
        plaintext: &[u8],
    ) -> Result<Vec<u8>, WebPushError> {
        let salt = random_16_bytes();
        let eph = EphemeralSecret::generate();
        encrypt_aes128gcm_with_ephemeral(p256dh_b64, auth_b64, plaintext, &salt, eph)
    }

    /// Sends an encrypted Web Push message to a subscriber endpoint (e.g. `web.push.apple.com`).
    pub async fn send_push(
        &self,
        sub: &PushSubscriptionTarget,
        payload: &WebPushPayload,
        urgency: NotificationUrgency,
    ) -> Result<(), WebPushError> {
        let json_bytes = serde_json::to_vec(payload)
            .map_err(|e| WebPushError::Crypto(format!("serialize payload: {e}")))?;
        let ciphertext = self.encrypt_aes128gcm(&sub.p256dh_b64, &sub.auth_b64, &json_bytes)?;

        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let auth_header = self.build_vapid_authorization(&sub.endpoint, now_secs)?;

        let http_urgency = match urgency {
            NotificationUrgency::P0Critical => "high",
            NotificationUrgency::P1Action => "normal",
            NotificationUrgency::P2Digest => "low",
            NotificationUrgency::P3Silent => "very-low",
        };

        let resp = self
            .http
            .post(&sub.endpoint)
            .header("Authorization", auth_header)
            .header("Content-Encoding", "aes128gcm")
            .header("Content-Type", "application/octet-stream")
            .header("TTL", "86400")
            .header("Urgency", http_urgency)
            .body(ciphertext)
            .send()
            .await?;

        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(WebPushError::EndpointRejected {
                status: status.as_u16(),
                body,
            });
        }
        Ok(())
    }
}

fn encrypt_aes128gcm_with_ephemeral(
    p256dh_b64: &str,
    auth_b64: &str,
    plaintext: &[u8],
    salt: &[u8; 16],
    as_secret: EphemeralSecret,
) -> Result<Vec<u8>, WebPushError> {
    let ua_pub_bytes = decode_b64_flexible(p256dh_b64)
        .map_err(|e| WebPushError::SubscriberKey(format!("p256dh base64: {e}")))?;
    let auth_secret = decode_b64_flexible(auth_b64)
        .map_err(|e| WebPushError::SubscriberKey(format!("auth base64: {e}")))?;
    if auth_secret.len() != 16 {
        return Err(WebPushError::SubscriberKey(format!(
            "expected 16-byte auth secret, got {}",
            auth_secret.len()
        )));
    }

    let ua_public = PublicKey::from_sec1_bytes(&ua_pub_bytes)
        .map_err(|e| WebPushError::SubscriberKey(format!("invalid P-256 public key: {e}")))?;
    let ua_pub_uncompressed = ua_public.to_sec1_point(false);
    let ua_pub_raw = ua_pub_uncompressed.as_bytes();
    if ua_pub_raw.len() != 65 {
        return Err(WebPushError::SubscriberKey(
            "expected 65-byte uncompressed P-256 point".into(),
        ));
    }

    let as_pub = PublicKey::from(&as_secret);
    let as_pub_uncompressed = as_pub.to_sec1_point(false);
    let as_pub_raw = as_pub_uncompressed.as_bytes();

    let shared = as_secret.diffie_hellman(&ua_public);
    let ecdh_secret = shared.raw_secret_bytes();

    // RFC 8291 §3.3 Key Derivation
    let mut key_info = Vec::with_capacity(14 + 65 + 65);
    key_info.extend_from_slice(b"WebPush: info\0");
    key_info.extend_from_slice(ua_pub_raw);
    key_info.extend_from_slice(as_pub_raw);

    let hk_auth = Hkdf::<Sha256>::new(Some(&auth_secret), ecdh_secret.as_slice());
    let mut ikm = [0u8; 32];
    hk_auth
        .expand(&key_info, &mut ikm)
        .map_err(|e| WebPushError::Crypto(format!("hkdf ikm: {e}")))?;

    let hk_msg = Hkdf::<Sha256>::new(Some(salt), &ikm);
    let mut cek = [0u8; 16];
    let mut nonce_bytes = [0u8; 12];
    hk_msg
        .expand(b"Content-Encoding: aes128gcm\0", &mut cek)
        .map_err(|e| WebPushError::Crypto(format!("hkdf cek: {e}")))?;
    hk_msg
        .expand(b"Content-Encoding: nonce\0", &mut nonce_bytes)
        .map_err(|e| WebPushError::Crypto(format!("hkdf nonce: {e}")))?;

    // RFC 8188 final record delimiter (0x02)
    let mut record = Vec::with_capacity(plaintext.len() + 1);
    record.extend_from_slice(plaintext);
    record.push(0x02);

    let cipher = Aes128Gcm::new(&cek.into());
    let nonce = Nonce::from(nonce_bytes);
    let ciphertext = cipher
        .encrypt(&nonce, record.as_ref())
        .map_err(|e| WebPushError::Crypto(format!("aes-128-gcm encrypt: {e}")))?;

    // RFC 8188 aes128gcm content-coding header: salt(16) || rs(4) || idlen(1) || keyid(65) || ciphertext
    let mut body = Vec::with_capacity(16 + 4 + 1 + as_pub_raw.len() + ciphertext.len());
    body.extend_from_slice(salt);
    body.extend_from_slice(&RECORD_SIZE.to_be_bytes());
    body.push(as_pub_raw.len() as u8);
    body.extend_from_slice(as_pub_raw);
    body.extend_from_slice(&ciphertext);
    Ok(body)
}

fn decode_b64_flexible(raw: &str) -> Result<Vec<u8>, base64::DecodeError> {
    let trimmed = raw.trim().trim_end_matches('=');
    URL_SAFE_NO_PAD
        .decode(trimmed)
        .or_else(|_| base64::engine::general_purpose::STANDARD_NO_PAD.decode(trimmed))
}

fn random_p256_secret_key() -> SecretKey {
    SecretKey::generate()
}

fn random_16_bytes() -> [u8; 16] {
    // Combine ULID randomness + BLAKE3 KDF over OS-seeded key material for 16-byte nonce salt
    let u1 = ulid::Ulid::new().to_bytes();
    let u2 = ulid::Ulid::new().to_bytes();
    let mut h = blake3::Hasher::new();
    h.update(&u1);
    h.update(&u2);
    let out = h.finalize();
    let mut salt = [0u8; 16];
    salt.copy_from_slice(&out.as_bytes()[..16]);
    salt
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Router, body::Bytes, http::HeaderMap, routing::post};
    use p256::ecdsa::VerifyingKey;
    use p256::ecdsa::signature::Verifier;
    use std::sync::{Arc, Mutex};
    use tempfile::tempdir;

    /// Full RFC 8291 client-side decryptor proving our Web Push encryption is byte-for-byte valid.
    fn decrypt_aes128gcm_for_test(
        ua_secret: &SecretKey,
        auth_secret: &[u8; 16],
        body: &[u8],
    ) -> Vec<u8> {
        let salt = &body[0..16];
        let _rs = u32::from_be_bytes(body[16..20].try_into().unwrap());
        let idlen = body[20] as usize;
        assert_eq!(idlen, 65);
        let as_pub_raw = &body[21..21 + idlen];
        let ciphertext = &body[21 + idlen..];

        let as_public = PublicKey::from_sec1_bytes(as_pub_raw).unwrap();
        let ua_public = ua_secret.public_key();
        let ua_pub_uncompressed = ua_public.to_sec1_point(false);
        let ua_pub_raw = ua_pub_uncompressed.as_bytes();

        let shared =
            p256::ecdh::diffie_hellman(ua_secret.to_nonzero_scalar(), as_public.as_affine());
        let mut key_info = Vec::new();
        key_info.extend_from_slice(b"WebPush: info\0");
        key_info.extend_from_slice(ua_pub_raw);
        key_info.extend_from_slice(as_pub_raw);

        let hk_auth = Hkdf::<Sha256>::new(Some(auth_secret), shared.raw_secret_bytes().as_slice());
        let mut ikm = [0u8; 32];
        hk_auth.expand(&key_info, &mut ikm).unwrap();

        let hk_msg = Hkdf::<Sha256>::new(Some(salt), &ikm);
        let mut cek = [0u8; 16];
        let mut nonce_bytes = [0u8; 12];
        hk_msg
            .expand(b"Content-Encoding: aes128gcm\0", &mut cek)
            .unwrap();
        hk_msg
            .expand(b"Content-Encoding: nonce\0", &mut nonce_bytes)
            .unwrap();

        let cipher = Aes128Gcm::new(&cek.into());
        let mut plain = cipher
            .decrypt(&Nonce::from(nonce_bytes), ciphertext)
            .unwrap();
        // Strip trailing padding zeros and 0x02 delimiter
        while plain.last() == Some(&0x00) {
            plain.pop();
        }
        assert_eq!(plain.pop(), Some(0x02));
        plain
    }

    #[tokio::test]
    async fn webpush_rfc8291_encryption_and_rfc8292_vapid_roundtrip() {
        let tmp = tempdir().unwrap();
        let key_path = tmp.path().join("vapid.key");
        let client =
            WebPushClient::load_or_generate(&key_path, "mailto:test@meridian.local".into())
                .unwrap();

        // Reloading returns identical public key
        let reloaded =
            WebPushClient::load_or_generate(&key_path, "mailto:test@meridian.local".into())
                .unwrap();
        assert_eq!(
            client.vapid_public_key_b64url(),
            reloaded.vapid_public_key_b64url()
        );

        // Create simulated iPhone Safari subscriber keypair + auth secret
        let ua_secret = SecretKey::generate();
        let ua_pub_b64 =
            URL_SAFE_NO_PAD.encode(ua_secret.public_key().to_sec1_point(false).as_bytes());
        let auth_secret = [0x42u8; 16];
        let auth_b64 = URL_SAFE_NO_PAD.encode(auth_secret);

        let captured: Arc<Mutex<Option<(String, String, Vec<u8>)>>> = Arc::new(Mutex::new(None));
        let cap_clone = captured.clone();
        let app = Router::new().route(
            "/push/iphone",
            post(move |headers: HeaderMap, body: Bytes| {
                let cap = cap_clone.clone();
                async move {
                    let auth = headers
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    let enc = headers
                        .get("content-encoding")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    *cap.lock().unwrap() = Some((auth, enc, body.to_vec()));
                    axum::http::StatusCode::CREATED
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let sub = PushSubscriptionTarget {
            sub_id: "sub-1".into(),
            endpoint: format!("http://{addr}/push/iphone"),
            p256dh_b64: ua_pub_b64,
            auth_b64,
        };
        let payload = WebPushPayload {
            title: "Approval Needed: slack.conversations_add_message".into(),
            body: "Draft rev 1 awaiting review".into(),
            urgency: "p1_action".into(),
            route: "/inbox/approval/01JH0000000000000000000001".into(),
            tag: "approval-1".into(),
        };

        client
            .send_push(&sub, &payload, NotificationUrgency::P1Action)
            .await
            .unwrap();

        let (auth_hdr, encoding, encrypted_body) = captured.lock().unwrap().clone().unwrap();
        assert_eq!(encoding, "aes128gcm");

        // 1. Verify RFC 8292 VAPID ES256 JWT signature cryptographically!
        assert!(auth_hdr.starts_with("vapid t="));
        let rest = auth_hdr.strip_prefix("vapid t=").unwrap();
        let (jwt, k_part) = rest.split_once(", k=").unwrap();
        assert_eq!(k_part, client.vapid_public_key_b64url());
        let jwt_parts: Vec<&str> = jwt.split('.').collect();
        assert_eq!(jwt_parts.len(), 3);
        let signing_input = format!("{}.{}", jwt_parts[0], jwt_parts[1]);
        let sig_bytes = URL_SAFE_NO_PAD.decode(jwt_parts[2]).unwrap();
        let sig = Signature::from_slice(&sig_bytes).unwrap();
        let pub_bytes = URL_SAFE_NO_PAD.decode(k_part).unwrap();
        let vk = VerifyingKey::from_sec1_bytes(&pub_bytes).unwrap();
        vk.verify(signing_input.as_bytes(), &sig).unwrap();

        // 2. Decrypt RFC 8291 aes128gcm payload and verify deep-link route intact!
        let plaintext = decrypt_aes128gcm_for_test(&ua_secret, &auth_secret, &encrypted_body);
        let decoded: WebPushPayload = serde_json::from_slice(&plaintext).unwrap();
        assert_eq!(decoded.title, payload.title);
        assert_eq!(decoded.route, "/inbox/approval/01JH0000000000000000000001");

        server.abort();
    }
}
