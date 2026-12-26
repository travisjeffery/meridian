import {
  finishWebAuthnRegister,
  startWebAuthnRegister,
  startWebAuthnStepUp,
  subscribeWebPush,
} from './api';
import type { StepUpAssertionPayload, WebAuthnCredentialRecord } from './types';

export function base64urlToBytes(b64url: string): Uint8Array<ArrayBuffer> {
  const padded = b64url.replace(/-/g, '+').replace(/_/g, '/');
  const padLen = (4 - (padded.length % 4)) % 4;
  const raw = atob(padded + '='.repeat(padLen));
  const buf = new ArrayBuffer(raw.length);
  const out = new Uint8Array(buf);
  for (let i = 0; i < raw.length; i++) {
    out[i] = raw.charCodeAt(i);
  }
  return out;
}

export function bytesToBase64url(bytes: ArrayBuffer | Uint8Array): string {
  const arr = bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes);
  let binary = '';
  for (let i = 0; i < arr.length; i++) {
    binary += String.fromCharCode(arr[i]);
  }
  return btoa(binary).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
}

export function webAuthnSupported(): boolean {
  return (
    typeof window !== 'undefined' &&
    typeof navigator !== 'undefined' &&
    Boolean(navigator.credentials) &&
    typeof window.PublicKeyCredential !== 'undefined'
  );
}

/** Registers a new passkey (iPhone Face ID / Touch ID / Security Key) for HighRisk step-up. */
export async function registerPasskey(deviceLabel = 'Meridian Passkey'): Promise<WebAuthnCredentialRecord> {
  if (!webAuthnSupported()) {
    throw new Error('WebAuthn passkeys are not available in this browser context.');
  }
  const opts = await startWebAuthnRegister();
  const credential = (await navigator.credentials.create({
    publicKey: {
      challenge: base64urlToBytes(opts.challenge),
      rp: opts.rp,
      user: {
        id: base64urlToBytes(opts.user.id),
        name: opts.user.name,
        displayName: opts.user.displayName,
      },
      pubKeyCredParams: opts.pubKeyCredParams,
      authenticatorSelection: opts.authenticatorSelection,
      timeout: opts.timeout,
      attestation: opts.attestation,
    },
  })) as PublicKeyCredential | null;

  if (!credential) {
    throw new Error('Passkey registration was cancelled.');
  }

  const resp = credential.response as AuthenticatorAttestationResponse & {
    getPublicKey?: () => ArrayBuffer | null;
  };
  const spki = typeof resp.getPublicKey === 'function' ? resp.getPublicKey() : null;

  return finishWebAuthnRegister({
    challenge_id: opts.challenge_id,
    credential_id: credential.id,
    device_label: deviceLabel,
    client_data_json_b64: bytesToBase64url(resp.clientDataJSON),
    attestation_object_b64: bytesToBase64url(resp.attestationObject),
    public_key_spki_b64: spki ? bytesToBase64url(spki) : undefined,
  });
}

/** Performs a WebAuthn passkey step-up bound cryptographically to `(intentId, payloadBlake3, revision)`. */
export async function performWebAuthnStepUp(
  intentId: string,
  expectedPayloadBlake3: string,
  revision: number,
): Promise<StepUpAssertionPayload> {
  if (!webAuthnSupported()) {
    throw new Error('WebAuthn passkeys are not available in this browser context.');
  }
  const opts = await startWebAuthnStepUp(intentId, expectedPayloadBlake3, revision);
  const assertion = (await navigator.credentials.get({
    publicKey: {
      challenge: base64urlToBytes(opts.challenge),
      rpId: opts.rpId,
      allowCredentials: opts.allowCredentials.map((c) => ({
        type: 'public-key',
        id: base64urlToBytes(c.id),
      })),
      userVerification: opts.userVerification,
      timeout: opts.timeout,
    },
  })) as PublicKeyCredential | null;

  if (!assertion) {
    throw new Error('Passkey verification was cancelled.');
  }
  const resp = assertion.response as AuthenticatorAssertionResponse;
  return {
    challenge_id: opts.challenge_id,
    credential_id: assertion.id,
    client_data_json_b64: bytesToBase64url(resp.clientDataJSON),
    authenticator_data_b64: bytesToBase64url(resp.authenticatorData),
    signature_b64: bytesToBase64url(resp.signature),
  };
}

/** Registers Service Worker and subscribes iPhone Safari / browser PWA to VAPID Web Push. */
export async function enableWebPushNotifications(vapidPublicKeyB64url: string): Promise<void> {
  if (
    typeof window === 'undefined' ||
    !('serviceWorker' in navigator) ||
    !('PushManager' in window)
  ) {
    throw new Error('Web Push requires a browser or iPhone Home Screen PWA with Service Worker support.');
  }
  const perm = await Notification.requestPermission();
  if (perm !== 'granted') {
    throw new Error('Notification permission was denied.');
  }
  const reg = await navigator.serviceWorker.register('/sw.js');
  await navigator.serviceWorker.ready;
  let sub = await reg.pushManager.getSubscription();
  if (!sub) {
    sub = await reg.pushManager.subscribe({
      userVisibleOnly: true,
      applicationServerKey: base64urlToBytes(vapidPublicKeyB64url),
    });
  }
  const p256dh = sub.getKey('p256dh');
  const auth = sub.getKey('auth');
  if (!p256dh || !auth) {
    throw new Error('Push subscription missing encryption keys.');
  }
  await subscribeWebPush({
    device_label: navigator.userAgent.includes('iPhone') ? 'iPhone Safari PWA' : 'Desktop Browser',
    endpoint: sub.endpoint,
    p256dh_b64: bytesToBase64url(p256dh),
    auth_b64: bytesToBase64url(auth),
  });
}
