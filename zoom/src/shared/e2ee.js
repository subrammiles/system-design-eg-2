// End-to-end encryption (optional per meeting), WebRTC "insertable streams" style:
//   - every participant has an X25519 key pair; the host generates the meeting key and gives each
//     joiner a copy SEALED to that joiner's public key (ECDH -> HKDF -> AES-256-GCM). Signaling only
//     ever relays sealed blobs.
//   - each RTP payload is AES-256-GCM encrypted by the sender. A few bytes stay in the clear so the SFU
//     can still route: the VP8 payload descriptor + the first frame byte of a frame start (key frame
//     bit, needed for simulcast switching). RTP headers (SSRC, seq, audio level) are visible to the SFU
//     by design. The SFU can forward but never see or record the media.
import { createCipheriv, createDecipheriv, createPrivateKey, createPublicKey, diffieHellman, generateKeyPairSync, hkdfSync, randomBytes } from 'node:crypto';
import { vp8Descriptor } from './codec.js';

export function keyPair() {
  const { publicKey, privateKey } = generateKeyPairSync('x25519');
  return { publicKey: publicKey.export({ type: 'spki', format: 'der' }).toString('base64'), privateKey };
}
function shared(privateKey, peerPublicB64) {
  const pub = createPublicKey({ key: Buffer.from(peerPublicB64, 'base64'), type: 'spki', format: 'der' });
  return Buffer.from(hkdfSync('sha256', diffieHellman({ privateKey, publicKey: pub }), Buffer.alloc(0), 'zoom-e2ee-key-wrap', 32));
}
export function sealKey(roomKey, myPrivateKey, peerPublicB64) {
  const iv = randomBytes(12);
  const c = createCipheriv('aes-256-gcm', shared(myPrivateKey, peerPublicB64), iv);
  return Buffer.concat([iv, c.update(roomKey), c.final(), c.getAuthTag()]).toString('base64');
}
export function openKey(sealedB64, myPrivateKey, senderPublicB64) {
  const b = Buffer.from(sealedB64, 'base64');
  const d = createDecipheriv('aes-256-gcm', shared(myPrivateKey, senderPublicB64), b.subarray(0, 12));
  d.setAuthTag(b.subarray(b.length - 16));
  return Buffer.concat([d.update(b.subarray(12, b.length - 16)), d.final()]);
}
export const newRoomKey = () => randomBytes(32);

/** Bytes left unencrypted so an SFU can still do its job. */
function clearBytes(payload, kind) {
  if (kind === 'audio') return 0;
  const d = vp8Descriptor(payload);
  return d.headerLen + (d.start ? 1 : 0);
}
/** clear | nonce(12) | ciphertext | tag(16). The nonce travels in the payload: the SFU rewrites RTP headers. */
export function encryptPayload(payload, key, kind) {
  const n = clearBytes(payload, kind);
  const iv = randomBytes(12);
  const c = createCipheriv('aes-256-gcm', key, iv);
  c.setAAD(payload.subarray(0, n));
  return Buffer.concat([payload.subarray(0, n), iv, c.update(payload.subarray(n)), c.final(), c.getAuthTag()]);
}
export function decryptPayload(payload, key, kind) {
  const n = clearBytes(payload, kind);
  const iv = payload.subarray(n, n + 12);
  const d = createDecipheriv('aes-256-gcm', key, iv);
  d.setAAD(payload.subarray(0, n));
  d.setAuthTag(payload.subarray(payload.length - 16));
  return Buffer.concat([payload.subarray(0, n), d.update(payload.subarray(n + 12, payload.length - 16)), d.final()]);
}
export const privateKeyFrom = (pem) => createPrivateKey(pem);
