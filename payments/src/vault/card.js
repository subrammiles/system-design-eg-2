// Card handling inside the vault (pure).
import { createCipheriv, createDecipheriv, createHmac, randomBytes } from 'node:crypto';

/** Luhn checksum: catches typos (one wrong digit, two swapped digits) before calling the bank. */
export function luhnValid(pan) {
  if (!/^\d{12,19}$/.test(pan)) return false;
  let sum = 0;
  for (let i = 0; i < pan.length; i++) {
    let d = Number(pan[pan.length - 1 - i]);
    if (i % 2 === 1) { d *= 2; if (d > 9) d -= 9; }
    sum += d;
  }
  return sum % 10 === 0;
}

export function brandOf(pan) {
  if (/^4/.test(pan)) return 'visa';
  if (/^(5[1-5]|2[2-7])/.test(pan)) return 'mastercard';
  if (/^3[47]/.test(pan)) return 'amex';
  if (/^(60|65|81|82)/.test(pan)) return 'rupay';
  return 'unknown';
}

export function expired(month, year, now = new Date()) {
  const y = year < 100 ? 2000 + year : year;
  return y < now.getUTCFullYear() || (y === now.getUTCFullYear() && month < now.getUTCMonth() + 1);
}

// AES-256-GCM: confidentiality + integrity (a tampered ciphertext fails to decrypt).
function seal(key, plain) {
  const iv = randomBytes(12);
  const c = createCipheriv('aes-256-gcm', key, iv);
  const body = Buffer.concat([c.update(plain), c.final()]);
  return Buffer.concat([iv, c.getAuthTag(), body]); // iv(12) | tag(16) | ciphertext
}
function open(key, sealed) {
  const d = createDecipheriv('aes-256-gcm', key, sealed.subarray(0, 12));
  d.setAuthTag(sealed.subarray(12, 28));
  return Buffer.concat([d.update(sealed.subarray(28)), d.final()]);
}

/** Envelope encryption: a fresh data key per card, itself encrypted by the master key. */
export function encryptPan(masterKey, pan) {
  const dataKey = randomBytes(32);
  return { panCipher: seal(dataKey, Buffer.from(pan)), dataKey: seal(masterKey, dataKey) };
}
export function decryptPan(masterKey, { panCipher, dataKey }) {
  return open(open(masterKey, dataKey), panCipher).toString();
}

/** Same card -> same fingerprint (dedupe, fraud rules) without storing the number in clear. */
export const fingerprint = (masterKey, pan) => createHmac('sha256', masterKey).update(`fp:${pan}`).digest('hex').slice(0, 16);
