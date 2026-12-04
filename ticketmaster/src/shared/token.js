// Waiting-room admission token: an HMAC-signed { event, user, exp }.
// Any API instance verifies it with the shared secret: no Redis or database lookup per request.
import { createHmac, timingSafeEqual } from 'node:crypto';

const b64 = (s) => Buffer.from(s).toString('base64url');
const mac = (secret, data) => createHmac('sha256', secret).update(data).digest('base64url');

export function signAccess(secret, { event, user, ttlS, now = Date.now() }) {
  const payload = b64(JSON.stringify({ e: event, u: user, exp: now + ttlS * 1000 }));
  return `${payload}.${mac(secret, payload)}`;
}

/** Returns null if valid, otherwise the reason. */
export function verifyAccess(secret, token, { event, user, now = Date.now() }) {
  const [payload, sig] = String(token ?? '').split('.');
  if (!payload || !sig) return 'missing access token: join the waiting room first';
  const expected = Buffer.from(mac(secret, payload));
  const given = Buffer.from(sig);
  if (expected.length !== given.length || !timingSafeEqual(expected, given)) return 'invalid access token';
  const { e, u, exp } = JSON.parse(Buffer.from(payload, 'base64url').toString());
  if (e !== event || u !== user) return 'access token is for another event or user';
  if (exp < now) return 'access token expired';
  return null;
}
