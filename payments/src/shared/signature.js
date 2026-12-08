// Webhook signatures, Stripe style:  Stripe-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256("t.body")>
// The timestamp is signed too, so a captured webhook can't be replayed later (tolerance window).
import { createHmac, timingSafeEqual } from 'node:crypto';

export function sign(secret, body, t = Math.floor(Date.now() / 1000)) {
  const v1 = createHmac('sha256', secret).update(`${t}.${body}`).digest('hex');
  return `t=${t},v1=${v1}`;
}

/** Returns null if valid, otherwise the reason. */
export function verify(secret, body, header, { toleranceS = 300, now = Math.floor(Date.now() / 1000) } = {}) {
  const parts = Object.fromEntries(String(header ?? '').split(',').map((p) => p.split('=')));
  const t = Number(parts.t);
  if (!t || !parts.v1) return 'missing signature';
  if (Math.abs(now - t) > toleranceS) return 'timestamp outside tolerance (replay?)';
  const expected = Buffer.from(createHmac('sha256', secret).update(`${t}.${body}`).digest('hex'));
  const given = Buffer.from(parts.v1);
  if (expected.length !== given.length || !timingSafeEqual(expected, given)) return 'signature mismatch';
  return null;
}
