// Webhook dispatcher: delivers events from the outbox to each merchant's endpoint.
//   - signed: Stripe-Signature: t=..,v1=HMAC(secret, "t.body")
//   - at-least-once: retried with exponential backoff until a 2xx, then marked delivered;
//     merchants dedupe on the event id
//   - a lease (next_attempt_at pushed forward) lets several dispatchers run without double-sending
import { config, createPg, retry, sleep } from '../shared/clients.js';
import { sign } from '../shared/signature.js';

const pg = createPg(config.apiDatabaseUrl, 5);
const MAX_ATTEMPTS = 6;
const BASE_MS = Number(process.env.WEBHOOK_RETRY_BASE_MS ?? 500); // demo speed; production: minutes to days
await retry('postgres', () => pg.query('SELECT 1'));

async function deliver(d) {
  const body = JSON.stringify({ id: d.event_id, object: 'event', type: d.type, created: d.created_at, data: d.data });
  try {
    const res = await fetch(d.webhook_url, {
      method: 'POST', headers: { 'content-type': 'application/json', 'Stripe-Signature': sign(d.webhook_secret, body) },
      body, signal: AbortSignal.timeout(5000),
    });
    if (res.ok) {
      await pg.query(`UPDATE webhook_deliveries SET status = 'delivered', attempts = attempts + 1, delivered_at = now() WHERE event_id = $1`, [d.event_id]);
      return;
    }
    throw new Error(`HTTP ${res.status}`);
  } catch (err) {
    const attempts = d.attempts + 1;
    const failed = attempts >= MAX_ATTEMPTS;
    await pg.query(
      `UPDATE webhook_deliveries SET attempts = $2, last_error = $3, status = $4, next_attempt_at = now() + $5 * interval '1 millisecond' WHERE event_id = $1`,
      [d.event_id, attempts, err.message, failed ? 'failed' : 'pending', BASE_MS * 2 ** (attempts - 1)]);
  }
}

for (;;) {
  // Claim due deliveries with a 30 s lease (FOR UPDATE SKIP LOCKED: concurrent dispatchers never pick the same row).
  const { rows } = await pg.query(
    `UPDATE webhook_deliveries d SET next_attempt_at = now() + interval '30 seconds'
     FROM events e, merchants m
     WHERE d.event_id IN (SELECT d2.event_id FROM webhook_deliveries d2
                            JOIN events e2 ON e2.id = d2.event_id JOIN merchants m2 ON m2.id = e2.merchant_id
                          WHERE d2.status = 'pending' AND d2.next_attempt_at <= now() AND m2.webhook_url IS NOT NULL
                          ORDER BY d2.next_attempt_at LIMIT 50 FOR UPDATE OF d2 SKIP LOCKED)
       AND e.id = d.event_id AND m.id = e.merchant_id
     RETURNING d.event_id, d.attempts, e.type, e.data, e.created_at, m.webhook_url, m.webhook_secret`);
  await Promise.all(rows.map(deliver));
  if (!rows.length) await sleep(200);
}
