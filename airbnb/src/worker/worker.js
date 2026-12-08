// Background clean-up. Everything here is a deadline passing:
//   - a hold whose checkout was abandoned (or whose API server died) -> expired, dates free
//   - a booking request the host never answered                     -> expired, dates free
//   - any dead reservation still holding money on a card            -> void the authorization
//   - a review window that closed with only one side reviewed       -> reveal what was written
// Each step is a conditional UPDATE, safe to run on several workers at once (SKIP LOCKED).
import { createPg, paygw, retry } from '../shared/clients.js';

const pg = createPg(4);
await retry('postgres', () => pg.query('SELECT 1 FROM reservations LIMIT 1'));
const TICK_MS = Number(process.env.WORKER_TICK_MS ?? 300);

async function tick() {
  const { rows: expired } = await pg.query(
    `UPDATE reservations SET status = 'expired' WHERE id IN (
       SELECT id FROM reservations WHERE status IN ('held', 'requested') AND expires_at < now() FOR UPDATE SKIP LOCKED)
     RETURNING id`);
  // 'pending' too: the API may have died after the bank authorized but before it recorded it.
  // Void is keyed by reservation id, so it works without knowing; "no such authorization" is fine.
  const { rows: toVoid } = await pg.query(
    `SELECT id FROM reservations WHERE status IN ('expired', 'declined', 'canceled') AND payment_state IN ('pending', 'authorized') LIMIT 200`);
  for (const r of toVoid) {
    const v = await paygw('/void', { reference: r.id });
    if (v.status === 200 || v.status === 404) await pg.query(`UPDATE reservations SET payment_state = $2 WHERE id = $1`, [r.id, v.status === 200 ? 'voided' : 'none']);
  }
  const { rowCount: revealed } = await pg.query(
    `UPDATE reviews v SET revealed = true FROM reservations r
     WHERE r.id = v.reservation_id AND NOT v.revealed AND r.review_deadline < now()`);
  if (expired.length || toVoid.length || revealed) console.log(`[worker] expired ${expired.length}, voided ${toVoid.length}, revealed ${revealed} reviews`);
}

console.log('[worker] running');
for (;;) {
  await tick().catch((err) => console.error('[worker]', err.message));
  await new Promise((r) => setTimeout(r, TICK_MS));
}
