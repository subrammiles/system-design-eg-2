// Applying an acquirer authorization result to a PaymentIntent. Used by the API (normal path) and
// the reconciler (after a timeout), possibly at the same time: the conditional UPDATE
// "... WHERE status = 'processing'" lets exactly one of them win, and the ledger's unique
// (kind, ref) books the money at most once anyway.
import { randomBytes } from 'node:crypto';
import { feeFor } from './money.js';
import { acct, post } from './ledger.js';

export const newId = (prefix) => `${prefix}_${randomBytes(10).toString('hex')}`;

/** Outbox: the event and its webhook delivery are written in the caller's transaction. */
export async function emit(client, merchantId, type, object) {
  const id = newId('evt');
  await client.query('INSERT INTO events (id, merchant_id, type, data) VALUES ($1, $2, $3, $4)', [id, merchantId, type, { object }]);
  await client.query('INSERT INTO webhook_deliveries (event_id) VALUES ($1)', [id]);
  return id;
}

export const piJson = (p) => ({
  id: p.id, object: 'payment_intent', amount: Number(p.amount), currency: p.currency, status: p.status,
  capture_method: p.capture_method, payment_method: p.payment_method,
  card: p.card_last4 ? { brand: p.card_brand, last4: p.card_last4 } : null,
  amount_capturable: Number(p.amount_capturable), amount_received: Number(p.amount_received), amount_refunded: Number(p.amount_refunded),
  last_payment_error: p.last_error ? { code: p.last_error } : null, created: p.created_at,
});

/** Book a capture: receivable +gross, merchant pending -net, platform fees -fee. */
export async function bookCapture(client, pi, captured) {
  const fee = feeFor(captured);
  return post(client, {
    kind: 'capture', ref: pi.id, currency: pi.currency,
    entries: [[acct.receivable, captured], [acct.pending(pi.merchant_id), -(captured - fee)], [acct.fees, -fee]],
  });
}

/**
 * result: the acquirer's view of the authorization ({ status, auth_id, captured, decline_code }).
 * Returns the updated PaymentIntent row, or null if another process already applied it.
 */
export async function applyAuthResult(pg, piId, result) {
  const client = await pg.connect();
  try {
    await client.query('BEGIN');
    let row;
    if (result.status === 'captured') {
      ({ rows: [row] } = await client.query(
        `UPDATE payment_intents SET status = 'succeeded', auth_id = $2, amount_received = $3, updated_at = now()
         WHERE id = $1 AND status = 'processing' RETURNING *`, [piId, result.auth_id, result.captured]));
      if (row) { await bookCapture(client, row, result.captured); await emit(client, row.merchant_id, 'payment_intent.succeeded', piJson(row)); }
    } else if (result.status === 'authorized') {
      ({ rows: [row] } = await client.query(
        `UPDATE payment_intents SET status = 'requires_capture', auth_id = $2, amount_capturable = amount, updated_at = now()
         WHERE id = $1 AND status = 'processing' RETURNING *`, [piId, result.auth_id]));
      if (row) await emit(client, row.merchant_id, 'payment_intent.amount_capturable_updated', piJson(row));
    } else if (result.status === 'declined' || result.status === 'not_found') {
      ({ rows: [row] } = await client.query(
        `UPDATE payment_intents SET status = 'requires_payment_method', last_error = $2, updated_at = now()
         WHERE id = $1 AND status = 'processing' RETURNING *`, [piId, result.decline_code ?? 'authorization_not_found']));
      if (row) await emit(client, row.merchant_id, 'payment_intent.payment_failed', piJson(row));
    }
    await client.query('COMMIT');
    return row ?? null;
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    client.release();
  }
}
