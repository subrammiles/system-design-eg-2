// Reconciler: two jobs.
//
// 1. UNKNOWN OUTCOMES. A PaymentIntent left in 'processing' (the bank didn't answer in time) is
//    looked up at the acquirer by its idempotency reference, and the real outcome is applied:
//    approved -> succeeded (money booked once), declined -> failed. Never "retry the charge": the
//    first one may have gone through, and a retry with a NEW reference would charge twice.
// 2. SETTLEMENT. Captured funds move from the merchant's pending to available balance after the
//    settlement delay (in production: when the acquirer's settlement file says the money arrived).
import { config, createPg, retry, sleep } from '../shared/clients.js';
import { acct, post } from '../shared/ledger.js';
import { applyAuthResult } from '../shared/outcomes.js';

const pg = createPg(config.apiDatabaseUrl, 5);
await retry('postgres', () => pg.query('SELECT 1'));

async function resolveUnknown() {
  const { rows } = await pg.query(
    `SELECT id, acquirer_ref, updated_at FROM payment_intents
     WHERE status = 'processing' AND updated_at < now() - $1 * interval '1 millisecond' LIMIT 100`, [config.acquirerTimeoutMs + 1000]);
  for (const p of rows) {
    const res = await fetch(`${config.acquirerUrl}/transactions/${encodeURIComponent(p.acquirer_ref)}`).catch(() => null);
    if (!res) continue;
    if (res.status === 404) {
      // The request never reached the bank. Safe to fail it after a while: a late arrival would
      // reuse the same reference, and the settlement reconciliation would flag it.
      if (Date.now() - new Date(p.updated_at) > 30_000) await applyAuthResult(pg, p.id, { status: 'not_found' });
      continue;
    }
    const row = await applyAuthResult(pg, p.id, await res.json());
    if (row) console.log(`[reconciler] ${p.id}: outcome was unknown, bank says ${row.status}`);
  }
}

async function settle() {
  const { rows } = await pg.query(
    `SELECT t.ref, e.account, e.currency, e.amount FROM ledger_txns t JOIN ledger_entries e ON e.txn_id = t.id
     WHERE t.kind = 'capture' AND e.account LIKE 'merchant:%:pending' AND t.created_at < now() - $1 * interval '1 millisecond'
       AND NOT EXISTS (SELECT 1 FROM ledger_txns s WHERE s.kind = 'settle' AND s.ref = t.ref) LIMIT 500`, [config.settleDelayMs]);
  for (const r of rows) {
    const net = -Number(r.amount);
    const merchant = r.account.split(':')[1];
    const client = await pg.connect();
    try {
      await client.query('BEGIN');
      await post(client, { kind: 'settle', ref: r.ref, currency: r.currency, entries: [[acct.pending(merchant), net], [acct.available(merchant), -net]] });
      await client.query('COMMIT');
    } catch (err) { await client.query('ROLLBACK'); console.error('[reconciler] settle', err.message); } finally { client.release(); }
  }
}

for (;;) {
  await resolveUnknown().catch((err) => console.error('[reconciler]', err.message));
  await settle().catch((err) => console.error('[reconciler]', err.message));
  await sleep(1000);
}
