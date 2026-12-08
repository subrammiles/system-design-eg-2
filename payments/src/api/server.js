// Merchant-facing API (think api.stripe.com/v1). Authenticated with the merchant's secret key.
//
//   POST /v1/payment_intents          { amount, currency, payment_method?, capture_method?, confirm? }
//   POST /v1/payment_intents/:id/confirm { payment_method }
//   POST /v1/payment_intents/:id/capture { amount_to_capture? }
//   POST /v1/payment_intents/:id/cancel
//   GET  /v1/payment_intents/:id
//   POST /v1/refunds                  { payment_intent, amount? }
//   GET  /v1/balance                  POST /v1/payouts { amount, currency }      GET /v1/events
// Every POST accepts an Idempotency-Key header.
// Operator endpoints (no merchant auth here; an internal network in production):
//   POST /admin/merchants   POST /admin/reconcile   GET /admin/ledger/check
import { createHash, randomBytes } from 'node:crypto';
import express from 'express';
import { config, createPg, retry } from '../shared/clients.js';
import { acct, owed, post } from '../shared/ledger.js';
import { validateAmount } from '../shared/money.js';
import { applyAuthResult, bookCapture, emit, newId, piJson } from '../shared/outcomes.js';

const pg = createPg(config.apiDatabaseUrl);
await retry('postgres', () => pg.query('SELECT 1'));

const app = express();
app.use(express.json());
const sha = (s) => createHash('sha256').update(s).digest('hex');
const wrap = (fn) => (req, res, next) => fn(req, res, next).catch(next);
const invalid = (res, message, code = 'parameter_invalid', status = 400) => res.status(status).json({ error: { type: 'invalid_request_error', code, message } });

app.get('/health', (_req, res) => res.json({ status: 'ok' }));

// ---------------------------------------------------------------- auth + idempotency
app.use('/v1', wrap(async (req, res, next) => {
  const key = (req.get('authorization') ?? '').replace(/^Bearer\s+/i, '');
  const { rows: [m] } = await pg.query('SELECT * FROM merchants WHERE api_key_hash = $1', [sha(key)]);
  if (!m) return res.status(401).json({ error: { type: 'authentication_error', message: 'Invalid API key provided.' } });
  req.merchant = m;
  next();
}));

/**
 * Stripe's idempotency semantics. The first request with a key runs and its response is stored;
 * any retry gets exactly that response (header Idempotent-Replayed: true). A retry that arrives
 * while the first is still running gets 409. Reusing a key for different parameters is a 400:
 * it's a bug in the caller, and silently replaying would hide it.
 */
app.post('/v1/*', wrap(async (req, res, next) => {
  const key = req.get('Idempotency-Key');
  if (!key) return next();
  const m = req.merchant.id;
  const hash = sha(`${req.method} ${req.path} ${JSON.stringify(req.body ?? {})}`);
  const { rowCount } = await pg.query(
    `INSERT INTO idempotency_keys (merchant_id, key, request_hash, status) VALUES ($1, $2, $3, 'in_progress') ON CONFLICT DO NOTHING`, [m, key, hash]);
  if (!rowCount) {
    const { rows: [k] } = await pg.query('SELECT * FROM idempotency_keys WHERE merchant_id = $1 AND key = $2', [m, key]);
    if (k.request_hash !== hash) return invalid(res, 'Keys for idempotent requests can only be used with the same parameters they were first used with.', 'idempotency_key_reused');
    if (k.status === 'in_progress') return invalid(res, 'A request with this Idempotency-Key is still in progress. Retry later.', 'idempotency_key_in_use', 409);
    res.set('Idempotent-Replayed', 'true');
    return res.status(k.response_code).json(k.response_body);
  }
  const send = res.json.bind(res);
  res.json = (body) => {
    // Store the response before sending it. A 5xx is not stored, so the request can be retried.
    const store = res.statusCode >= 500
      ? pg.query('DELETE FROM idempotency_keys WHERE merchant_id = $1 AND key = $2', [m, key])
      : pg.query(`UPDATE idempotency_keys SET status = 'done', response_code = $3, response_body = $4 WHERE merchant_id = $1 AND key = $2`, [m, key, res.statusCode, body]);
    store.then(() => send(body), () => send(body));
    return res;
  };
  next();
}));

// ---------------------------------------------------------------- payment intents
async function getPi(merchant, id) {
  const { rows: [p] } = await pg.query('SELECT * FROM payment_intents WHERE id = $1 AND merchant_id = $2', [id, merchant.id]);
  return p;
}

async function vault(path, body) {
  const res = await fetch(`${config.vaultUrl}${path}`, {
    method: body ? 'POST' : 'GET', headers: { 'content-type': 'application/json', 'X-Internal-Token': config.internalToken },
    body: body && JSON.stringify(body), signal: AbortSignal.timeout(config.acquirerTimeoutMs + 2000),
  });
  return { status: res.status, body: await res.json() };
}

async function acquirer(path, body) {
  const res = await fetch(`${config.acquirerUrl}${path}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body), signal: AbortSignal.timeout(config.acquirerTimeoutMs) });
  return { status: res.status, body: await res.json() };
}

/** Confirm = authorize the card. Returns the PaymentIntent as it stands afterwards. */
async function confirm(merchant, id, pm) {
  const card = await vault(`/internal/payment_methods/${pm}`);
  if (card.status !== 200) return { error: 'No such payment_method', code: 'resource_missing' };
  // Move to 'processing' first, conditionally: a second concurrent confirm finds nothing to move.
  const { rows: [p] } = await pg.query(
    `UPDATE payment_intents SET status = 'processing', payment_method = $3, card_brand = $4, card_last4 = $5,
       attempt = attempt + 1, acquirer_ref = id || ':' || (attempt + 1), last_error = NULL, updated_at = now()
     WHERE id = $1 AND merchant_id = $2 AND status = 'requires_payment_method' RETURNING *`,
    [id, merchant.id, pm, card.body.brand, card.body.last4]);
  if (!p) return { error: 'This PaymentIntent cannot be confirmed in its current state.', code: 'payment_intent_unexpected_state' };
  const auth = await vault('/internal/authorize', {
    payment_method: pm, reference: p.acquirer_ref, amount: Number(p.amount), currency: p.currency, capture: p.capture_method === 'automatic',
  }).catch(() => ({ status: 504, body: { outcome: 'unknown' } }));
  if (auth.status === 504) return { pi: p }; // outcome unknown: stays 'processing'; the reconciler finds out
  return { pi: (await applyAuthResult(pg, p.id, auth.body)) ?? await getPi(merchant, id) };
}

app.post('/v1/payment_intents', wrap(async (req, res) => {
  const { amount, currency = 'usd', payment_method: pm, capture_method = 'automatic', confirm: doConfirm = false } = req.body ?? {};
  const why = validateAmount(amount, currency);
  if (why) return invalid(res, why);
  if (!['automatic', 'manual'].includes(capture_method)) return invalid(res, 'capture_method must be automatic or manual');
  const id = newId('pi');
  await pg.query(
    `INSERT INTO payment_intents (id, merchant_id, amount, currency, status, capture_method) VALUES ($1, $2, $3, $4, 'requires_payment_method', $5)`,
    [id, req.merchant.id, amount, currency, capture_method]);
  if (!doConfirm) return res.json(piJson(await getPi(req.merchant, id)));
  const r = await confirm(req.merchant, id, pm);
  if (r.error) return invalid(res, r.error, r.code);
  res.status(r.pi.status === 'requires_payment_method' ? 402 : 200).json(piJson(r.pi));
}));

app.post('/v1/payment_intents/:id/confirm', wrap(async (req, res) => {
  const r = await confirm(req.merchant, req.params.id, req.body?.payment_method);
  if (r.error) return invalid(res, r.error, r.code);
  res.status(r.pi.status === 'requires_payment_method' ? 402 : 200).json(piJson(r.pi));
}));

app.get('/v1/payment_intents/:id', wrap(async (req, res) => {
  const p = await getPi(req.merchant, req.params.id);
  if (!p) return invalid(res, 'No such payment_intent', 'resource_missing', 404);
  res.json(piJson(p));
}));

app.post('/v1/payment_intents/:id/capture', wrap(async (req, res) => {
  const p = await getPi(req.merchant, req.params.id);
  if (!p || p.status !== 'requires_capture') return invalid(res, 'This PaymentIntent is not capturable.', 'payment_intent_unexpected_state');
  const amount = req.body?.amount_to_capture ?? Number(p.amount_capturable);
  if (!Number.isSafeInteger(amount) || amount < 1 || amount > Number(p.amount_capturable)) return invalid(res, `amount_to_capture must be between 1 and ${p.amount_capturable}`);
  const cap = await acquirer('/capture', { auth_id: p.auth_id, amount }); // idempotent per auth id at the bank
  if (cap.status !== 200) return invalid(res, cap.body.error, 'capture_failed', 402);
  const client = await pg.connect();
  try {
    await client.query('BEGIN');
    const { rows: [row] } = await client.query(
      `UPDATE payment_intents SET status = 'succeeded', amount_received = $2, amount_capturable = 0, updated_at = now()
       WHERE id = $1 AND status = 'requires_capture' RETURNING *`, [p.id, cap.body.captured]);
    if (row) { await bookCapture(client, row, Number(cap.body.captured)); await emit(client, row.merchant_id, 'payment_intent.succeeded', piJson(row)); }
    await client.query('COMMIT');
  } catch (err) { await client.query('ROLLBACK'); throw err; } finally { client.release(); }
  res.json(piJson(await getPi(req.merchant, p.id)));
}));

app.post('/v1/payment_intents/:id/cancel', wrap(async (req, res) => {
  const p = await getPi(req.merchant, req.params.id);
  if (!p || !['requires_payment_method', 'requires_capture'].includes(p.status)) return invalid(res, 'This PaymentIntent cannot be canceled.', 'payment_intent_unexpected_state');
  if (p.status === 'requires_capture') await acquirer('/void', { auth_id: p.auth_id }); // release the hold on the card
  const { rows: [row] } = await pg.query(`UPDATE payment_intents SET status = 'canceled', amount_capturable = 0, updated_at = now() WHERE id = $1 AND status = $2 RETURNING *`, [p.id, p.status]);
  if (!row) return invalid(res, 'Concurrent update, retry.', 'lock_timeout', 409);
  res.json(piJson(row));
}));

// ---------------------------------------------------------------- refunds
app.post('/v1/refunds', wrap(async (req, res) => {
  const p = await getPi(req.merchant, req.body?.payment_intent);
  if (!p || p.status !== 'succeeded') return invalid(res, 'Only a succeeded PaymentIntent can be refunded.', 'charge_not_refundable');
  const amount = req.body?.amount ?? Number(p.amount_received) - Number(p.amount_refunded);
  // Reserve the amount first with a conditional update: two concurrent refunds can't both pass the check.
  const { rows: [reserved] } = await pg.query(
    `UPDATE payment_intents SET amount_refunded = amount_refunded + $2, updated_at = now()
     WHERE id = $1 AND $2 > 0 AND amount_refunded + $2 <= amount_received RETURNING *`, [p.id, amount]);
  if (!reserved) return invalid(res, `Refund amount exceeds the ${Number(p.amount_received) - Number(p.amount_refunded)} still refundable.`, 'amount_too_large');
  const id = newId('re');
  await pg.query(`INSERT INTO refunds (id, payment_intent, amount, status) VALUES ($1, $2, $3, 'pending')`, [id, p.id, amount]);
  const r = await acquirer('/refund', { auth_id: p.auth_id, amount, reference: id }).catch(() => ({ status: 504 }));
  const client = await pg.connect();
  try {
    await client.query('BEGIN');
    if (r.status === 200) {
      await client.query(`UPDATE refunds SET status = 'succeeded' WHERE id = $1`, [id]);
      // The money goes back to the card from the merchant's balance; the platform keeps its fee.
      await post(client, { kind: 'refund', ref: id, currency: p.currency, entries: [[acct.available(p.merchant_id), amount], [acct.receivable, -amount]] });
      await emit(client, p.merchant_id, 'charge.refunded', { id, payment_intent: p.id, amount });
    } else {
      await client.query(`UPDATE refunds SET status = 'failed' WHERE id = $1`, [id]);
      await client.query('UPDATE payment_intents SET amount_refunded = amount_refunded - $2 WHERE id = $1', [p.id, amount]);
    }
    await client.query('COMMIT');
  } catch (err) { await client.query('ROLLBACK'); throw err; } finally { client.release(); }
  res.status(r.status === 200 ? 200 : 502).json({ id, object: 'refund', payment_intent: p.id, amount, status: r.status === 200 ? 'succeeded' : 'failed' });
}));

// ---------------------------------------------------------------- balance + payouts
app.get('/v1/balance', wrap(async (req, res) => {
  const m = req.merchant.id;
  res.json({ object: 'balance', pending: await owed(pg, acct.pending(m)), available: await owed(pg, acct.available(m)) });
}));

app.post('/v1/payouts', wrap(async (req, res) => {
  const { amount, currency = 'usd' } = req.body ?? {};
  if (!Number.isSafeInteger(amount) || amount < 1) return invalid(res, 'amount must be a positive integer');
  const client = await pg.connect();
  try {
    await client.query('BEGIN');
    // One payout at a time per merchant: lock the merchant row, THEN read the balance.
    await client.query('SELECT 1 FROM merchants WHERE id = $1 FOR UPDATE', [req.merchant.id]);
    const available = await owed(client, acct.available(req.merchant.id));
    if (amount > available) { await client.query('ROLLBACK'); return invalid(res, `Insufficient available balance (${available}).`, 'balance_insufficient'); }
    const id = newId('po');
    await client.query('INSERT INTO payouts (id, merchant_id, amount, currency) VALUES ($1, $2, $3, $4)', [id, req.merchant.id, amount, currency]);
    await post(client, { kind: 'payout', ref: id, currency, entries: [[acct.available(req.merchant.id), amount], [acct.payoutsSent, -amount]] });
    await emit(client, req.merchant.id, 'payout.paid', { id, amount, currency });
    await client.query('COMMIT');
    res.json({ id, object: 'payout', amount, currency, status: 'paid' });
  } catch (err) { await client.query('ROLLBACK').catch(() => {}); throw err; } finally { client.release(); }
}));

app.get('/v1/events', wrap(async (req, res) => {
  const { rows } = await pg.query('SELECT * FROM events WHERE merchant_id = $1 AND ($2::text IS NULL OR type = $2) ORDER BY created_at DESC LIMIT 100', [req.merchant.id, req.query.type ?? null]);
  res.json({ data: rows.map((e) => ({ id: e.id, type: e.type, data: e.data })) });
}));

// ---------------------------------------------------------------- operator endpoints
app.post('/admin/merchants', wrap(async (req, res) => {
  const id = newId('acct');
  const apiKey = `sk_test_${randomBytes(18).toString('hex')}`;
  const webhookSecret = `whsec_${randomBytes(18).toString('hex')}`;
  await pg.query('INSERT INTO merchants (id, name, api_key_hash, webhook_url, webhook_secret) VALUES ($1, $2, $3, $4, $5)',
    [id, req.body?.name ?? 'Merchant', sha(apiKey), req.body?.webhook_url ?? null, webhookSecret]);
  res.status(201).json({ id, api_key: apiKey, webhook_secret: webhookSecret }); // shown once; only the hash is kept
}));

// Settlement reconciliation: compare what the BANK says moved with what our books say.
app.post('/admin/reconcile', wrap(async (_req, res) => {
  const bank = await (await fetch(`${config.acquirerUrl}/settlement`)).json();
  const { rows: ours } = await pg.query(
    `SELECT p.id, p.acquirer_ref, p.amount_received, coalesce(sum(r.amount) FILTER (WHERE r.status = 'succeeded'), 0) AS refunded
     FROM payment_intents p LEFT JOIN refunds r ON r.payment_intent = p.id WHERE p.amount_received > 0 GROUP BY p.id`);
  const byRef = new Map(ours.map((o) => [o.acquirer_ref, o]));
  const report = { matched: 0, missing_in_ledger: [], missing_at_bank: [], amount_mismatch: [] };
  for (const b of bank) {
    const o = byRef.get(b.reference);
    if (!o) report.missing_in_ledger.push({ reference: b.reference, captured: b.captured });
    else if (Number(o.amount_received) !== b.captured || Number(o.refunded) !== b.refunded) report.amount_mismatch.push({ reference: b.reference, bank: { captured: b.captured, refunded: b.refunded }, ours: { captured: Number(o.amount_received), refunded: Number(o.refunded) } });
    else report.matched++;
    byRef.delete(b.reference);
  }
  report.missing_at_bank = [...byRef.values()].map((o) => ({ payment_intent: o.id, reference: o.acquirer_ref }));
  res.json(report);
}));

app.get('/admin/ledger/check', wrap(async (_req, res) => {
  const { rows: [t] } = await pg.query('SELECT coalesce(sum(amount), 0)::bigint AS total, count(*)::int AS entries FROM ledger_entries');
  const { rows: [u] } = await pg.query('SELECT count(*)::int AS n FROM (SELECT txn_id FROM ledger_entries GROUP BY txn_id HAVING sum(amount) <> 0) x');
  res.json({ total: Number(t.total), entries: t.entries, unbalancedTxns: u.n });
}));

app.use((err, _req, res, _next) => {
  console.error('[api]', err);
  res.status(500).json({ error: { type: 'api_error', message: err.message } });
});

app.listen(config.port, () => console.log('[api] listening'));
