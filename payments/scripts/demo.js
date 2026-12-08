// End-to-end walkthrough against the running stack (docker compose up -d --build).
// Every step asserts; exits non-zero on the first failure. Re-runnable (new merchants every run).
//   node scripts/demo.js           (~30 s)
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import pg from 'pg';
import { feeFor } from '../src/shared/money.js';
import { sign } from '../src/shared/signature.js';

const API = process.env.API_URL ?? 'http://localhost:8380';
const VAULT = process.env.VAULT_URL ?? 'http://localhost:8381';
const BANK = process.env.ACQUIRER_URL ?? 'http://localhost:8382';
const MERCHANT = process.env.MERCHANT_URL ?? 'http://localhost:8383';
const db = new pg.Client({ connectionString: process.env.API_DATABASE_URL ?? 'postgres://api_svc:api_svc@localhost:5462/payments' });
const RUN = randomUUID().slice(0, 6);

const step = (t) => console.log(`\n\x1b[1m▶ ${t}\x1b[0m`);
const ok = (t) => console.log(`  \x1b[32m✔\x1b[0m ${t}`);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const usd = (c) => `$${(c / 100).toFixed(2)}`;

async function http(base, method, path, { body, key, idem } = {}) {
  const headers = { 'content-type': 'application/json' };
  if (key) headers.authorization = `Bearer ${key}`;
  if (idem) headers['Idempotency-Key'] = idem;
  const res = await fetch(`${base}${path}`, { method, headers, body: body && JSON.stringify(body) });
  return { status: res.status, body: await res.json(), replayed: res.headers.get('idempotent-replayed') === 'true' };
}
const tokenize = async (number) => (await http(VAULT, 'POST', '/v1/tokens', { body: { card: { number, exp_month: 12, exp_year: 2030, cvc: '123' } } })).body.id;
async function waitFor(what, fn, ms = 20000) {
  const t0 = Date.now();
  for (;;) {
    const v = await fn().catch(() => null);
    if (v) return v;
    if (Date.now() - t0 > ms) throw new Error(`timed out waiting for: ${what}`);
    await sleep(200);
  }
}

async function main() {
  for (const u of [API, VAULT, BANK, MERCHANT]) await waitFor(u, async () => (await fetch(`${u}/health`)).ok, 60000);
  await db.connect();
  const shop = (await http(API, 'POST', '/admin/merchants', { body: { name: `Shop ${RUN}`, webhook_url: 'http://merchant:3000/webhooks' } })).body;
  await http(MERCHANT, 'POST', '/config', { body: { secret: shop.webhook_secret, failNext: 0 } });
  const K = shop.api_key;
  const api = (method, path, body, idem) => http(API, method, path, { body, key: K, idem });
  const pay = (amount, pm, extra = {}, idem) => api('POST', '/v1/payment_intents', { amount, currency: 'usd', payment_method: pm, confirm: true, ...extra }, idem);
  const mine = [];

  step('Tokenization: the card number goes to the vault, everything else sees pm_...');
  const pm = await tokenize('4242 4242 4242 4242');
  const typo = await http(VAULT, 'POST', '/v1/tokens', { body: { card: { number: '4242 4242 4242 4241', exp_month: 12, exp_year: 2030, cvc: '123' } } });
  assert.equal(typo.status, 402);
  ok(`4242 4242 4242 4242 -> ${pm}; a mistyped number -> 402 ${typo.body.error.code} (Luhn check, no bank call)`);
  const denied = await db.query('SELECT * FROM vault.cards LIMIT 1').then(() => 'readable', (e) => e.message);
  assert.match(denied, /permission denied/);
  ok(`the API's database role reading vault.cards -> "${denied}"`);

  step('A $100.00 payment, and the double-entry ledger behind it');
  const p1 = await pay(10000, pm);
  mine.push(p1.body.id);
  assert.equal(p1.body.status, 'succeeded');
  const { rows: entries } = await db.query(
    `SELECT e.account, e.amount FROM ledger_entries e JOIN ledger_txns t ON t.id = e.txn_id WHERE t.kind = 'capture' AND t.ref = $1 ORDER BY e.amount DESC`, [p1.body.id]);
  assert.deepEqual(entries.map((e) => Number(e.amount)), [10000, -320, -9680]);
  ok(`${p1.body.id}: succeeded, card ${p1.body.card.brand} ...${p1.body.card.last4}`);
  ok(`ledger: ${entries.map((e) => `${e.account.replace(shop.id, 'shop')} ${Number(e.amount) > 0 ? '+' : ''}${usd(Number(e.amount))}`).join(', ')} (sums to 0)`);
  const bal = (await api('GET', '/v1/balance')).body;
  assert.equal(bal.pending, 9680);
  ok(`merchant balance: pending ${usd(bal.pending)} (= $100 - 2.9% - 30c), available ${usd(bal.available)}`);

  step('Idempotency keys: a retried request never charges twice');
  const key = `order-${RUN}-1`;
  const a = await pay(2500, pm, {}, key);
  const b = await pay(2500, pm, {}, key);
  assert.equal(a.body.id, b.body.id);
  assert.equal(b.replayed, true);
  mine.push(a.body.id);
  const reused = await pay(9999, pm, {}, key);
  assert.equal(reused.status, 400);
  ok(`same key twice -> same ${a.body.id} (2nd response replayed, Idempotent-Replayed: true); same key, other amount -> 400 ${reused.body.error.code}`);
  const burst = await Promise.all(Array.from({ length: 5 }, () => pay(3100, pm, {}, `order-${RUN}-burst`)));
  const ids = new Set(burst.filter((r) => r.status === 200).map((r) => r.body.id));
  assert.equal(ids.size, 1);
  assert.ok(burst.every((r) => [200, 409].includes(r.status)));
  mine.push(...ids);
  ok(`5 simultaneous requests, one key -> 1 PaymentIntent (${burst.map((r) => r.status).join(', ')}): 409 = "first one still running, retry"`);

  step('Declined card, then another card on the same PaymentIntent');
  const declined = await pay(4000, await tokenize('4000 0000 0000 0002'));
  assert.equal(declined.status, 402);
  assert.equal(declined.body.status, 'requires_payment_method');
  const retried = await api('POST', `/v1/payment_intents/${declined.body.id}/confirm`, { payment_method: pm });
  assert.equal(retried.body.status, 'succeeded');
  mine.push(declined.body.id);
  ok(`card ...0002 -> 402, status requires_payment_method (${declined.body.last_payment_error.code}); confirm with ...4242 -> succeeded`);

  step('Authorize now, capture later (hotels, marketplaces): partial capture, or cancel to release the hold');
  const auth = await pay(5000, pm, { capture_method: 'manual' });
  assert.equal(auth.body.status, 'requires_capture');
  const cap = await api('POST', `/v1/payment_intents/${auth.body.id}/capture`, { amount_to_capture: 3000 });
  assert.equal(cap.body.status, 'succeeded');
  assert.equal(cap.body.amount_received, 3000);
  mine.push(auth.body.id);
  const auth2 = await pay(7000, pm, { capture_method: 'manual' });
  const cancel = await api('POST', `/v1/payment_intents/${auth2.body.id}/cancel`);
  assert.equal(cancel.body.status, 'canceled');
  assert.equal((await http(BANK, 'GET', `/transactions/${encodeURIComponent(`${auth2.body.id}:1`)}`)).body.status, 'voided');
  ok(`authorized $50.00 -> captured $30.00 (the other $20.00 is released, never taken); a second hold canceled -> voided at the bank`);

  step('Refunds: partial, too much, and five at once');
  const r1 = await api('POST', '/v1/refunds', { payment_intent: p1.body.id, amount: 2000 });
  assert.equal(r1.body.status, 'succeeded');
  const tooMuch = await api('POST', '/v1/refunds', { payment_intent: p1.body.id, amount: 9000 });
  assert.equal(tooMuch.status, 400);
  const five = await Promise.all(Array.from({ length: 5 }, () => api('POST', '/v1/refunds', { payment_intent: p1.body.id, amount: 2000 })));
  assert.equal(five.filter((r) => r.status === 200).length, 4);
  const after = (await api('GET', `/v1/payment_intents/${p1.body.id}`)).body;
  assert.equal(after.amount_refunded, 10000);
  ok(`refund $20 -> ok; $90 more -> 400 (only $80 left); 5 x $20 at once -> exactly 4 succeed: refunded ${usd(after.amount_refunded)} of $100, never more`);

  step('The bank times out: the outcome is UNKNOWN, so we ask instead of guessing');
  const t0 = Date.now();
  const slow = await pay(6600, await tokenize('4000 0000 0000 0259'));
  assert.equal(slow.body.status, 'processing');
  ok(`no answer from the bank within 2 s -> status "processing" (not failed: it may have gone through)`);
  const settled = await waitFor('reconciler', async () => { const r = (await api('GET', `/v1/payment_intents/${slow.body.id}`)).body; return r.status !== 'processing' ? r : null; });
  assert.equal(settled.status, 'succeeded');
  mine.push(slow.body.id);
  const { rows: [{ n: booked }] } = await db.query(`SELECT count(*)::int AS n FROM ledger_txns WHERE kind = 'capture' AND ref = $1`, [slow.body.id]);
  assert.equal(booked, 1);
  ok(`reconciler looked up reference ${slow.body.id}:1 at the bank -> approved -> succeeded after ${((Date.now() - t0) / 1000).toFixed(1)} s, booked once, charged once`);

  step('Webhooks: signed, retried until the merchant says 200, deduplicated by event id');
  // Let earlier events drain first, so the two failures land on the event we watch.
  await waitFor('earlier webhooks delivered', async () => (await db.query(
    `SELECT count(*)::int AS n FROM webhook_deliveries d JOIN events e ON e.id = d.event_id WHERE e.merchant_id = $1 AND d.status <> 'delivered'`, [shop.id])).rows[0].n === 0);
  await http(MERCHANT, 'POST', '/config', { body: { failNext: 2 } });
  const w = await pay(1234, pm);
  mine.push(w.body.id);
  const got = await waitFor('webhook', async () => (await http(MERCHANT, 'GET', '/received')).body.events.find((e) => e.object.id === w.body.id && e.type === 'payment_intent.succeeded'));
  const { rows: [d] } = await db.query('SELECT attempts, status FROM webhook_deliveries WHERE event_id = $1', [got.id]);
  assert.equal(d.status, 'delivered');
  assert.equal(d.attempts, 3);
  ok(`merchant returned 500 twice -> retried with backoff -> delivered on attempt ${d.attempts} (${got.id})`);
  const forged = JSON.stringify({ id: 'evt_forged', type: 'payment_intent.succeeded', data: { object: { id: 'pi_free_stuff' } } });
  const fr = await fetch(`${MERCHANT}/webhooks`, { method: 'POST', headers: { 'content-type': 'application/json', 'Stripe-Signature': sign('whsec_guess', forged) }, body: forged });
  assert.equal(fr.status, 400);
  ok('a forged "payment succeeded" webhook (wrong secret) -> merchant rejects it: 400 signature mismatch');

  step('Settlement and payouts: only available money can leave, one payout at a time');
  const avail = await waitFor('settlement', async () => { const x = (await api('GET', '/v1/balance')).body; return x.pending === 0 ? x : null; });
  ok(`after the settlement delay: pending ${usd(avail.pending)}, available ${usd(avail.available)}`);
  const over = await api('POST', '/v1/payouts', { amount: avail.available + 1 });
  assert.equal(over.status, 400);
  const half = Math.floor(avail.available / 2);
  const payouts = await Promise.all(Array.from({ length: 5 }, () => api('POST', '/v1/payouts', { amount: half })));
  assert.equal(payouts.filter((p) => p.status === 200).length, 2);
  const left = (await api('GET', '/v1/balance')).body.available;
  assert.equal(left, avail.available - 2 * half);
  ok(`payout of available + 1c -> 400; 5 simultaneous payouts of half -> exactly 2 paid, ${usd(left)} left (row lock, then read)`);

  step('The ledger defends itself');
  const edit = await db.query('UPDATE ledger_entries SET amount = amount + 100 WHERE id = (SELECT max(id) FROM ledger_entries)').then(() => 'allowed', (e) => e.message);
  assert.match(edit, /append-only/);
  const unbalanced = await (async () => {
    await db.query('BEGIN');
    const { rows: [t] } = await db.query(`INSERT INTO ledger_txns (kind, ref) VALUES ('test', $1) RETURNING id`, [`bad-${RUN}`]);
    await db.query(`INSERT INTO ledger_entries (txn_id, account, currency, amount) VALUES ($1, 'platform:fees', 'usd', -100)`, [t.id]);
    return db.query('COMMIT').then(() => 'committed', (e) => e.message);
  })();
  assert.match(unbalanced, /does not balance/);
  ok(`editing an entry -> "${edit}"`);
  ok(`a transaction that creates $1 from nothing -> COMMIT fails: "${unbalanced}"`);

  step('Load: 200 payments at once for one merchant');
  const big = (await http(API, 'POST', '/admin/merchants', { body: { name: `Big ${RUN}` } })).body;
  const amounts = Array.from({ length: 200 }, (_, i) => 1000 + i * 37);
  const tL = Date.now();
  const res = await Promise.all(amounts.map((amt) => http(API, 'POST', '/v1/payment_intents', { key: big.api_key, body: { amount: amt, payment_method: pm, confirm: true } })));
  assert.ok(res.every((r) => r.body.status === 'succeeded'));
  const bigBal = (await http(API, 'GET', '/v1/balance', { key: big.api_key })).body;
  const expected = amounts.reduce((s, x) => s + x - feeFor(x), 0);
  assert.equal(bigBal.pending + bigBal.available, expected);
  const check = (await http(API, 'GET', '/admin/ledger/check')).body;
  assert.equal(check.total, 0);
  assert.equal(check.unbalancedTxns, 0);
  ok(`200 payments in ${((Date.now() - tL) / 1000).toFixed(1)} s; merchant balance ${usd(expected)} to the cent`);
  ok(`whole ledger: ${check.entries} entries, sum = ${check.total}, unbalanced transactions = ${check.unbalancedTxns}`);

  step('Reconciliation: our books vs the bank\'s settlement report');
  const rogue = `rogue-${RUN}`;
  await http(BANK, 'POST', '/authorize', { body: { reference: rogue, pan: '4242424242424242', amount: 777, currency: 'usd', capture: true } });
  const report = (await http(API, 'POST', '/admin/reconcile')).body;
  const ours = new Set(mine.map((id) => id));
  assert.ok(report.amount_mismatch.every((m) => !ours.has(m.reference.split(':')[0])));
  assert.ok(report.missing_at_bank.every((m) => !ours.has(m.payment_intent)));
  assert.deepEqual(report.missing_in_ledger.filter((m) => m.reference.startsWith('rogue-') && m.reference.endsWith(RUN)), [{ reference: rogue, captured: 777 }]);
  ok(`${report.matched} transactions match the bank exactly, including the timed-out one`);
  ok(`a capture at the bank that we never booked (${rogue}, $7.77) -> flagged as missing_in_ledger for investigation`);

  await db.end();
  console.log('\n\x1b[32mAll checks passed.\x1b[0m');
}

main().catch((err) => {
  console.error('\n\x1b[31mFAILED:\x1b[0m', err.message);
  process.exit(1);
});
