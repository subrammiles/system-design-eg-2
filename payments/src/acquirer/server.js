// Simulated acquirer + card network + issuing bank (external to the payment platform).
// Idempotent on `reference`: the same authorization request twice returns the first result.
//
//   POST /authorize { reference, pan, amount, currency, capture }  -> approved { auth_id } | declined { decline_code }
//   POST /capture { auth_id, amount }    POST /void { auth_id }    POST /refund { auth_id, amount, reference }
//   GET  /transactions/:reference        look up an authorization (used after a timeout)
//   GET  /settlement                     what actually moved: the bank's side of reconciliation
// Test cards: 4242 4242 4242 4242 approved · 4000 0000 0000 0002 declined · 4000 0000 0000 9995
// insufficient funds · 4000 0000 0000 0259 approved but the response takes 5 s (caller times out).
import { randomBytes } from 'node:crypto';
import express from 'express';

const byRef = new Map();  // reference -> txn
const byAuth = new Map(); // auth_id -> txn
const refunds = new Map(); // refund reference -> result
const app = express();
app.use(express.json());
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const view = (t) => ({ reference: t.reference, auth_id: t.auth_id, status: t.status, amount: t.amount, currency: t.currency, captured: t.captured, refunded: t.refunded, decline_code: t.decline_code, last4: t.last4 });

app.get('/health', (_req, res) => res.json({ status: 'ok' }));

app.post('/authorize', async (req, res) => {
  const { reference, pan, amount, currency, capture } = req.body;
  if (!byRef.has(reference)) {
    const declined = { '4000000000000002': 'generic_decline', '4000000000009995': 'insufficient_funds' }[pan];
    const t = { reference, amount, currency, last4: String(pan).slice(-4), captured: 0, refunded: 0, auth_id: null };
    if (declined) Object.assign(t, { status: 'declined', decline_code: declined });
    else Object.assign(t, { status: capture ? 'captured' : 'authorized', auth_id: `auth_${randomBytes(6).toString('hex')}`, captured: capture ? amount : 0 });
    byRef.set(reference, t);
    if (t.auth_id) byAuth.set(t.auth_id, t);
    if (pan === '4000000000000259') await sleep(5000); // approved, but the answer is late
  }
  const t = byRef.get(reference);
  res.status(t.status === 'declined' ? 402 : 200).json(view(t));
});

app.post('/capture', (req, res) => {
  const t = byAuth.get(req.body.auth_id);
  if (!t || !['authorized', 'captured'].includes(t.status)) return res.status(400).json({ error: 'not capturable' });
  if (t.status === 'authorized') {
    if (req.body.amount > t.amount) return res.status(400).json({ error: 'amount exceeds authorization' });
    Object.assign(t, { status: 'captured', captured: req.body.amount }); // the rest of the hold is released
  }
  res.json(view(t));
});

app.post('/void', (req, res) => {
  const t = byAuth.get(req.body.auth_id);
  if (!t || !['authorized', 'voided'].includes(t.status)) return res.status(400).json({ error: 'not voidable' });
  t.status = 'voided';
  res.json(view(t));
});

app.post('/refund', (req, res) => {
  const { auth_id: authId, amount, reference } = req.body;
  if (!refunds.has(reference)) {
    const t = byAuth.get(authId);
    if (!t || t.status !== 'captured' || t.refunded + amount > t.captured) return res.status(400).json({ error: 'not refundable' });
    t.refunded += amount;
    refunds.set(reference, { reference, auth_id: authId, amount, status: 'succeeded' });
  }
  res.json(refunds.get(reference));
});

app.get('/transactions/:reference', (req, res) => {
  const t = byRef.get(req.params.reference);
  if (!t) return res.status(404).json({ error: 'no such transaction' });
  res.json(view(t));
});

app.get('/settlement', (_req, res) => res.json([...byRef.values()].filter((t) => t.captured > 0).map(view)));

app.listen(Number(process.env.PORT ?? 3000), () => console.log('[acquirer] listening'));
