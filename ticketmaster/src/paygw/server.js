// Simulated card processor (think Stripe). Charges are idempotent on the Idempotency-Key header:
// the same key always returns the same charge, so a retried or double-submitted payment can't
// charge twice, even when the retry goes to a different API instance.
//
//   POST /charges { card, amountCents }   Idempotency-Key   -> 200 succeeded | 402 declined
//   POST /charges/:id/refund
//   GET  /charges?key=                    (for the demo)
//
// Test cards: 4242 4242 4242 4242 ok, 4000 0000 0000 0002 declined, 4000 0000 0000 0077 slow (3 s).
import { randomUUID } from 'node:crypto';
import express from 'express';

const charges = new Map(); // id -> charge
const byKey = new Map();   // idempotency key -> Promise<charge>
const app = express();
app.use(express.json());
app.get('/health', (_req, res) => res.json({ status: 'ok' }));

async function charge(card, amountCents, key) {
  const digits = String(card).replace(/\D/g, '');
  if (digits.endsWith('0077')) await new Promise((r) => setTimeout(r, 3000));
  else await new Promise((r) => setTimeout(r, 30 + Math.random() * 40));
  const c = { id: `ch_${randomUUID().replace(/-/g, '').slice(0, 14)}`, key, amountCents, last4: digits.slice(-4), status: digits.endsWith('0002') ? 'declined' : 'succeeded', refunded: false };
  charges.set(c.id, c);
  return c;
}

app.post('/charges', async (req, res) => {
  const key = req.get('Idempotency-Key');
  if (!key) return res.status(400).json({ error: 'Idempotency-Key required' });
  // Store the promise, not the result: a concurrent duplicate waits for the same charge.
  if (!byKey.has(key)) byKey.set(key, charge(req.body.card, req.body.amountCents, key));
  const c = await byKey.get(key);
  res.status(c.status === 'succeeded' ? 200 : 402).json(c);
});

app.post('/charges/:id/refund', (req, res) => {
  const c = charges.get(req.params.id);
  if (!c) return res.status(404).json({ error: 'no such charge' });
  c.refunded = true;
  res.json(c);
});

app.get('/charges', (req, res) => res.json([...charges.values()].filter((c) => !req.query.key || c.key === req.query.key)));

app.listen(Number(process.env.PORT ?? 3000), () => console.log('[paygw] listening'));
