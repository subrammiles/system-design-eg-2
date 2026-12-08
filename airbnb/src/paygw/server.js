// Simulated card processor with the authorize / capture model used for bookings:
// authorize = reserve the money on the guest's card (not charged), capture = charge it,
// void = release an authorization, refund = return captured money.
// Every operation is keyed by `reference` (the reservation id), so retries are idempotent.
//
//   POST /authorize { reference, amount, card }   402 if declined
//   POST /capture { reference }   POST /void { reference }   POST /refund { reference, amount }
//   GET  /payments/:reference     GET /stats
// Test cards: 4242 4242 4242 4242 ok, 4000 0000 0000 0002 declined.
import express from 'express';

const payments = new Map(); // reference -> { amount, state: authorized|captured|voided, refunded }
const app = express();
app.use(express.json());
app.get('/health', (_req, res) => res.json({ status: 'ok' }));
const later = () => new Promise((r) => setTimeout(r, 20 + Math.random() * 30));

app.post('/authorize', async (req, res) => {
  const { reference, amount, card = '' } = req.body;
  await later();
  if (payments.has(reference)) return res.json(payments.get(reference)); // retry: same answer
  if (String(card).replace(/\D/g, '').endsWith('0002')) return res.status(402).json({ error: 'card_declined' });
  const p = { reference, amount, state: 'authorized', refunded: 0 };
  payments.set(reference, p);
  res.json(p);
});

const transition = (from, to) => async (req, res) => {
  await later();
  const p = payments.get(req.body.reference);
  if (!p) return res.status(404).json({ error: 'no such authorization' });
  if (p.state === to) return res.json(p);
  if (p.state !== from) return res.status(409).json({ error: `payment is ${p.state}` });
  p.state = to;
  res.json(p);
};
app.post('/capture', transition('authorized', 'captured'));
app.post('/void', transition('authorized', 'voided'));

app.post('/refund', async (req, res) => {
  await later();
  const p = payments.get(req.body.reference);
  if (!p || p.state !== 'captured') return res.status(409).json({ error: 'nothing captured to refund' });
  if (!p.refundDone) { p.refunded = Math.min(p.amount, req.body.amount); p.refundDone = true; } // one refund per reservation
  res.json(p);
});

app.get('/payments/:reference', (req, res) => {
  const p = payments.get(req.params.reference);
  return p ? res.json(p) : res.status(404).json({ error: 'not found' });
});

app.get('/stats', (_req, res) => {
  const all = [...payments.values()];
  const count = (s) => all.filter((p) => p.state === s).length;
  res.json({
    authorized_open: count('authorized'), captured: count('captured'), voided: count('voided'),
    captured_amount: all.filter((p) => p.state === 'captured').reduce((s, p) => s + p.amount, 0),
    refunded_amount: all.reduce((s, p) => s + p.refunded, 0),
  });
});

app.listen(Number(process.env.PORT ?? 3000), () => console.log('[paygw] listening'));
