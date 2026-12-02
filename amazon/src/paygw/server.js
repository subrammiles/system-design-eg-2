// A stand-in for an EXTERNAL payment gateway (Razorpay / Stripe). It behaves like one:
//   POST /charges   -> 202 at once; the result arrives later as a SIGNED webhook
//   idempotent      -> the same idempotency key never charges twice
//   at least once   -> every webhook is delivered twice (gateways retry), so the shop must de-duplicate
//   test cards      -> ...0002 declined, ...0003 succeeds but only after SLOW_MS (outlives the shop's hold)
//   POST /refunds
import express from 'express';
import { createHmac, randomBytes } from 'node:crypto';

const port = Number(process.env.PORT ?? 4000);
const secret = process.env.WEBHOOK_SECRET ?? 'dev-only-webhook-secret';
const slowMs = Number(process.env.SLOW_MS ?? 6000);
const charges = new Map();
const refunds = [];
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const app = express();
app.use(express.json());

async function webhook(url, body) {
  const raw = JSON.stringify(body);
  const sig = createHmac('sha256', secret).update(raw).digest('hex');
  for (let copy = 0; copy < 2; copy++) {
    for (let attempt = 0; attempt < 5; attempt++) {
      try {
        const r = await fetch(url, { method: 'POST', headers: { 'content-type': 'application/json', 'x-signature': sig }, body: raw });
        if (r.ok) break;
      } catch { /* retry */ }
      await sleep(300 * (attempt + 1));
    }
    await sleep(50);
  }
}
app.post('/charges', (req, res) => {
  const { idempotency_key: key, amount_cents: amount, method, card, callback_url: cb, order_id: orderId } = req.body ?? {};
  if (charges.has(key)) return res.status(200).json(charges.get(key)); // retried request: same charge
  const c = { charge_id: `ch_${randomBytes(6).toString('hex')}`, order_id: orderId, amount_cents: amount, method, status: 'PENDING' };
  charges.set(key, c);
  const decline = method === 'CARD' && String(card).endsWith('0002');
  const slow = method === 'CARD' && String(card).endsWith('0003');
  setTimeout(() => {
    c.status = decline ? 'FAILED' : 'SUCCEEDED';
    webhook(cb, { charge_id: c.charge_id, order_id: orderId, status: c.status, amount_cents: amount, reason: decline ? 'card declined' : null });
  }, slow ? slowMs : 150 + Math.random() * 250);
  return res.status(202).json(c);
});
app.post('/refunds', (req, res) => {
  const c = [...charges.values()].find((x) => x.charge_id === req.body?.charge_id);
  if (!c || c.status !== 'SUCCEEDED') return res.status(409).json({ error: 'nothing to refund' });
  c.status = 'REFUNDED'; refunds.push(c.charge_id);
  return res.json({ refunded: true, charge_id: c.charge_id });
});
app.get('/charges/:id', (req, res) => res.json([...charges.values()].find((x) => x.charge_id === req.params.id) ?? null));
app.get('/health', (_req, res) => res.json({ ok: true }));
app.listen(port, () => console.log(`[paygw] :${port} (slow cards ${slowMs} ms)`));
