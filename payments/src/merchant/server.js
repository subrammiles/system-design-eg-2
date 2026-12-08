// A merchant's backend receiving webhooks (external to the platform). It does what a well-behaved
// integration must: verify the signature on the RAW body, dedupe on the event id, answer fast.
//   POST /webhooks              the endpoint registered with the platform
//   POST /config { secret, failNext }   GET /received
import express from 'express';
import { verify } from '../shared/signature.js';

let secret = null;
let failNext = 0;
const received = new Map(); // event id -> { type, attempts }
const stats = { rejectedSignatures: 0, duplicates: 0, failedOnPurpose: 0 };
const app = express();

app.post('/webhooks', express.raw({ type: '*/*' }), (req, res) => {
  const body = req.body.toString();
  const why = secret ? verify(secret, body, req.get('Stripe-Signature')) : 'no webhook secret configured';
  if (why) { stats.rejectedSignatures++; return res.status(400).json({ error: why }); }
  if (failNext > 0) { failNext--; stats.failedOnPurpose++; return res.status(500).json({ error: 'database down (simulated)' }); }
  const event = JSON.parse(body);
  if (received.has(event.id)) { stats.duplicates++; return res.json({ ok: true, duplicate: true }); }
  received.set(event.id, { id: event.id, type: event.type, object: event.data.object });
  res.json({ ok: true });
});

app.use(express.json());
app.get('/health', (_req, res) => res.json({ status: 'ok' }));
app.post('/config', (req, res) => { secret = req.body.secret ?? secret; failNext = req.body.failNext ?? failNext; res.json({ ok: true }); });
app.get('/received', (_req, res) => res.json({ events: [...received.values()], stats }));

app.listen(Number(process.env.PORT ?? 3000), () => console.log('[merchant] listening'));
