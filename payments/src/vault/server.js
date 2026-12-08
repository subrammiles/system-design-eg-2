// Card vault: the ONLY service that ever handles a card number.
//
//   POST /v1/tokens  { card: { number, exp_month, exp_year, cvc } }  -> pm_... (called straight from the
//                    customer's browser / app, so card numbers never touch the merchant's servers either)
//   GET  /internal/payment_methods/:id                      card metadata (brand, last4), no number
//   POST /internal/authorize { payment_method, reference, amount, currency, capture }
//        decrypts the number in memory and forwards the authorization to the acquirer.
// Everything after authorization (capture, refund, void) uses the bank's auth id: no card number needed.
import { randomBytes } from 'node:crypto';
import express from 'express';
import { config, createPg, retry } from '../shared/clients.js';
import { brandOf, decryptPan, encryptPan, expired, fingerprint, luhnValid } from './card.js';

const pg = createPg(config.vaultDatabaseUrl, 10);
const masterKey = Buffer.from(config.vaultMasterKey, 'hex');
await retry('postgres', () => pg.query('SELECT 1'));

const app = express();
app.use(express.json());
const fail = (res, status, code, message) => res.status(status).json({ error: { type: 'card_error', code, message } });
const internal = (req, res, next) => (req.get('X-Internal-Token') === config.internalToken ? next() : res.status(403).json({ error: 'internal only' }));

app.get('/health', (_req, res) => res.json({ status: 'ok' }));

app.post('/v1/tokens', async (req, res) => {
  const { number, exp_month: m, exp_year: y, cvc } = req.body?.card ?? {};
  const pan = String(number ?? '').replace(/[\s-]/g, '');
  if (!luhnValid(pan)) return fail(res, 402, 'incorrect_number', 'Your card number is incorrect.');
  if (!(m >= 1 && m <= 12) || !y || expired(m, y)) return fail(res, 402, 'expired_card', 'Your card has expired.');
  if (!/^\d{3,4}$/.test(String(cvc ?? ''))) return fail(res, 402, 'incorrect_cvc', 'Your card\'s security code is incorrect.');
  // The CVC is checked and then dropped: it is never stored.
  const id = `pm_${randomBytes(10).toString('hex')}`;
  const { panCipher, dataKey } = encryptPan(masterKey, pan);
  const card = { brand: brandOf(pan), last4: pan.slice(-4), exp_month: m, exp_year: y, fingerprint: fingerprint(masterKey, pan) };
  await pg.query(
    'INSERT INTO cards (id, fingerprint, brand, last4, exp_month, exp_year, pan_cipher, data_key) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)',
    [id, card.fingerprint, card.brand, card.last4, m, y, panCipher, dataKey]);
  res.status(201).json({ id, object: 'payment_method', card });
});

app.get('/internal/payment_methods/:id', internal, async (req, res) => {
  const { rows: [c] } = await pg.query('SELECT id, brand, last4, exp_month, exp_year, fingerprint FROM cards WHERE id = $1', [req.params.id]);
  if (!c) return res.status(404).json({ error: { code: 'resource_missing' } });
  res.json(c);
});

app.post('/internal/authorize', internal, async (req, res) => {
  const { payment_method: pm, ...rest } = req.body ?? {};
  const { rows: [c] } = await pg.query('SELECT pan_cipher, data_key FROM cards WHERE id = $1', [pm]);
  if (!c) return res.status(404).json({ error: { code: 'resource_missing' } });
  const pan = decryptPan(masterKey, { panCipher: c.pan_cipher, dataKey: c.data_key });
  try {
    const r = await fetch(`${config.acquirerUrl}/authorize`, {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ ...rest, pan }), signal: AbortSignal.timeout(config.acquirerTimeoutMs),
    });
    res.status(r.status).json(await r.json());
  } catch {
    // The bank may or may not have approved it. Say so honestly: the caller must not assume either.
    res.status(504).json({ outcome: 'unknown', reference: rest.reference });
  }
});

app.listen(config.port, () => console.log('[vault] listening'));
