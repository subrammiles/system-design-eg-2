// API gateway + catalog / search / cart / checkout / orders / reviews.
//
//   POST /users {name, city}                                   (returns a bearer token)
//   POST /admin/products {..., stock: {W-MUM: n}}   PATCH /admin/products/:id {price_cents}
//   GET  /products/:id            cache-aside (X-Cache: HIT|MISS); includes "frequently bought together"
//   GET  /search?q=&brand=&category=&min=&max=&sort=   Elasticsearch, cached briefly (X-Cache)
//   cart (Bearer token, or X-Session for a guest):  POST /cart/items  DELETE /cart/items/:id  GET /cart  POST /cart/merge
//   POST /checkout {payment: {method, card}}  + Idempotency-Key header   -> 202, processed from a queue
//   GET  /orders  GET /orders/:id (timeline + shipments)   POST /webhooks/payment (signed)
//   POST /products/:id/reviews (verified purchasers only)  GET /notifications
import express from 'express';
import { createHash, createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
import { issueToken, verifyToken } from '../shared/auth.js';
import { createPg, createProducer, createRedis, es, retry, withTx } from '../shared/clients.js';
import { config } from '../shared/config.js';
import { mergeCarts, priceCart, searchBody } from '../shared/rules.js';

const pool = createPg(40);
await retry('postgres', () => pool.query('SELECT 1 FROM products LIMIT 1'));
const redis = createRedis();
const producer = await createProducer();
const id = (p) => `${p}-${randomBytes(5).toString('hex').toUpperCase()}`;
const app = express();
class ApiError extends Error { constructor(status, code, message) { super(message); Object.assign(this, { status, code }); } }
const wrap = (fn) => (req, res, next) => Promise.resolve(fn(req, res)).catch(next);
app.get('/health', (_req, res) => res.json({ ok: true }));

// webhooks need the raw body to verify the signature, so they are registered before express.json()
app.post('/webhooks/payment', express.raw({ type: '*/*' }), wrap(async (req, res) => {
  const expected = Buffer.from(createHmac('sha256', config.payments.webhookSecret).update(req.body).digest('hex'));
  const got = Buffer.from(String(req.get('x-signature') ?? ''));
  if (got.length !== expected.length || !timingSafeEqual(got, expected)) throw new ApiError(401, 'BAD_SIGNATURE', 'bad signature');
  const e = JSON.parse(req.body);
  // at-least-once delivery from the gateway: the (charge, status) primary key keeps only the first copy
  const r = await pool.query('INSERT INTO payment_events (charge_id, status, order_id) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING', [e.charge_id, e.status, e.order_id]);
  if (r.rowCount) await producer.send(config.topics.payments, e.order_id, { type: 'PAYMENT_RESULT', ...e });
  else await redis.hincrby('stats:webhooks', 'duplicates_ignored', 1);
  res.json({ ok: true });
}));
app.use(express.json());

// ---------------------------------------------------------------- identity + rate limiting (gateway concerns)
function identity(req) {
  const uid = verifyToken((req.get('authorization') ?? '').replace(/^Bearer /i, ''), config.authSecret);
  if (uid) return { user: uid, cartKey: `cart:${uid}` };
  const s = req.get('x-session');
  return s ? { guest: s, cartKey: `cart:guest:${s}` } : {};
}
const BUCKET = `local burst, rate = tonumber(ARGV[1]), tonumber(ARGV[2])
local t = redis.call('TIME'); local now = t[1] * 1000 + math.floor(t[2] / 1000)
local s = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = math.min(burst, (tonumber(s[1]) or burst) + (now - (tonumber(s[2]) or now)) / 1000 * rate)
local ok = 0
if tokens >= 1 then tokens = tokens - 1; ok = 1 end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', now)
redis.call('PEXPIRE', KEYS[1], math.ceil(burst / rate * 1000) + 1000)
return ok`;
const limit = (cls) => (req, _res, next) => {
  const who = identity(req);
  if (!who.user && !who.guest) return next(); // anonymous endpoints (sign-up) are limited at the edge by IP, not here
  const { burst, perSec } = config.rateLimit[cls];
  return redis.eval(BUCKET, 1, `rl:${cls}:${who.user ?? who.guest}`, burst, perSec)
    .then((ok) => next(ok ? undefined : new ApiError(429, 'RATE_LIMITED', `too many ${cls} requests, slow down`)), next);
};
app.use((req, res, next) => (req.path.startsWith('/admin') ? next() : limit('api')(req, res, next)));
function needUser(req) { const w = identity(req); if (!w.user) throw new ApiError(401, 'UNAUTHORIZED', 'sign in required'); return w.user; }

app.post('/users', wrap(async (req, res) => {
  const city = req.body?.city;
  if (!config.cities[city]) throw new ApiError(400, 'BAD_CITY', `city must be one of ${Object.keys(config.cities)}`);
  const uid = id('U');
  await pool.query('INSERT INTO users (user_id, name, city) VALUES ($1, $2, $3)', [uid, req.body?.name ?? uid, city]);
  res.status(201).json({ user_id: uid, token: issueToken(uid, config.authSecret) });
}));

// ---------------------------------------------------------------- catalog
const productEvent = async (pid) => {
  const p = (await pool.query('SELECT * FROM products WHERE product_id = $1', [pid])).rows[0];
  await redis.del(`product:${pid}`); // invalidate the cached product page
  await producer.send(config.topics.catalog, pid, { type: 'PRODUCT_UPSERTED', ...p });
};
app.post('/admin/products', wrap(async (req, res) => {
  const b = req.body ?? {};
  const pid = id('P');
  await withTx(pool, async (c) => {
    await c.query(`INSERT INTO products (product_id, seller, name, brand, category, description, price_cents, attributes) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
      [pid, b.seller ?? b.brand, b.name, b.brand, b.category, b.description ?? '', b.price_cents, b.attributes ?? {}]);
    for (const [w, n] of Object.entries(b.stock ?? {})) await c.query('INSERT INTO inventory (product_id, warehouse_id, on_hand) VALUES ($1, $2, $3)', [pid, w, n]);
  });
  await productEvent(pid);
  res.status(201).json({ product_id: pid });
}));
app.patch('/admin/products/:id', wrap(async (req, res) => {
  const r = await pool.query('UPDATE products SET price_cents = COALESCE($2, price_cents), updated_at = now() WHERE product_id = $1', [req.params.id, req.body?.price_cents ?? null]);
  if (!r.rowCount) throw new ApiError(404, 'NOT_FOUND', 'no such product');
  await productEvent(req.params.id);
  res.json({ ok: true });
}));
async function productPage(pid) {
  const hit = await redis.get(`product:${pid}`);
  if (hit) return { page: JSON.parse(hit), cache: 'HIT' };
  const p = (await pool.query(`SELECT p.*, COALESCE((SELECT sum(on_hand - reserved) FROM inventory i WHERE i.product_id = p.product_id), 0)::int AS available
    FROM products p WHERE product_id = $1`, [pid])).rows[0];
  if (!p) return { page: null };
  const page = { ...p, rating_avg: Number(p.rating_avg), in_stock: p.available > 0 };
  await redis.set(`product:${pid}`, JSON.stringify(page), 'EX', config.cache.productTtlS);
  return { page, cache: 'MISS' };
}
app.get('/products/:id', wrap(async (req, res) => {
  const { page, cache } = await productPage(req.params.id);
  if (!page) throw new ApiError(404, 'NOT_FOUND', 'no such product');
  // "frequently bought together" is live (a Redis ZSET maintained from confirmed orders), not part of the cached page
  const fbt = await redis.zrevrange(`fbt:${req.params.id}`, 0, 2, 'WITHSCORES');
  const names = fbt.length ? new Map((await pool.query('SELECT product_id, name FROM products WHERE product_id = ANY($1)', [fbt.filter((_, i) => i % 2 === 0)])).rows.map((r) => [r.product_id, r.name])) : new Map();
  res.set('x-cache', cache).json({ ...page, bought_together: fbt.filter((_, i) => i % 2 === 0).map((p, i) => ({ product_id: p, name: names.get(p), times: Number(fbt[i * 2 + 1]) })) });
}));

// ---------------------------------------------------------------- search
app.get('/search', wrap(async (req, res) => {
  const q = { q: String(req.query.q ?? '').trim().toLowerCase(), brand: req.query.brand, category: req.query.category, sort: req.query.sort,
    minPrice: req.query.min ? Number(req.query.min) : undefined, maxPrice: req.query.max ? Number(req.query.max) : undefined, from: Number(req.query.from ?? 0) };
  const key = `search:${createHash('sha1').update(JSON.stringify(q)).digest('hex')}`;
  const hit = await redis.get(key);
  if (hit) return res.set('x-cache', 'HIT').json(JSON.parse(hit));
  const r = await es('POST', '/products/_search', searchBody(q));
  const body = {
    total: r.hits.total.value,
    results: r.hits.hits.map((h) => ({ product_id: h._id, name: h._source.name, brand: h._source.brand, price_cents: h._source.price_cents, rating_avg: h._source.rating_avg, sales: h._source.sales, score: Number(h._score?.toFixed(3) ?? 0) })),
    facets: { brands: r.aggregations.brands.buckets.map((b) => ({ brand: b.key, count: b.doc_count })), price: r.aggregations.price.buckets.map((b) => ({ range: b.key, count: b.doc_count })) },
  };
  await redis.set(key, JSON.stringify(body), 'EX', config.cache.searchTtlS);
  return res.set('x-cache', 'MISS').json(body);
}));

// ---------------------------------------------------------------- cart (Redis hash per user / guest session)
const readCart = async (k) => Object.fromEntries(Object.entries(await redis.hgetall(k)).map(([p, v]) => [p, JSON.parse(v)]));
async function cartView(k) {
  const lines = await readCart(k);
  const ps = new Map((await pool.query('SELECT product_id, name, price_cents FROM products WHERE product_id = ANY($1)', [Object.keys(lines)])).rows.map((r) => [r.product_id, r]));
  return priceCart(lines, ps);
}
app.post('/cart/items', wrap(async (req, res) => {
  const { cartKey } = identity(req);
  if (!cartKey) throw new ApiError(401, 'NO_SESSION', 'send a token or an X-Session header');
  const p = (await pool.query('SELECT price_cents FROM products WHERE product_id = $1', [req.body?.product_id])).rows[0];
  if (!p) throw new ApiError(404, 'NOT_FOUND', 'no such product');
  const qty = Math.max(1, Math.min(10, Number(req.body?.qty ?? 1)));
  await redis.multi().hset(cartKey, req.body.product_id, JSON.stringify({ qty, added_price_cents: Number(p.price_cents) })).expire(cartKey, 30 * 86400).exec();
  res.json(await cartView(cartKey));
}));
app.delete('/cart/items/:id', wrap(async (req, res) => { const { cartKey } = identity(req); await redis.hdel(cartKey, req.params.id); res.json(await cartView(cartKey)); }));
app.get('/cart', wrap(async (req, res) => { const { cartKey } = identity(req); if (!cartKey) throw new ApiError(401, 'NO_SESSION', 'no cart'); res.json(await cartView(cartKey)); }));
app.post('/cart/merge', wrap(async (req, res) => {
  const uid = needUser(req);
  const guestKey = `cart:guest:${req.get('x-session')}`;
  const merged = mergeCarts(await readCart(`cart:${uid}`), await readCart(guestKey));
  const m = redis.multi().del(`cart:${uid}`, guestKey);
  if (Object.keys(merged).length) m.hset(`cart:${uid}`, Object.fromEntries(Object.entries(merged).map(([k, v]) => [k, JSON.stringify(v)])));
  await m.exec();
  res.json(await cartView(`cart:${uid}`));
}));

// ---------------------------------------------------------------- checkout (accepted fast, processed from a queue)
const METHODS = new Set(['CARD', 'UPI', 'WALLET', 'COD']);
app.post('/checkout', limit('checkout'), wrap(async (req, res) => {
  const uid = needUser(req);
  const key = req.get('idempotency-key');
  if (!key) throw new ApiError(400, 'IDEMPOTENCY_KEY', 'Idempotency-Key header required');
  const pay = req.body?.payment ?? {};
  if (!METHODS.has(pay.method)) throw new ApiError(400, 'BAD_PAYMENT', `payment.method must be one of ${[...METHODS]}`);
  const existing = (await pool.query('SELECT order_id, status FROM orders WHERE user_id = $1 AND idempotency_key = $2', [uid, key])).rows[0];
  if (existing) return res.status(200).json({ ...existing, duplicate: true }); // a double click / retry: same order
  const { items, total_cents: total } = await cartView(`cart:${uid}`);
  if (!items.length) throw new ApiError(400, 'EMPTY_CART', 'cart is empty');
  if (items.some((i) => i.unavailable)) throw new ApiError(409, 'UNAVAILABLE', 'an item in the cart is no longer sold');
  const city = (await pool.query('SELECT city FROM users WHERE user_id = $1', [uid])).rows[0].city;
  const oid = id('O');
  try {
    await withTx(pool, async (c) => {
      await c.query(`INSERT INTO orders (order_id, user_id, status, payment_method, card, total_cents, city, idempotency_key) VALUES ($1, $2, 'PLACED', $3, $4, $5, $6, $7)`,
        [oid, uid, pay.method, pay.card ?? null, total, city, key]);
      for (const i of items) await c.query('INSERT INTO order_items (order_id, product_id, qty, price_cents) VALUES ($1, $2, $3, $4)', [oid, i.product_id, i.qty, i.price_cents]);
      await c.query(`INSERT INTO order_events (order_id, status) VALUES ($1, 'PLACED')`, [oid]);
    });
  } catch (e) {
    if (e.code === '23505') { const o = (await pool.query('SELECT order_id, status FROM orders WHERE user_id = $1 AND idempotency_key = $2', [uid, key])).rows[0]; return res.status(200).json({ ...o, duplicate: true }); }
    throw e;
  }
  await redis.del(`cart:${uid}`);
  await producer.send(config.topics.checkout, oid, { type: 'CHECKOUT', order_id: oid });
  return res.status(202).json({ order_id: oid, status: 'PLACED', total_cents: total });
}));

// ---------------------------------------------------------------- orders, reviews, notifications
app.get('/orders/:id', wrap(async (req, res) => {
  const uid = needUser(req);
  const o = (await pool.query('SELECT order_id, status, reason, payment_method, payment_status, total_cents, city, created_at FROM orders WHERE order_id = $1 AND user_id = $2', [req.params.id, uid])).rows[0];
  if (!o) throw new ApiError(404, 'NOT_FOUND', 'no such order');
  const [items, events, shipments] = await Promise.all([
    pool.query('SELECT product_id, qty, price_cents FROM order_items WHERE order_id = $1', [o.order_id]),
    pool.query('SELECT status, note, at FROM order_events WHERE order_id = $1 ORDER BY id', [o.order_id]),
    pool.query(`SELECT s.shipment_id, s.warehouse_id, s.status, s.items, (SELECT json_agg(e.status ORDER BY e.id) FROM shipment_events e WHERE e.shipment_id = s.shipment_id) AS timeline
      FROM shipments s WHERE order_id = $1 ORDER BY shipment_id`, [o.order_id]),
  ]);
  res.json({ ...o, items: items.rows, timeline: events.rows, shipments: shipments.rows });
}));
app.get('/orders', wrap(async (req, res) => {
  res.json((await pool.query('SELECT order_id, status, total_cents, created_at FROM orders WHERE user_id = $1 ORDER BY created_at DESC LIMIT 50', [needUser(req)])).rows);
}));
app.post('/products/:id/reviews', wrap(async (req, res) => {
  const uid = needUser(req);
  const rating = Number(req.body?.rating);
  if (!(rating >= 1 && rating <= 5)) throw new ApiError(400, 'BAD_RATING', 'rating 1-5');
  const bought = await pool.query(`SELECT 1 FROM orders o JOIN order_items i USING (order_id) WHERE o.user_id = $1 AND i.product_id = $2 AND o.status = 'DELIVERED' LIMIT 1`, [uid, req.params.id]);
  if (!bought.rowCount) throw new ApiError(403, 'NOT_VERIFIED', 'only customers who received this product can review it');
  try {
    await withTx(pool, async (c) => {
      await c.query('INSERT INTO reviews (product_id, user_id, rating, text) VALUES ($1, $2, $3, $4)', [req.params.id, uid, rating, String(req.body?.text ?? '')]);
      await c.query(`UPDATE products SET rating_count = rating_count + 1, rating_avg = (rating_avg * rating_count + $2) / (rating_count + 1) WHERE product_id = $1`, [req.params.id, rating]);
    });
  } catch (e) { if (e.code === '23505') throw new ApiError(409, 'ALREADY_REVIEWED', 'you already reviewed this product'); throw e; }
  await productEvent(req.params.id);
  res.status(201).json({ ok: true });
}));
app.get('/notifications', wrap(async (req, res) => {
  res.json((await pool.query('SELECT kind, channels, text, created_at FROM notifications WHERE user_id = $1 ORDER BY id', [needUser(req)])).rows);
}));
app.get('/admin/stats', wrap(async (_req, res) => res.json({ webhooks: await redis.hgetall('stats:webhooks') })));

// eslint-disable-next-line no-unused-vars
app.use((err, _req, res, _next) => {
  const status = err.status ?? (err.type === 'entity.parse.failed' ? 400 : 500);
  if (status >= 500) console.error('[api]', err);
  res.status(status).json({ code: err.code ?? 'INTERNAL', error: status >= 500 ? 'internal error' : err.message });
});
app.listen(config.port, () => console.log(`[api] :${config.port}`));
