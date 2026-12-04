// Booking API (stateless: run as many as you like behind a load balancer).
//
//   POST   /admin/events                         create an event and its seats
//   GET    /events/:id/seats                     seat map (available / held / sold)
//   POST   /events/:id/queue                     join the waiting room            (hot events)
//   GET    /events/:id/queue/me                  position, or an access token once admitted
//   POST   /events/:id/holds                     { seats: [...] } or { quantity }   -> hold (expires)
//   DELETE /events/:id/holds/:holdId             release
//   POST   /events/:id/holds/:holdId/purchase    { card }   -> order + tickets
//   GET    /users/:user/orders
// The user is the X-User header (authentication is out of scope here).
import { createHash, randomUUID } from 'node:crypto';
import express from 'express';
import { config, createPg, createRedis, retry } from '../shared/clients.js';
import { defineScripts, keys } from '../shared/holds.js';
import { buildSeats } from '../shared/layout.js';
import { signAccess, verifyAccess } from '../shared/token.js';

const pg = createPg();
const redis = defineScripts(createRedis());
await retry('postgres', () => pg.query('SELECT 1'));

const app = express();
app.use(express.json());
const wrap = (fn) => (req, res, next) => fn(req, res).catch(next);
const fail = (res, status, error, extra = {}) => res.status(status).json({ error, ...extra });

// ---------------------------------------------------------------- event + seat cache
// Events and seat layouts never change after creation, so each instance caches them in memory.
const eventCache = new Map();
async function getEvent(id) {
  if (!/^[0-9a-f-]{36}$/.test(id)) return null;
  if (!eventCache.has(id)) {
    const { rows: [e] } = await pg.query('SELECT * FROM events WHERE id = $1', [id]);
    if (!e) return null;
    const { rows: seats } = await pg.query('SELECT seat_id, row_label, number, price_cents FROM seats WHERE event_id = $1 ORDER BY position', [id]);
    eventCache.set(id, { ...e, seats, price: new Map(seats.map((s) => [s.seat_id, s.price_cents])) });
  }
  return eventCache.get(id);
}

/** Redis holds the live seat state; if it's missing (Redis restarted), rebuild it from Postgres. */
async function ensureSeatState(eventId) {
  if (await redis.exists(keys.seats(eventId))) return;
  const { rows } = await pg.query('SELECT seat_id, status FROM seats WHERE event_id = $1 ORDER BY position', [eventId]);
  const loaded = await redis.loadSeats(keys.seats(eventId), keys.order(eventId), ...rows.flatMap((r) => [r.seat_id, r.status === 'sold' ? 'S' : '']));
  if (loaded) console.log(`[${config.instance}] rebuilt seat state of ${eventId} from Postgres (${rows.length} seats)`);
}

app.get('/health', (_req, res) => res.json({ status: 'ok', instance: config.instance }));

app.post('/admin/events', wrap(async (req, res) => {
  const { name = 'Concert', venue = 'Arena', rows = 10, seatsPerRow = 40, saleStartsInMs = 0, queue = false, maxPerUser = 4 } = req.body ?? {};
  const id = randomUUID();
  const seats = buildSeats(rows, seatsPerRow);
  await pg.query('INSERT INTO events (id, name, venue, sale_starts_at, queue_enabled, max_per_user) VALUES ($1, $2, $3, now() + $4 * interval \'1 millisecond\', $5, $6)',
    [id, name, venue, saleStartsInMs, queue, maxPerUser]);
  await pg.query(
    `INSERT INTO seats (event_id, seat_id, row_label, number, position, price_cents)
     SELECT $1, * FROM unnest($2::text[], $3::text[], $4::int[], $5::int[], $6::int[])`,
    [id, seats.map((s) => s.seatId), seats.map((s) => s.row), seats.map((s) => s.number), seats.map((s) => s.position), seats.map((s) => s.priceCents)]);
  await ensureSeatState(id);
  res.status(201).json({ id, seats: seats.length });
}));

// ---------------------------------------------------------------- seat map
// The hottest read of all (everyone refreshes it). A 200 ms per-instance cache is fine: the map
// is only a guide; the hold script is the arbiter, and a stale map just means "seat taken, pick another".
const mapCache = new Map();
app.get('/events/:id/seats', wrap(async (req, res) => {
  const e = await getEvent(req.params.id);
  if (!e) return fail(res, 404, 'NO_SUCH_EVENT');
  const cached = mapCache.get(e.id);
  if (cached && Date.now() - cached.at < 200) return res.json(cached.body);
  await ensureSeatState(e.id);
  const state = await redis.hgetall(keys.seats(e.id));
  const now = Date.now();
  const counts = { available: 0, held: 0, sold: 0 };
  const seats = e.seats.map((s) => {
    const v = state[s.seat_id] ?? '';
    const status = v === 'S' ? 'sold' : v.startsWith('H|') && Number(v.split('|')[2]) > now ? 'held' : 'available';
    counts[status]++;
    return { id: s.seat_id, priceCents: s.price_cents, status };
  });
  const body = { eventId: e.id, name: e.name, counts, seats };
  mapCache.set(e.id, { at: Date.now(), body });
  res.json(body);
}));

// ---------------------------------------------------------------- waiting room
app.post('/events/:id/queue', wrap(async (req, res) => {
  const e = await getEvent(req.params.id);
  const user = req.get('X-User');
  if (!e || !e.queue_enabled) return fail(res, 404, 'NO_WAITING_ROOM');
  if (!user) return fail(res, 401, 'X-User required');
  const q = `queue:{${e.id}}`;
  const beforeSale = Date.now() < new Date(e.sale_starts_at).getTime();
  // Early arrivals get a random place (fair lottery at on-sale time); later ones queue in order behind them.
  const score = beforeSale ? Math.random() : 1 + (await redis.incr(`queueseq:{${e.id}}`));
  await redis.zadd(q, 'NX', score, user); // NX: refreshing the page doesn't lose (or improve) your place
  res.status(202).json({ status: 'waiting', position: (await redis.zrank(q, user)) + 1, lottery: beforeSale });
}));

app.get('/events/:id/queue/me', wrap(async (req, res) => {
  const e = await getEvent(req.params.id);
  const user = req.get('X-User');
  if (!e || !e.queue_enabled) return fail(res, 404, 'NO_WAITING_ROOM');
  if (await redis.sismember(`admitted:{${e.id}}`, user)) {
    return res.json({ status: 'admitted', accessToken: signAccess(config.tokenSecret, { event: e.id, user, ttlS: config.accessTokenTtlS }) });
  }
  const rank = await redis.zrank(`queue:{${e.id}}`, user);
  if (rank === null) return fail(res, 404, 'NOT_IN_QUEUE');
  const startsIn = Math.max(0, new Date(e.sale_starts_at).getTime() - Date.now());
  res.json({ status: 'waiting', position: rank + 1, etaSeconds: Math.ceil(startsIn / 1000 + (rank + 1) / config.admitPerSec) });
}));

// ---------------------------------------------------------------- holds
const ERR_STATUS = { ALREADY_HOLDING: 409, SEAT_TAKEN: 409, SOLD_OUT: 409, NO_ADJACENT_SEATS: 409, UNKNOWN_SEAT: 400 };

app.post('/events/:id/holds', wrap(async (req, res) => {
  const e = await getEvent(req.params.id);
  const user = req.get('X-User');
  if (!e) return fail(res, 404, 'NO_SUCH_EVENT');
  if (!user) return fail(res, 401, 'X-User required');
  if (Date.now() < new Date(e.sale_starts_at).getTime()) return fail(res, 403, 'SALE_NOT_OPEN');
  if (e.queue_enabled) {
    const why = verifyAccess(config.tokenSecret, req.get('X-Access-Token'), { event: e.id, user });
    if (why) return fail(res, 403, 'NOT_ADMITTED', { reason: why });
  }
  const { seats, quantity } = req.body ?? {};
  const n = seats ? seats.length : Number(quantity);
  if (!(n >= 1 && n <= e.max_per_user)) return fail(res, 400, 'BAD_QUANTITY', { max: e.max_per_user });

  // Per-user limit across purchases (the one-active-hold rule in the script covers concurrent holds).
  const boughtKey = keys.bought(e.id, user);
  let bought = await redis.get(boughtKey);
  if (bought === null) {
    const { rows: [r] } = await pg.query('SELECT coalesce(sum(cardinality(seat_ids)), 0)::int AS n FROM orders WHERE event_id = $1 AND user_id = $2', [e.id, user]);
    bought = r.n;
    await redis.set(boughtKey, bought, 'EX', 86400, 'NX');
  }
  if (Number(bought) + n > e.max_per_user) return fail(res, 409, 'LIMIT_REACHED', { max: e.max_per_user, bought: Number(bought) });

  await ensureSeatState(e.id);
  const holdId = randomUUID();
  const args = seats ? seats.map(String) : ['#best', String(n)];
  const [status, a, b] = await redis.holdSeats(keys.seats(e.id), keys.order(e.id), keys.userHold(e.id, user), keys.hold(e.id, holdId), holdId, config.holdTtlMs, user, e.id, ...args);
  if (status !== 'OK') return fail(res, ERR_STATUS[a] ?? 409, a, b ? { detail: b } : {});
  const held = a.split(',');
  res.status(201).json({ holdId, seats: held, amountCents: held.reduce((s, id) => s + e.price.get(id), 0), expiresAt: new Date(Number(b)).toISOString(), servedBy: config.instance });
}));

app.delete('/events/:id/holds/:holdId', wrap(async (req, res) => {
  const e = await getEvent(req.params.id);
  if (!e) return fail(res, 404, 'NO_SUCH_EVENT');
  const hold = await redis.hgetall(keys.hold(e.id, req.params.holdId));
  if (!hold.user) return fail(res, 404, 'NO_SUCH_HOLD');
  if (hold.user !== req.get('X-User')) return fail(res, 403, 'NOT_YOUR_HOLD');
  const released = await redis.release(keys.seats(e.id), keys.userHold(e.id, hold.user), keys.hold(e.id, req.params.holdId), req.params.holdId, ...hold.seats.split(','));
  res.json({ released });
}));

// ---------------------------------------------------------------- purchase
async function orderForHold(holdId) {
  const { rows: [o] } = await pg.query('SELECT * FROM orders WHERE hold_id = $1', [holdId]);
  return o;
}
const orderJson = (o) => ({ orderId: o.id, seats: o.seat_ids, amountCents: o.amount_cents, chargeId: o.charge_id });

app.post('/events/:id/holds/:holdId/purchase', wrap(async (req, res) => {
  const e = await getEvent(req.params.id);
  const user = req.get('X-User');
  const { holdId } = req.params;
  if (!e) return fail(res, 404, 'NO_SUCH_EVENT');

  // Retry of a purchase that already succeeded (double click, client timeout): same order back.
  const done = await orderForHold(holdId);
  if (done) return done.user_id === user ? res.status(200).json({ ...orderJson(done), duplicate: true }) : fail(res, 403, 'NOT_YOUR_HOLD');

  const hold = await redis.hgetall(keys.hold(e.id, holdId));
  if (!hold.user) return fail(res, 409, 'HOLD_EXPIRED');
  if (hold.user !== user) return fail(res, 403, 'NOT_YOUR_HOLD');
  const seats = hold.seats.split(',');
  const k = [keys.seats(e.id), keys.userHold(e.id, user), keys.hold(e.id, holdId)];

  // 1. Lock in the seats for the length of the payment (verifies the hold is still ours).
  if (await redis.extendHold(...k, holdId, config.paymentWindowMs, ...seats) !== 'OK') return fail(res, 409, 'HOLD_EXPIRED');

  // 2. Charge. Idempotency key = hold + card: a double click or a retry with the same card can never
  //    charge twice, while trying ANOTHER card after a decline is a new attempt.
  const amountCents = seats.reduce((s, id) => s + e.price.get(id), 0);
  const cardFingerprint = createHash('sha256').update(String(req.body?.card ?? '').replace(/\D/g, '')).digest('hex').slice(0, 16);
  const pay = await fetch(`${config.paygwUrl}/charges`, {
    method: 'POST', headers: { 'content-type': 'application/json', 'Idempotency-Key': `hold:${holdId}:${cardFingerprint}` },
    body: JSON.stringify({ card: req.body?.card, amountCents }), signal: AbortSignal.timeout(10_000),
  }).catch(() => null);
  if (!pay) return fail(res, 502, 'PAYMENT_UNAVAILABLE', { retry: true }); // seats stay held; retrying is safe
  const charge = await pay.json();
  if (pay.status === 402) return fail(res, 402, 'CARD_DECLINED', { holdExpiresInMs: config.paymentWindowMs });

  // 3. Postgres decides. Conditional update + unique (event, seat): a seat is sold once, whatever Redis said.
  const client = await pg.connect();
  try {
    await client.query('BEGIN');
    const orderId = randomUUID();
    const { rowCount: isNew } = await client.query(
      `INSERT INTO orders (id, hold_id, event_id, user_id, seat_ids, amount_cents, charge_id) VALUES ($1, $2, $3, $4, $5, $6, $7)
       ON CONFLICT (hold_id) DO NOTHING`, [orderId, holdId, e.id, user, seats, amountCents, charge.id]);
    if (!isNew) { // a concurrent duplicate of this same purchase won: same hold, same charge
      await client.query('ROLLBACK');
      return res.status(200).json({ ...orderJson(await orderForHold(holdId)), duplicate: true });
    }
    const { rowCount } = await client.query(
      `UPDATE seats SET status = 'sold', order_id = $3 WHERE event_id = $1 AND seat_id = ANY($2) AND status = 'available'`, [e.id, seats, orderId]);
    if (rowCount !== seats.length) throw Object.assign(new Error('seat already sold'), { code: 'SEAT_UNAVAILABLE' });
    await client.query(
      'INSERT INTO tickets (id, order_id, event_id, seat_id) SELECT gen_random_uuid(), $1, $2, s FROM unnest($3::text[]) AS s', [orderId, e.id, seats]);
    await client.query('COMMIT');
    await redis.markSold(...k, keys.bought(e.id, user), holdId, ...seats);
    res.status(201).json({ orderId, seats, amountCents, chargeId: charge.id, servedBy: config.instance });
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    if (err.code !== 'SEAT_UNAVAILABLE' && err.code !== '23505') throw err;
    // Redis was wrong (lost update, restored from an old snapshot ...). Undo the payment, give
    // back what we held, and repair Redis from the database so nobody else trips on it.
    await fetch(`${config.paygwUrl}/charges/${charge.id}/refund`, { method: 'POST' });
    await redis.release(...k, holdId, ...seats);
    const { rows: sold } = await pg.query("SELECT seat_id FROM seats WHERE event_id = $1 AND seat_id = ANY($2) AND status = 'sold'", [e.id, seats]);
    for (const s of sold) await redis.hset(keys.seats(e.id), s.seat_id, 'S');
    return fail(res, 409, 'SEAT_UNAVAILABLE', { refunded: charge.id, alreadySold: sold.map((s) => s.seat_id) });
  } finally {
    client.release();
  }
}));

app.get('/users/:user/orders', wrap(async (req, res) => {
  const { rows } = await pg.query('SELECT * FROM orders WHERE user_id = $1 ORDER BY created_at', [req.params.user]);
  res.json(rows.map(orderJson));
}));

app.use((err, _req, res, _next) => {
  console.error(`[${config.instance}]`, err);
  res.status(500).json({ error: err.message });
});

app.listen(config.port, () => console.log(`[${config.instance}] listening on :${config.port}`));
