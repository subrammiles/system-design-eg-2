// The marketplace API. The user is the X-User header (a session in a real app).
//
// Guests                                              Hosts
//   GET  /v1/search?lat&lng&radius_km&checkin&checkout&guests&max_price&sort
//   GET  /v1/listings/:id    GET /v1/listings/:id/calendar?from&to    GET /v1/listings/:id/quote?checkin&checkout&guests
//   POST /v1/reservations    { listing_id, checkin, checkout, guests, expected_total, card }  + Idempotency-Key
//   POST /v1/reservations/:id/cancel                    POST /v1/listings                 (create)
//   POST /v1/reservations/:id/reviews { rating, body }  PUT  /v1/listings/:id/prices { 'YYYY-MM-DD': cents }
//   GET  /v1/reservations/:id  /v1/reservations/:id/reviews   POST /v1/listings/:id/blocks { start, end }
//                                                       POST /v1/reservations/:id/accept | /decline
// Operator: POST /admin/users, /admin/listings/bulk, /admin/reservations/:id/complete; GET /admin/check
//
// Booking, in order:
//   1. validate the stay, recompute the price; if it isn't what the guest saw -> 409 price_changed
//   2. INSERT a 'held' reservation. The exclusion constraint makes this the moment of truth: two
//      overlapping stays can't both be inserted, whatever the timing.
//   3. authorize the card (reference = reservation id)
//   4. instant book: confirm (only if the hold is still ours), then capture.
//      request to book: 'requested', the host has a deadline; capture on accept, void otherwise.
// Anything abandoned in between (crash, timeout) expires, and the worker voids its authorization.
import { createHash, randomUUID } from 'node:crypto';
import express from 'express';
import { config, createPg, createRedis, OCCUPYING, paygw, retry } from '../shared/clients.js';
import { cover, encode, haversineKm } from '../shared/geo.js';
import { addDays, isDate, quote, refundFor, today, validateStay } from '../shared/pricing.js';

const pg = createPg();
const redis = createRedis();
await retry('postgres', () => pg.query('SELECT 1 FROM reservations LIMIT 1'));

const app = express();
app.use(express.json({ limit: '20mb' }));
const wrap = (fn) => (req, res, next) => fn(req, res, next).catch(next);
const fail = (res, status, code, message, extra = {}) => res.status(status).json({ error: { code, message, ...extra } });
const newId = (p) => `${p}_${randomUUID().replace(/-/g, '').slice(0, 14)}`;
const parseStay = (r) => { const [ci, co] = r.slice(1, -1).split(','); return { checkin: ci, checkout: co }; };
const resJson = (r) => ({
  id: r.id, listing_id: r.listing_id, guest_id: r.guest_id, ...parseStay(r.stay), guests: r.guests, status: r.status,
  expires_at: r.expires_at, total: r.total, quote: r.quote, payment_state: r.payment_state, refund_amount: r.refund_amount, cancel_reason: r.cancel_reason,
});

app.get('/health', (_req, res) => res.json({ status: 'ok' }));

app.use('/v1', wrap(async (req, res, next) => {
  const { rows: [u] } = await pg.query('SELECT * FROM users WHERE id = $1', [req.get('X-User') ?? '']);
  if (!u) return fail(res, 401, 'unauthenticated', 'unknown user');
  req.user = u;
  next();
}));

const listingRow = async (id) => (await pg.query('SELECT * FROM listings WHERE id = $1', [id])).rows[0];
async function overridesFor(ids, checkin, checkout) {
  const { rows } = await pg.query('SELECT listing_id, night, price FROM price_overrides WHERE listing_id = ANY($1) AND night >= $2 AND night < $3', [ids, checkin, checkout]);
  const by = new Map(ids.map((id) => [id, new Map()]));
  for (const r of rows) by.get(r.listing_id).set(r.night, r.price);
  return by;
}

// ---------------------------------------------------------------- search
// Geohash cells -> btree range scans -> exact distance -> available for these dates -> priced.
// Results are cached for a short time. A cached result can show a place that was booked a second
// ago; that's fine, because booking re-checks against the calendar (the constraint), not the cache.
app.get('/v1/search', wrap(async (req, res) => {
  const lat = Number(req.query.lat);
  const lng = Number(req.query.lng);
  const radius = Math.min(Number(req.query.radius_km ?? 5), 100);
  const { checkin, checkout } = req.query;
  const guests = Number(req.query.guests ?? 1);
  const maxPrice = req.query.max_price ? Number(req.query.max_price) : null;
  const sort = req.query.sort === 'distance' ? 'distance' : 'price';
  const limit = Math.min(Number(req.query.limit ?? 20), 1000);
  if (![lat, lng, radius].every(Number.isFinite) || !isDate(checkin) || !isDate(checkout) || checkout <= checkin) return fail(res, 400, 'invalid', 'lat, lng, radius_km, checkin, checkout are required');

  const params = { lat: lat.toFixed(3), lng: lng.toFixed(3), radius, checkin, checkout, guests, maxPrice, sort, limit };
  const key = `search:${createHash('sha1').update(JSON.stringify(params)).digest('hex')}`;
  const hit = req.get('cache-control') === 'no-cache' ? null : await redis.get(key); // a client may insist on fresh results
  if (hit) return res.json({ ...JSON.parse(hit), cached: true });

  const t0 = Date.now();
  const { precision, cells } = cover(lat, lng, radius);
  const ranges = cells.map((_, i) => `(l.geohash >= $${i * 2 + 5} AND l.geohash < $${i * 2 + 6})`).join(' OR ');
  const { rows } = await pg.query(
    `SELECT l.* FROM listings l
     WHERE (${ranges}) AND l.max_guests >= $1 AND l.min_nights <= ($3::date - $2::date)
       AND NOT EXISTS (
         SELECT 1 FROM reservations r
         WHERE r.listing_id = l.id AND r.stay && daterange($2, $3) AND r.status = ANY($4)
           AND NOT (r.status IN ('held', 'requested') AND r.expires_at < now()))   -- an expired hold isn't taken`,
    [guests, checkin, checkout, OCCUPYING, ...cells.flatMap((c) => [c, `${c}~`])]);
  const scanned = rows.length;
  const near = rows.map((l) => ({ l, km: haversineKm({ lat, lng }, l) })).filter((x) => x.km <= radius);
  const over = await overridesFor(near.map((x) => x.l.id), checkin, checkout);
  let results = near.map(({ l, km }) => {
    const q = quote(l, checkin, checkout, over.get(l.id));
    return { id: l.id, title: l.title, city: l.city, distance_km: Math.round(km * 100) / 100, max_guests: l.max_guests, instant_book: l.instant_book, total: q.total, nights: q.nights };
  });
  if (maxPrice) results = results.filter((r) => r.total / r.nights <= maxPrice);
  results.sort(sort === 'distance' ? (a, b) => a.distance_km - b.distance_km : (a, b) => a.total - b.total || a.distance_km - b.distance_km);
  const body = {
    count: results.length, results: results.slice(0, limit),
    plan: { geohash_precision: precision, cells: cells.length, candidates_in_cells: scanned, ms: Date.now() - t0 },
  };
  await redis.set(key, JSON.stringify(body), 'EX', config.searchCacheSec);
  res.json({ ...body, cached: false });
}));

// ---------------------------------------------------------------- listings
app.get('/v1/listings/:id', wrap(async (req, res) => {
  const l = await listingRow(req.params.id);
  if (!l) return fail(res, 404, 'not_found', 'no such listing');
  const { rows: [r] } = await pg.query(
    `SELECT round(avg(v.rating), 2)::float AS avg, count(*)::int AS n FROM reviews v JOIN reservations x ON x.id = v.reservation_id
     WHERE x.listing_id = $1 AND v.author_role = 'guest' AND v.revealed`, [l.id]);
  res.json({ ...l, rating: { average: r.avg, count: r.n } });
}));

app.get('/v1/listings/:id/quote', wrap(async (req, res) => {
  const l = await listingRow(req.params.id);
  if (!l) return fail(res, 404, 'not_found', 'no such listing');
  const { checkin, checkout } = req.query;
  const why = validateStay(l, checkin, checkout, Number(req.query.guests ?? 1));
  if (why) return fail(res, 400, 'invalid_stay', why);
  res.json(quote(l, checkin, checkout, (await overridesFor([l.id], checkin, checkout)).get(l.id)));
}));

app.get('/v1/listings/:id/calendar', wrap(async (req, res) => {
  const l = await listingRow(req.params.id);
  if (!l) return fail(res, 404, 'not_found', 'no such listing');
  const from = req.query.from ?? today();
  const to = req.query.to ?? addDays(from, 30);
  const { rows } = await pg.query(
    `SELECT stay, status FROM reservations WHERE listing_id = $1 AND stay && daterange($2, $3) AND status = ANY($4)
       AND NOT (status IN ('held', 'requested') AND expires_at < now())`, [l.id, from, to, OCCUPYING]);
  const q = quote(l, from, to, (await overridesFor([l.id], from, to)).get(l.id));
  const taken = new Map();
  for (const r of rows) { const s = parseStay(r.stay); for (let d = s.checkin; d < s.checkout; d = addDays(d, 1)) taken.set(d, r.status); }
  const label = (s) => (s === 'blocked' ? 'blocked' : ['held', 'requested'].includes(s) ? 'pending' : 'booked');
  res.json({ listing_id: l.id, nights: q.per_night.map((n) => ({ night: n.night, price: n.price, status: taken.has(n.night) ? label(taken.get(n.night)) : 'available' })) });
}));

app.post('/v1/listings', wrap(async (req, res) => {
  const b = req.body ?? {};
  const id = newId('lst');
  await pg.query(
    `INSERT INTO listings (id, host_id, title, city, lat, lng, geohash, max_guests, base_price, weekend_price, cleaning_fee, min_nights, instant_book, cancel_policy)
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)`,
    [id, req.user.id, b.title, b.city, b.lat, b.lng, encode(b.lat, b.lng), b.max_guests ?? 2, b.base_price, b.weekend_price ?? b.base_price, b.cleaning_fee ?? 0, b.min_nights ?? 1, b.instant_book ?? true, b.cancel_policy ?? 'moderate']);
  res.status(201).json({ id });
}));

const ownListing = async (req, res) => {
  const l = await listingRow(req.params.id);
  if (!l || l.host_id !== req.user.id) { fail(res, 404, 'not_found', 'no such listing of yours'); return null; }
  return l;
};

app.put('/v1/listings/:id/prices', wrap(async (req, res) => {
  const l = await ownListing(req, res);
  if (!l) return;
  for (const [night, price] of Object.entries(req.body ?? {})) {
    await pg.query('INSERT INTO price_overrides (listing_id, night, price) VALUES ($1, $2, $3) ON CONFLICT (listing_id, night) DO UPDATE SET price = EXCLUDED.price', [l.id, night, price]);
  }
  res.json({ ok: true });
}));

app.post('/v1/listings/:id/blocks', wrap(async (req, res) => {
  const l = await ownListing(req, res);
  if (!l) return;
  const id = newId('blk');
  try {
    await withListingLock(l.id, (c) => c.query(`INSERT INTO reservations (id, listing_id, stay, status) VALUES ($1, $2, daterange($3, $4), 'blocked')`, [id, l.id, req.body.start, req.body.end]));
  } catch (err) {
    if (err.code === '23P01') return fail(res, 409, 'dates_unavailable', 'a reservation already uses some of those nights');
    throw err;
  }
  res.status(201).json({ id });
}));

// ---------------------------------------------------------------- booking
async function expireStale(db, listingId, checkin, checkout) {
  // A hold or request past its deadline no longer owns its nights. Free them now rather than wait
  // for the worker, so the next guest isn't turned away. (The worker voids their card authorizations.)
  await db.query(
    `UPDATE reservations SET status = 'expired' WHERE listing_id = $1 AND stay && daterange($2, $3)
       AND status IN ('held', 'requested') AND expires_at < now()`, [listingId, checkin, checkout]);
}

/**
 * Run fn(client) in a transaction holding the listing's row lock. EVERY write that leaves a
 * reservation occupying its dates must go through here, not only the INSERT: updating such a row
 * (held -> confirmed, even just payment_state) writes a new row version that the exclusion
 * constraint checks again, and an unlocked UPDATE deadlocked with a locked INSERT (a real bug).
 */
async function withListingLock(listingId, fn) {
  const client = await pg.connect();
  try {
    await client.query('BEGIN');
    await client.query('SELECT 1 FROM listings WHERE id = $1 FOR UPDATE', [listingId]);
    const out = await fn(client);
    await client.query('COMMIT');
    return out;
  } catch (err) { await client.query('ROLLBACK').catch(() => {}); throw err; } finally { client.release(); }
}

const byKey = async (guest, key) => (await pg.query('SELECT * FROM reservations WHERE guest_id = $1 AND idempotency_key = $2', [guest, key])).rows[0];

app.post('/v1/reservations', wrap(async (req, res) => {
  const { listing_id: listingId, checkin, checkout, guests = 1, expected_total: expected, card } = req.body ?? {};
  const key = req.get('Idempotency-Key') ?? null;
  if (key) { const prev = await byKey(req.user.id, key); if (prev) return res.status(200).set('Idempotent-Replayed', 'true').json(resJson(prev)); }
  const l = await listingRow(listingId);
  if (!l) return fail(res, 404, 'not_found', 'no such listing');
  if (l.host_id === req.user.id) return fail(res, 400, 'invalid', "you can't book your own place");
  const why = validateStay(l, checkin, checkout, guests);
  if (why) return fail(res, 400, 'invalid_stay', why);
  // The price the guest saw must be the price they pay. If the host changed it meanwhile, say so.
  const q = quote(l, checkin, checkout, (await overridesFor([l.id], checkin, checkout)).get(l.id));
  if (expected !== undefined && expected !== q.total) return fail(res, 409, 'price_changed', `The total is now ${q.total}, not ${expected}.`, { quote: q });

  const id = newId('res');
  try {
    // Bookings for ONE listing go one at a time. Without the lock, concurrent inserts of overlapping
    // ranges wait on each other's uncommitted rows and Postgres aborts some as deadlocks (it
    // happened: 100 guests on one cabin -> 500s). The exclusion constraint still decides who wins;
    // the lock only makes losing a clean 409.
    await withListingLock(l.id, async (c) => {
      await expireStale(c, l.id, checkin, checkout);
      await c.query(
        `INSERT INTO reservations (id, listing_id, guest_id, stay, guests, status, expires_at, quote, total, payment_state, idempotency_key)
         VALUES ($1, $2, $3, daterange($4, $5), $6, 'held', now() + make_interval(secs => $7), $8, $9, 'pending', $10)`,
        [id, l.id, req.user.id, checkin, checkout, guests, config.holdMs / 1000, q, q.total, key]);
    });
  } catch (err) {
    // Two errors look alike under concurrency: our own retry (same key) and a different guest.
    if (key && ['23P01', '23505'].includes(err.code)) { const prev = await byKey(req.user.id, key); if (prev) return res.status(200).set('Idempotent-Replayed', 'true').json(resJson(prev)); }
    if (err.code === '23P01') return fail(res, 409, 'dates_unavailable', 'Those dates were just booked by someone else.');
    throw err;
  }

  const auth = await paygw('/authorize', { reference: id, amount: q.total, card });
  if (auth.status !== 200) {
    await pg.query(`UPDATE reservations SET status = 'canceled', payment_state = 'failed', cancel_reason = 'card_declined' WHERE id = $1 AND status = 'held'`, [id]);
    return fail(res, 402, 'card_declined', 'Your card was declined. The dates were released.', { reservation_id: id });
  }
  if (config.debugHooks && req.get('X-Debug-Crash-After-Authorize')) return fail(res, 500, 'crashed', 'simulated crash after authorizing');

  if (l.instant_book) {
    // Confirm only if the hold is still ours, THEN charge: never charge for dates we no longer hold.
    const r = await withListingLock(l.id, async (c) => (await c.query(
      `UPDATE reservations SET status = 'confirmed', expires_at = NULL, payment_state = 'authorized'
       WHERE id = $1 AND status = 'held' AND expires_at > now() RETURNING *`, [id])).rows[0]);
    if (!r) { await paygw('/void', { reference: id }); return fail(res, 409, 'hold_expired', 'Checkout took too long and the dates were released.'); }
    const cap = await paygw('/capture', { reference: id });
    if (cap.status !== 200) {
      await pg.query(`UPDATE reservations SET status = 'canceled', cancel_reason = 'capture_failed' WHERE id = $1`, [id]);
      return fail(res, 402, 'capture_failed', 'The payment could not be completed.');
    }
    const done = await withListingLock(l.id, async (c) => (await c.query(`UPDATE reservations SET payment_state = 'captured' WHERE id = $1 RETURNING *`, [id])).rows[0]);
    return res.status(201).json(resJson(done));
  }
  // Request to book: the money is reserved on the card, not taken, until the host says yes.
  const r = await withListingLock(l.id, async (c) => (await c.query(
    `UPDATE reservations SET status = 'requested', payment_state = 'authorized', expires_at = now() + make_interval(secs => $2)
     WHERE id = $1 AND status = 'held' AND expires_at > now() RETURNING *`, [id, config.requestTtlMs / 1000])).rows[0]);
  if (!r) { await paygw('/void', { reference: id }); return fail(res, 409, 'hold_expired', 'Checkout took too long and the dates were released.'); }
  res.status(201).json(resJson(r));
}));

async function forHost(req, res) {
  const { rows: [r] } = await pg.query('SELECT r.*, l.host_id FROM reservations r JOIN listings l ON l.id = r.listing_id WHERE r.id = $1', [req.params.id]);
  if (!r || r.host_id !== req.user.id) { fail(res, 404, 'not_found', 'no such reservation at your listings'); return null; }
  return r;
}

app.post('/v1/reservations/:id/accept', wrap(async (req, res) => {
  const mine = await forHost(req, res);
  if (!mine) return;
  // Listing lock, then the row: the worker expiring it at this exact moment skips it (SKIP LOCKED)
  // or has already made it 'expired', in which case accepting is refused.
  const out = await withListingLock(mine.listing_id, async (c) => {
    const { rows: [r] } = await c.query(`SELECT * FROM reservations WHERE id = $1 AND status = 'requested' AND expires_at > now() FOR UPDATE`, [req.params.id]);
    if (!r) return { error: [409, 'not_pending', 'This request is no longer waiting for an answer (expired, declined or canceled).'] };
    const cap = await paygw('/capture', { reference: r.id });
    if (cap.status !== 200) return { error: [402, 'capture_failed', "The guest's payment could not be captured."] };
    return { r: (await c.query(`UPDATE reservations SET status = 'confirmed', expires_at = NULL, payment_state = 'captured' WHERE id = $1 RETURNING *`, [r.id])).rows[0] };
  });
  if (out.error) return fail(res, ...out.error);
  res.json(resJson(out.r));
}));

app.post('/v1/reservations/:id/decline', wrap(async (req, res) => {
  if (!await forHost(req, res)) return;
  const { rows: [r] } = await pg.query(`UPDATE reservations SET status = 'declined' WHERE id = $1 AND status = 'requested' RETURNING *`, [req.params.id]);
  if (!r) return fail(res, 409, 'not_pending', 'This request is no longer waiting for an answer.');
  await paygw('/void', { reference: r.id });
  const { rows: [done] } = await pg.query(`UPDATE reservations SET payment_state = 'voided' WHERE id = $1 RETURNING *`, [r.id]);
  res.json(resJson(done));
}));

app.post('/v1/reservations/:id/cancel', wrap(async (req, res) => {
  const { rows: [r0] } = await pg.query('SELECT r.*, l.cancel_policy FROM reservations r JOIN listings l ON l.id = r.listing_id WHERE r.id = $1 AND r.guest_id = $2', [req.params.id, req.user.id]);
  if (!r0) return fail(res, 404, 'not_found', 'no such reservation');
  if (r0.status === 'requested') {
    const { rows: [r] } = await pg.query(`UPDATE reservations SET status = 'canceled', cancel_reason = 'guest' WHERE id = $1 AND status = 'requested' RETURNING *`, [r0.id]);
    if (r) { await paygw('/void', { reference: r.id }); await pg.query(`UPDATE reservations SET payment_state = 'voided' WHERE id = $1`, [r.id]); }
    return res.json(resJson((await pg.query('SELECT * FROM reservations WHERE id = $1', [r0.id])).rows[0]));
  }
  const { checkin } = parseStay(r0.stay);
  if (r0.status !== 'confirmed' || checkin <= today()) return fail(res, 409, 'not_cancelable', `A ${r0.status} reservation can't be canceled online.`);
  const refund = refundFor(r0.cancel_policy, { total: r0.total, service_fee: r0.quote.service_fee, checkin });
  // Free the dates first (conditional: a double click cancels once), then refund.
  const { rows: [r] } = await pg.query(
    `UPDATE reservations SET status = 'canceled', cancel_reason = 'guest', refund_amount = $2 WHERE id = $1 AND status = 'confirmed' RETURNING *`, [r0.id, refund.refund]);
  if (!r) return fail(res, 409, 'not_cancelable', 'Already canceled.');
  if (refund.refund > 0) {
    await paygw('/refund', { reference: r.id, amount: refund.refund });
    await pg.query(`UPDATE reservations SET payment_state = 'refunded' WHERE id = $1`, [r.id]);
  }
  res.json({ ...resJson({ ...r, payment_state: refund.refund > 0 ? 'refunded' : r.payment_state }), refund });
}));

app.get('/v1/reservations/:id', wrap(async (req, res) => {
  const { rows: [r] } = await pg.query('SELECT r.* FROM reservations r JOIN listings l ON l.id = r.listing_id WHERE r.id = $1 AND (r.guest_id = $2 OR l.host_id = $2)', [req.params.id, req.user.id]);
  if (!r) return fail(res, 404, 'not_found', 'no such reservation');
  res.json(resJson(r));
}));

// ---------------------------------------------------------------- reviews (double-blind)
app.post('/v1/reservations/:id/reviews', wrap(async (req, res) => {
  const rating = Number(req.body?.rating);
  if (!Number.isInteger(rating) || rating < 1 || rating > 5) return fail(res, 400, 'invalid', 'rating must be 1-5');
  const client = await pg.connect();
  try {
    await client.query('BEGIN');
    // Lock the reservation: the two sides reviewing at the same moment must not both miss the other's review.
    const { rows: [r] } = await client.query('SELECT r.*, l.host_id FROM reservations r JOIN listings l ON l.id = r.listing_id WHERE r.id = $1 FOR UPDATE OF r', [req.params.id]);
    const role = r?.guest_id === req.user.id ? 'guest' : r?.host_id === req.user.id ? 'host' : null;
    if (!role) { await client.query('ROLLBACK'); return fail(res, 404, 'not_found', 'no such stay of yours'); }
    if (r.status !== 'completed' || !(new Date(r.review_deadline) > new Date())) { await client.query('ROLLBACK'); return fail(res, 409, 'review_closed', 'Reviews open after checkout and close when the review window ends.'); }
    const { rowCount } = await client.query('INSERT INTO reviews (reservation_id, author_role, rating, body) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING', [r.id, role, rating, req.body.body ?? '']);
    if (!rowCount) { await client.query('ROLLBACK'); return fail(res, 409, 'already_reviewed', 'You already reviewed this stay.'); }
    const { rowCount: both } = await client.query(
      'UPDATE reviews SET revealed = true WHERE reservation_id = $1 AND (SELECT count(*) FROM reviews WHERE reservation_id = $1) = 2', [r.id]);
    await client.query('COMMIT');
    res.status(201).json({ role, revealed: both > 0 });
  } catch (err) { await client.query('ROLLBACK').catch(() => {}); throw err; } finally { client.release(); }
}));

app.get('/v1/reservations/:id/reviews', wrap(async (req, res) => {
  const { rows: [r] } = await pg.query('SELECT r.guest_id, l.host_id FROM reservations r JOIN listings l ON l.id = r.listing_id WHERE r.id = $1', [req.params.id]);
  const role = r?.guest_id === req.user.id ? 'guest' : r?.host_id === req.user.id ? 'host' : null;
  if (!role) return fail(res, 404, 'not_found', 'no such stay of yours');
  const { rows } = await pg.query('SELECT author_role, rating, body, revealed FROM reviews WHERE reservation_id = $1 AND (revealed OR author_role = $2)', [req.params.id, role]);
  res.json({ reviews: rows });
}));

// ---------------------------------------------------------------- operator
app.post('/admin/users', wrap(async (req, res) => {
  const id = newId('usr');
  await pg.query('INSERT INTO users (id, name) VALUES ($1, $2)', [id, req.body?.name ?? 'user']);
  res.status(201).json({ id });
}));

app.post('/admin/listings/bulk', wrap(async (req, res) => {
  const ls = req.body.listings;
  const cols = ['id', 'host_id', 'title', 'city', 'lat', 'lng', 'geohash', 'max_guests', 'base_price', 'weekend_price', 'cleaning_fee', 'min_nights', 'instant_book', 'cancel_policy'];
  const ids = ls.map(() => newId('lst'));
  for (let i = 0; i < ls.length; i += 500) {
    const chunk = ls.slice(i, i + 500);
    const vals = [];
    const rows = chunk.map((l, j) => {
      vals.push(ids[i + j], l.host_id, l.title, l.city, l.lat, l.lng, encode(l.lat, l.lng), l.max_guests, l.base_price, l.weekend_price ?? l.base_price, l.cleaning_fee ?? 0, l.min_nights ?? 1, l.instant_book ?? true, l.cancel_policy ?? 'moderate');
      return `(${cols.map((_, k) => `$${j * cols.length + k + 1}`).join(', ')})`;
    });
    await pg.query(`INSERT INTO listings (${cols.join(', ')}) VALUES ${rows.join(', ')}`, vals);
  }
  res.status(201).json({ ids });
}));

// Checkout happened (the demo can't wait for real dates): the stay is completed, reviews open.
app.post('/admin/reservations/:id/complete', wrap(async (req, res) => {
  const { rows: [x] } = await pg.query('SELECT listing_id FROM reservations WHERE id = $1', [req.params.id]);
  const r = x && await withListingLock(x.listing_id, async (c) => (await c.query(
    `UPDATE reservations SET status = 'completed', review_deadline = now() + make_interval(secs => $2) WHERE id = $1 AND status = 'confirmed' RETURNING *`,
    [req.params.id, config.reviewWindowMs / 1000])).rows[0]);
  if (!r) return fail(res, 409, 'invalid', 'not a confirmed reservation');
  res.json(resJson(r));
}));

// Invariants, for the demo: no overlapping active reservations, money in = money kept.
app.get('/admin/check', wrap(async (_req, res) => {
  const { rows: [o] } = await pg.query(
    `SELECT count(*)::int AS n FROM reservations a JOIN reservations b ON a.listing_id = b.listing_id AND a.id < b.id AND a.stay && b.stay
     WHERE a.status = ANY($1) AND b.status = ANY($1)`, [OCCUPYING]);
  const { rows: [m] } = await pg.query(
    `SELECT coalesce(sum(total) FILTER (WHERE payment_state IN ('captured', 'refunded')), 0)::bigint AS captured,
            coalesce(sum(refund_amount) FILTER (WHERE payment_state = 'refunded'), 0)::bigint AS refunded,
            count(*) FILTER (WHERE status IN ('expired', 'declined', 'canceled') AND payment_state IN ('pending', 'authorized'))::int AS unvoided
     FROM reservations`);
  res.json({ overlapping: o.n, captured: Number(m.captured), refunded: Number(m.refunded), unvoided: m.unvoided });
}));

app.use((err, _req, res, _next) => {
  console.error('[api]', err);
  if (!res.headersSent) res.status(500).json({ error: { code: 'internal', message: err.message } });
});

app.listen(config.port, () => console.log('[api] listening'));
