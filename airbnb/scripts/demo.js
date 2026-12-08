// End-to-end walkthrough against the running stack (docker compose up -d --build).
// Every step asserts; exits non-zero on the first failure. Re-runnable (new users and listings every run).
//   node scripts/demo.js           (~30 s)
import assert from 'node:assert/strict';
import pg from 'pg';
import { haversineKm } from '../src/shared/geo.js';
import { addDays, today } from '../src/shared/pricing.js';

pg.types.setTypeParser(1082, (v) => v);
const API = process.env.API_URL ?? 'http://localhost:8410';
const PAYGW = process.env.PAYGW_URL ?? 'http://localhost:8411';
const db = new pg.Client({ connectionString: process.env.DATABASE_URL ?? 'postgres://airbnb:airbnb@localhost:5465/airbnb' });

const step = (t) => console.log(`\n\x1b[1m▶ ${t}\x1b[0m`);
const ok = (t) => console.log(`  \x1b[32m✔\x1b[0m ${t}`);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const $ = (c) => `$${(c / 100).toFixed(2)}`;
const CARD = '4242 4242 4242 4242';
const DECLINED = '4000 0000 0000 0002';

async function http(method, path, user, body, headers = {}) {
  const res = await fetch(`${API}${path}`, { method, headers: { 'content-type': 'application/json', ...(user && { 'X-User': user }), ...headers }, body: body && JSON.stringify(body) });
  return { status: res.status, headers: res.headers, body: await res.json() };
}
const pay = async (ref) => (await fetch(`${PAYGW}/payments/${ref}`)).json();
async function waitFor(what, fn, ms = 20000) {
  const t0 = Date.now();
  for (;;) {
    const v = await fn().catch(() => null);
    if (v) return v;
    if (Date.now() - t0 > ms) throw new Error(`timed out waiting for: ${what}`);
    await sleep(100);
  }
}

async function main() {
  await waitFor('api', async () => (await fetch(`${API}/health`)).ok, 60000);
  await waitFor('paygw', async () => (await fetch(`${PAYGW}/health`)).ok, 60000);
  await db.connect();
  const user = async (name) => (await http('POST', '/admin/users', null, { name })).body.id;
  const book = (guest, listing, checkin, checkout, extra = {}, headers = {}) =>
    http('POST', '/v1/reservations', guest, { listing_id: listing, checkin, checkout, guests: 2, card: CARD, ...extra }, headers);

  // The first Thursday at least 40 days out: far enough for full refunds, and Thu-Sun shows weekend pricing.
  let D = addDays(today(), 40);
  while (new Date(`${D}T00:00:00Z`).getUTCDay() !== 4) D = addDays(D, 1);
  const d = (n) => addDays(D, n);

  step('3,000 listings in San Francisco, Goa and Paris');
  const host = await user('host');
  const cities = { 'San Francisco': [37.7749, -122.4194], Goa: [15.4909, 73.8278], Paris: [48.8566, 2.3522] };
  let rnd = Date.now() % 100000;
  const rand = () => (rnd = (rnd * 1103515245 + 12345) % 2 ** 31) / 2 ** 31;
  const seed = [];
  for (const [city, [lat, lng]] of Object.entries(cities)) {
    for (let i = 0; i < 1000; i++) {
      const r = 15 * Math.sqrt(rand());
      const a = rand() * 2 * Math.PI;
      const base = 5000 + Math.floor(rand() * 35000);
      seed.push({
        host_id: host, title: `${city} place ${i}`, city, lat: lat + (r * Math.cos(a)) / 111.32, lng: lng + (r * Math.sin(a)) / (111.32 * Math.cos((lat * Math.PI) / 180)),
        max_guests: 1 + Math.floor(rand() * 8), base_price: base, weekend_price: Math.round(base * 1.2), cleaning_fee: 3000, min_nights: 1 + Math.floor(rand() * 3),
        instant_book: rand() < 0.7, cancel_policy: ['flexible', 'moderate', 'strict'][Math.floor(rand() * 3)],
      });
    }
  }
  const t0 = Date.now();
  await http('POST', '/admin/listings/bulk', null, { listings: seed });
  const mk = async (b) => (await http('POST', '/v1/listings', host, { max_guests: 4, cleaning_fee: 6000, min_nights: 2, ...b })).body.id;
  const loft = await mk({ title: 'Mission loft', city: 'San Francisco', lat: 37.7599, lng: -122.4148, base_price: 20000, weekend_price: 30000, instant_book: true, cancel_policy: 'moderate' });
  const villa = await mk({ title: 'Beach villa', city: 'Goa', lat: 15.5523, lng: 73.7517, base_price: 15000, weekend_price: 15000, cleaning_fee: 4000, instant_book: false, cancel_policy: 'strict' });
  const cabin = await mk({ title: 'Popular cabin', city: 'San Francisco', lat: 37.80, lng: -122.45, base_price: 10000, weekend_price: 10000, min_nights: 1, instant_book: true });
  const studio = await mk({ title: 'Tiny studio', city: 'San Francisco', lat: 37.79, lng: -122.40, base_price: 9000, weekend_price: 9000, min_nights: 1, instant_book: true });
  const flat = await mk({ title: 'Marais flat', city: 'Paris', lat: 48.8590, lng: 2.3600, base_price: 25000, weekend_price: 25000, instant_book: true, cancel_policy: 'strict' });
  ok(`3,000 random listings + 5 named ones created in ${Date.now() - t0} ms; each stores lat/lng and a geohash`);

  step('Search: within 3 km of downtown SF, 2 guests, 2 nights');
  const [sLat, sLng] = cities['San Francisco'];
  const S1 = d(60);
  const S2 = d(62);
  const q = `/v1/search?lat=${sLat}&lng=${sLng}&radius_km=3&checkin=${S1}&checkout=${S2}&guests=2&limit=1000`;
  const s1 = (await http('GET', q, host, undefined, { 'cache-control': 'no-cache' })).body; // fresh: compared with the database below
  // Oracle: brute force over EVERY listing in the database.
  const { rows: all } = await db.query('SELECT id, lat, lng, max_guests, min_nights FROM listings');
  const { rows: busy } = await db.query(`SELECT DISTINCT listing_id FROM reservations WHERE stay && daterange($1, $2) AND status IN ('held', 'requested', 'confirmed', 'completed', 'blocked')`, [S1, S2]);
  const taken = new Set(busy.map((b) => b.listing_id));
  const expected = all.filter((l) => haversineKm({ lat: sLat, lng: sLng }, l) <= 3 && l.max_guests >= 2 && l.min_nights <= 2 && !taken.has(l.id)).map((l) => l.id).sort();
  assert.deepEqual(s1.results.map((r) => r.id).sort(), expected);
  assert.ok(s1.results.every((r, i) => i === 0 || s1.results[i - 1].total <= r.total));
  assert.equal(s1.cached, false);
  ok(`geohash precision ${s1.plan.geohash_precision}: ${s1.plan.cells} cells -> ${s1.plan.candidates_in_cells} candidates of ${all.length} listings -> ${s1.count} within 3 km and free (${s1.plan.ms} ms)`);
  ok(`same set as a brute-force scan of all ${all.length} listings; sorted by total price for the stay, cheapest ${$(s1.results[0].total)}`);
  const s1b = (await http('GET', q, host)).body;
  assert.equal(s1b.cached, true);
  ok('same search again -> served from the cache (30 s TTL)');

  step('Price of a stay: weekend nights, cleaning fee, service fee');
  const guest = async (n) => user(n);
  const [alice, bob, carol, dave] = await Promise.all(['alice', 'bob', 'carol', 'dave'].map(guest));
  const qt = (await http('GET', `/v1/listings/${loft}/quote?checkin=${D}&checkout=${d(3)}&guests=2`, alice)).body;
  assert.deepEqual(qt.per_night.map((n) => n.price), [20000, 30000, 30000]);
  assert.equal(qt.total, 80000 + 6000 + Math.round(86000 * 0.14));
  ok(`Mission loft, Thu ${D} -> Sun ${d(3)}: ${qt.per_night.map((n) => $(n.price)).join(' + ')} + cleaning ${$(qt.cleaning_fee)} + service ${$(qt.service_fee)} = ${$(qt.total)} (host gets ${$(qt.host_payout)})`);
  const wk = (await http('GET', `/v1/listings/${loft}/quote?checkin=${d(14)}&checkout=${d(21)}&guests=2`, alice)).body;
  assert.equal(wk.discount, Math.round(wk.subtotal * 0.1));
  ok(`7 nights: ${$(wk.subtotal)} less the weekly discount ${$(wk.discount)}`);

  step('Instant book, and the calendar as a set of date ranges');
  const r1 = await book(alice, loft, D, d(3), { expected_total: qt.total });
  assert.equal(r1.status, 201);
  assert.equal(r1.body.status, 'confirmed');
  assert.equal((await pay(r1.body.id)).state, 'captured');
  ok(`alice: ${D} -> ${d(3)} confirmed, ${$(r1.body.total)} charged (authorized, then captured once the dates were ours)`);
  const r2 = await book(bob, loft, d(3), d(5));
  assert.equal(r2.status, 201);
  ok(`bob checks in ${d(3)}, the day alice checks out -> booked: a stay is [checkin, checkout), the checkout day is free`);
  const r3 = await book(carol, loft, d(2), d(4));
  assert.equal(r3.status, 409);
  ok(`carol wants ${d(2)} -> ${d(4)}: one night overlaps alice and one bob -> 409 ${r3.body.error.code}`);
  const cal = (await http('GET', `/v1/listings/${loft}/calendar?from=${D}&to=${d(6)}`, carol)).body;
  assert.deepEqual(cal.nights.map((n) => n.status), ['booked', 'booked', 'booked', 'booked', 'booked', 'available']);
  ok(`calendar ${D}..${d(5)}: ${cal.nights.map((n) => n.status[0]).join('')} (b = booked, a = available)`);
  const near = (await http('GET', `/v1/search?lat=37.7599&lng=-122.4148&radius_km=0.5&checkin=${d(1)}&checkout=${d(3)}&guests=2&limit=1000`, carol, undefined, { 'cache-control': 'no-cache' })).body;
  const later = (await http('GET', `/v1/search?lat=37.7599&lng=-122.4148&radius_km=0.5&checkin=${d(40)}&checkout=${d(42)}&guests=2&limit=1000`, carol, undefined, { 'cache-control': 'no-cache' })).body;
  assert.ok(!near.results.some((r) => r.id === loft));
  assert.ok(later.results.some((r) => r.id === loft));
  ok('search hides the loft for those nights and shows it for other dates');

  step('The price changed while the guest was looking: never charge more than was shown');
  const seen = (await http('GET', `/v1/listings/${loft}/quote?checkin=${d(7)}&checkout=${d(10)}&guests=2`, dave)).body;
  await http('PUT', `/v1/listings/${loft}/prices`, host, { [d(8)]: 45000 });
  const stale = await book(dave, loft, d(7), d(10), { expected_total: seen.total });
  assert.equal(stale.status, 409);
  assert.equal(stale.body.error.code, 'price_changed');
  const fresh = await book(dave, loft, d(7), d(10), { expected_total: stale.body.error.quote.total });
  assert.equal(fresh.status, 201);
  ok(`dave saw ${$(seen.total)}; the host raised Friday to $450 -> 409 price_changed with the new total ${$(stale.body.error.quote.total)}; dave accepts it -> booked`);

  step('Double-clicked "Reserve": one reservation, one payment');
  const erin = await guest('erin');
  const five = await Promise.all(Array.from({ length: 5 }, () => book(erin, loft, d(21), d(23), {}, { 'Idempotency-Key': 'reserve-click-1' })));
  const ids = new Set(five.map((r) => r.body.id));
  assert.equal(ids.size, 1);
  const { rows: [{ n: erinN }] } = await db.query('SELECT count(*)::int AS n FROM reservations WHERE guest_id = $1', [erin]);
  assert.equal(erinN, 1);
  ok(`5 simultaneous requests with one Idempotency-Key -> ${five.map((r) => r.status).join(', ')}: 1 reservation, 1 authorization`);

  step('Declined card: the dates are released at once');
  const [frank, gina] = await Promise.all([guest('frank'), guest('gina')]);
  const dec = await book(frank, loft, d(25), d(27), { card: DECLINED });
  assert.equal(dec.status, 402);
  const gb = await book(gina, loft, d(25), d(27));
  assert.equal(gb.status, 201);
  ok(`frank's card declined -> 402; gina books the same nights right after -> 201`);

  step('The API crashes after authorizing the card: the hold expires and the money is released');
  const [hank, ivy] = await Promise.all([guest('hank'), guest('ivy')]);
  const crash = await book(hank, loft, d(30), d(32), {}, { 'X-Debug-Crash-After-Authorize': '1' });
  assert.equal(crash.status, 500);
  const { rows: [hres] } = await db.query('SELECT id FROM reservations WHERE guest_id = $1', [hank]);
  assert.equal((await pay(hres.id)).state, 'authorized');
  const blocked = await book(ivy, loft, d(30), d(32));
  assert.equal(blocked.status, 409);
  const tC = Date.now();
  const ivyOk = await waitFor('hold to expire', async () => { const r = await book(ivy, loft, d(30), d(32)); return r.status === 201 ? r : null; });
  await waitFor('void', async () => (await pay(hres.id)).state === 'voided');
  ok(`hank's checkout died with ${$((await pay(hres.id)).amount)} authorized on his card and the nights held -> ivy got 409`);
  ok(`${((Date.now() - tC) / 1000).toFixed(1)} s later the hold expired: ivy booked (${ivyOk.body.status}), and the worker voided hank's authorization`);

  step('Contention: 100 guests grab random 1-4 night stays at one cabin, all at once');
  const crowd = await Promise.all(Array.from({ length: 100 }, (_, i) => guest(`g${i}`)));
  const tries = crowd.map((g) => { const s = Math.floor(rand() * 20); return { g, ci: d(s), co: d(s + 1 + Math.floor(rand() * 4)) }; });
  const results = await Promise.all(tries.map((t) => book(t.g, cabin, t.ci, t.co)));
  const won = tries.filter((_, i) => results[i].status === 201);
  assert.ok(results.every((r) => r.status === 201 || (r.status === 409 && r.body.error.code === 'dates_unavailable')));
  for (const a of won) for (const b of won) if (a !== b) assert.ok(a.co <= b.ci || b.co <= a.ci, 'overlap!');
  const nightsSold = won.reduce((s, w) => s + (Date.parse(w.co) - Date.parse(w.ci)) / 86400000, 0);
  ok(`${won.length} bookings won, ${100 - won.length} got 409; no two winners share a night (${nightsSold} of 23 nights sold)`);
  const same = await Promise.all(crowd.slice(0, 50).map((g) => book(g, studio, d(3), d(5))));
  assert.equal(same.filter((r) => r.status === 201).length, 1);
  assert.ok(same.every((r) => r.status === 201 || r.status === 409));
  ok('50 guests, the exact same 2 nights at one studio -> exactly 1 booking (the exclusion constraint decides)');

  step('Request to book: the host has a deadline; the card is authorized, charged only on "accept"');
  const [jack, kim, leo, mia] = await Promise.all(['jack', 'kim', 'leo', 'mia'].map(guest));
  const rq = await book(jack, villa, D, d(3));
  assert.equal(rq.body.status, 'requested');
  assert.equal((await pay(rq.body.id)).state, 'authorized');
  const acc = await http('POST', `/v1/reservations/${rq.body.id}/accept`, host);
  assert.equal(acc.body.status, 'confirmed');
  assert.equal((await pay(rq.body.id)).state, 'captured');
  ok(`jack requests the villa -> requested (${$(rq.body.total)} authorized, not charged) -> host accepts -> confirmed, captured`);
  const rk = await book(kim, villa, d(5), d(7));
  await http('POST', `/v1/reservations/${rk.body.id}/decline`, host);
  assert.equal((await pay(rk.body.id)).state, 'voided');
  ok('kim requests -> host declines -> authorization voided, kim is never charged');
  const rl = await book(leo, villa, d(10), d(12));
  await waitFor('request to expire', async () => (await http('GET', `/v1/reservations/${rl.body.id}`, leo)).body.status === 'expired');
  await waitFor('void', async () => (await pay(rl.body.id)).state === 'voided');
  const late = await http('POST', `/v1/reservations/${rl.body.id}/accept`, host);
  assert.equal(late.status, 409);
  const rm = await book(mia, villa, d(10), d(12));
  assert.equal(rm.status, 201);
  ok(`leo requests -> the host doesn't answer in time -> expired, voided; accepting now -> 409 ${late.body.error.code}; mia can request the same nights`);

  step('Cancellation policies');
  const c1 = await http('POST', `/v1/reservations/${r1.body.id}/cancel`, alice);
  assert.equal(c1.body.refund.pct, 100);
  assert.equal(c1.body.refund.refund, r1.body.total);
  const rebook = await book(carol, loft, D, d(2));
  assert.equal(rebook.status, 201);
  ok(`alice cancels the moderate-policy loft ${c1.body.refund.days_before} days ahead -> full refund ${$(c1.body.refund.refund)}; carol books those nights`);
  const soon = await book(dave, flat, addDays(today(), 10), addDays(today(), 12));
  const c2 = await http('POST', `/v1/reservations/${soon.body.id}/cancel`, dave);
  assert.equal(c2.body.refund.pct, 50);
  assert.equal(c2.body.refund.refund, Math.round((soon.body.total - soon.body.quote.service_fee) / 2));
  ok(`dave cancels a strict-policy flat 10 days ahead -> 50% of the nights and cleaning (${$(c2.body.refund.refund)} of ${$(soon.body.total)}); the service fee isn't refunded`);

  step('Search results are cached; the booking is the arbiter');
  const [nina, oscar] = await Promise.all([guest('nina'), guest('oscar')]);
  const P = `/v1/search?lat=48.8566&lng=2.3522&radius_km=2&checkin=${d(50)}&checkout=${d(52)}&guests=2&limit=1000`;
  const p1 = (await http('GET', P, nina, undefined, { 'cache-control': 'no-cache' })).body;
  const target = p1.results.find((r) => r.instant_book);
  const nb = await book(nina, target.id, d(50), d(52));
  assert.equal(nb.status, 201);
  const p2 = (await http('GET', P, oscar)).body;
  assert.equal(p2.cached, true);
  assert.ok(p2.results.some((r) => r.id === target.id));
  const ob = await book(oscar, target.id, d(50), d(52));
  assert.equal(ob.status, 409);
  const p3 = (await http('GET', `${P}&sort=distance`, oscar, undefined, { 'cache-control': 'no-cache' })).body;
  assert.ok(!p3.results.some((r) => r.id === target.id));
  ok(`nina books "${target.title}"; oscar's search (cached) still lists it -> his booking gets 409, not a double booking`);
  ok('a fresh (uncached) search no longer lists it: the cache is allowed to be stale, the calendar is not');

  step('Double-blind reviews');
  await http('POST', `/admin/reservations/${r2.body.id}/complete`);
  const br = await http('POST', `/v1/reservations/${r2.body.id}/reviews`, bob, { rating: 5, body: 'Lovely loft' });
  assert.equal(br.body.revealed, false);
  assert.equal((await http('GET', `/v1/reservations/${r2.body.id}/reviews`, host)).body.reviews.length, 0);
  ok("bob's stay ends; bob reviews 5★ -> hidden: the host can't see it before writing their own");
  const hr = await http('POST', `/v1/reservations/${r2.body.id}/reviews`, host, { rating: 4, body: 'Great guest' });
  assert.equal(hr.body.revealed, true);
  assert.equal((await http('GET', `/v1/reservations/${r2.body.id}/reviews`, bob)).body.reviews.length, 2);
  ok('the host reviews bob -> both reviews are revealed at once (neither could retaliate)');
  await http('POST', `/admin/reservations/${gb.body.id}/complete`);
  await http('POST', `/v1/reservations/${gb.body.id}/reviews`, gina, { rating: 3, body: 'Noisy street' });
  await waitFor('window to close', async () => (await http('GET', `/v1/reservations/${gb.body.id}/reviews`, host)).body.reviews.length === 1);
  const rating = (await http('GET', `/v1/listings/${loft}`, gina)).body.rating;
  assert.deepEqual(rating, { average: 4, count: 2 });
  ok(`gina reviews 3★, the host never does -> revealed when the window closes; the loft is now ${rating.average}★ (${rating.count} reviews)`);

  step('Invariants');
  const check = await waitFor('all abandoned money released', async () => {
    const c = (await http('GET', '/admin/check')).body;
    const p = await (await fetch(`${PAYGW}/stats`)).json();
    const { rows: [{ n: requested }] } = await db.query(`SELECT count(*)::int AS n FROM reservations WHERE status = 'requested'`);
    return c.unvoided === 0 && p.authorized_open === requested ? { c, p, requested } : null;
  });
  assert.equal(check.c.overlapping, 0);
  assert.equal(check.c.captured, check.p.captured_amount);
  assert.equal(check.c.refunded, check.p.refunded_amount);
  ok(`no two active reservations of any listing share a night (checked across the whole table)`);
  ok(`captured ${$(check.p.captured_amount)} and refunded ${$(check.p.refunded_amount)} at the processor = our records exactly`);
  ok(`open card authorizations = ${check.p.authorized_open} = requests still waiting for a host; nothing abandoned holds a guest's money`);

  await db.end();
  console.log('\n\x1b[32mAll checks passed.\x1b[0m');
}

main().catch((err) => {
  console.error('\n\x1b[31mFAILED:\x1b[0m', err.message);
  process.exit(1);
});
