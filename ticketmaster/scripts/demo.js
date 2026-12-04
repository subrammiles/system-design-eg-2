// End-to-end walkthrough against the running stack (docker compose up -d --build).
// Every step asserts; exits non-zero on the first failure. Each run creates new events (re-runnable).
//   node scripts/demo.js           (~45 s)
import assert from 'node:assert/strict';
import { execSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import pg from 'pg';
import Redis from 'ioredis';

const APIS = [process.env.API1_URL ?? 'http://localhost:8360', process.env.API2_URL ?? 'http://localhost:8361'];
const PAYGW = process.env.PAYGW_URL ?? 'http://localhost:8362';
const db = new pg.Pool({ connectionString: process.env.DATABASE_URL ?? 'postgres://tm:tm@localhost:5456/ticketmaster', max: 4 });
const redis = new Redis(process.env.REDIS_URL ?? 'redis://localhost:6407', { maxRetriesPerRequest: null });
const ROOT = new URL('..', import.meta.url).pathname;
const RUN = randomUUID().slice(0, 6);
const CARD = '4242 4242 4242 4242';
const DECLINED = '4000 0000 0000 0002';
const SLOW = '4000 0000 0000 0077';

const step = (t) => console.log(`\n\x1b[1m▶ ${t}\x1b[0m`);
const ok = (t) => console.log(`  \x1b[32m✔\x1b[0m ${t}`);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const money = (c) => `$${(c / 100).toFixed(0)}`;

let rr = 0;
async function call(method, path, { user, body, token, api } = {}) {
  const base = APIS[api ?? rr++ % APIS.length]; // spread load over both API instances
  const headers = { 'content-type': 'application/json' };
  if (user) headers['X-User'] = user;
  if (token) headers['X-Access-Token'] = token;
  const res = await fetch(`${base}${path}`, { method, headers, body: body && JSON.stringify(body) });
  return { status: res.status, body: await res.json() };
}
const u = (name) => `${name}-${RUN}`;
const hold = (ev, user, body, extra) => call('POST', `/events/${ev}/holds`, { user, body, ...extra });
const buy = (ev, user, holdId, card = CARD) => call('POST', `/events/${ev}/holds/${holdId}/purchase`, { user, body: { card } });
const seatMap = async (ev) => (await call('GET', `/events/${ev}/seats`)).body;
const seatStatus = async (ev, id) => { await sleep(250); return (await seatMap(ev)).seats.find((s) => s.id === id).status; }; // past the 200 ms map cache

async function waitFor(what, fn, ms = 30000) {
  const t0 = Date.now();
  for (;;) {
    const v = await fn().catch(() => null);
    if (v) return v;
    if (Date.now() - t0 > ms) throw new Error(`timed out waiting for: ${what}`);
    await sleep(200);
  }
}

async function main() {
  for (const a of APIS) await waitFor(a, async () => (await fetch(`${a}/health`)).ok, 60000);

  step('An event with 400 seats; the seat map comes from Redis');
  const ev = (await call('POST', '/admin/events', { body: { name: `Concert ${RUN}`, rows: 10, seatsPerRow: 40, maxPerUser: 4 } })).body.id;
  const map0 = await seatMap(ev);
  assert.deepEqual(map0.counts, { available: 400, held: 0, sold: 0 });
  ok(`400 seats (rows A-J x 40): ${money(map0.seats[0].priceCents)} front rows, ${money(map0.seats[399].priceCents)} at the back`);

  step('Hold -> pay -> confirm');
  const h1 = await hold(ev, u('alice'), { seats: ['A-01', 'A-02'] }, { api: 0 });
  assert.equal(h1.status, 201);
  ok(`alice holds ${h1.body.seats.join(', ')} for ${money(h1.body.amountCents)} until ${h1.body.expiresAt.slice(11, 19)} (via ${h1.body.servedBy})`);
  assert.equal(await seatStatus(ev, 'A-01'), 'held');
  ok('seat map (other API instance) shows them as held');
  const o1 = await buy(ev, u('alice'), h1.body.holdId);
  assert.equal(o1.status, 201, JSON.stringify(o1.body));
  assert.equal(await seatStatus(ev, 'A-01'), 'sold');
  ok(`paid -> order ${o1.body.orderId.slice(0, 8)}, charge ${o1.body.chargeId}; seats now sold`);

  step('Best available, and a double-clicked "Buy" charges once');
  const h2 = await hold(ev, u('bob'), { quantity: 2 });
  assert.deepEqual(h2.body.seats, ['A-03', 'A-04']);
  ok(`bob asks for any 2 seats -> ${h2.body.seats.join(', ')} (best adjacent pair, picked inside Redis)`);
  const [p1, p2] = await Promise.all([buy(ev, u('bob'), h2.body.holdId), buy(ev, u('bob'), h2.body.holdId)]);
  assert.deepEqual([p1.status, p2.status].sort(), [200, 201]);
  assert.equal(p1.body.orderId, p2.body.orderId);
  const charges = (await (await fetch(`${PAYGW}/charges`)).json()).filter((c) => c.key.startsWith(`hold:${h2.body.holdId}`));
  assert.equal(charges.length, 1);
  ok(`two simultaneous purchase requests -> ${p1.status} + ${p2.status}, same order, 1 charge at the gateway`);

  step('500 people click the same 2 seats at the same moment');
  const rush = await Promise.all(Array.from({ length: 500 }, (_, i) => hold(ev, u(`fan${i}`), { seats: ['B-10', 'B-11'] })));
  const winners = rush.filter((r) => r.status === 201);
  assert.equal(winners.length, 1);
  assert.ok(rush.filter((r) => r.status === 409).every((r) => r.body.error === 'SEAT_TAKEN'));
  ok(`exactly 1 hold granted; 499 x 409 SEAT_TAKEN (one atomic Lua script per attempt, across 2 API instances)`);

  step('Holds expire on their own: abandoned seats go back on sale');
  const h3 = await hold(ev, u('carol'), { seats: ['C-01', 'C-02'] });
  assert.equal((await hold(ev, u('dave'), { seats: ['C-01'] })).body.error, 'SEAT_TAKEN');
  ok('carol holds C-01, C-02 and walks away; dave can\'t take C-01');
  const h4 = await waitFor('hold expiry', async () => { const r = await hold(ev, u('dave'), { seats: ['C-01'] }); return r.status === 201 ? r : null; }, 10000);
  ok(`${Math.round((Date.parse(h4.body.expiresAt) - Date.parse(h3.body.expiresAt)) / 1000)} s later her hold expired (no cleanup job: expiry is checked inside the script) -> dave gets C-01`);
  const late = await buy(ev, u('carol'), h3.body.holdId);
  assert.equal(late.status, 409);
  assert.equal(late.body.error, 'HOLD_EXPIRED');
  ok('carol comes back and tries to pay -> 409 HOLD_EXPIRED, and she is not charged');
  await call('DELETE', `/events/${ev}/holds/${h4.body.holdId}`, { user: u('dave') });

  step('Paying extends the hold: a slow payment can\'t lose the seats');
  const h5 = await hold(ev, u('erin'), { seats: ['D-05'] });
  await sleep(4000); // 1 s of the 5 s hold left
  const slowPay = buy(ev, u('erin'), h5.body.holdId, SLOW); // the card takes 3 s
  await sleep(2000);
  const steal = await hold(ev, u('frank'), { seats: ['D-05'] });
  assert.equal(steal.body.error, 'SEAT_TAKEN');
  const paid = await slowPay;
  assert.equal(paid.status, 201);
  ok('erin starts paying with 1 s left on the hold; the card takes 3 s');
  ok('at second 6 (hold would have expired) frank tries D-05 -> SEAT_TAKEN; erin\'s purchase completes -> 201');

  step('Declined card: the hold survives, and another card works');
  const h6 = await hold(ev, u('grace'), { seats: ['D-10', 'D-11'] });
  const d = await buy(ev, u('grace'), h6.body.holdId, DECLINED);
  assert.equal(d.status, 402);
  const d2 = await buy(ev, u('grace'), h6.body.holdId, CARD);
  assert.equal(d2.status, 201);
  ok('card ...0002 -> 402 CARD_DECLINED; same hold, card ...4242 -> 201 (new card = new idempotency key)');

  step('Fairness limits: one active hold per user, at most 4 tickets per user');
  const h7 = await hold(ev, u('harry'), { quantity: 2 });
  assert.equal((await hold(ev, u('harry'), { quantity: 2 })).body.error, 'ALREADY_HOLDING');
  ok('second hold while holding -> 409 ALREADY_HOLDING (no hoarding seats in 10 tabs)');
  await buy(ev, u('harry'), h7.body.holdId);
  const over = await hold(ev, u('harry'), { quantity: 3 });
  assert.equal(over.body.error, 'LIMIT_REACHED');
  assert.equal((await hold(ev, u('harry'), { quantity: 2 })).status, 201);
  ok(`bought 2, asks for 3 more -> 409 LIMIT_REACHED (max ${over.body.max}); 2 more -> 201`);

  step('Postgres is the final arbiter: even if Redis is wrong, a seat is sold once');
  await redis.hset(`seats:{${ev}}`, 'A-01', ''); // simulate a lost update: Redis forgets alice's seat was sold
  const h8 = await hold(ev, u('ivan'), { seats: ['A-01'] });
  assert.equal(h8.status, 201);
  ok('Redis "forgot" that A-01 is sold -> ivan gets a hold on it');
  const clash = await buy(ev, u('ivan'), h8.body.holdId);
  assert.equal(clash.status, 409);
  assert.equal(clash.body.error, 'SEAT_UNAVAILABLE');
  const refunded = (await (await fetch(`${PAYGW}/charges`)).json()).find((c) => c.id === clash.body.refunded);
  assert.equal(refunded.refunded, true);
  ok(`his purchase -> UPDATE ... WHERE status = 'available' matched 0 rows -> 409, charge ${refunded.id} refunded`);
  const { rows: [t] } = await db.query("SELECT count(*)::int AS n FROM tickets WHERE event_id = $1 AND seat_id = 'A-01'", [ev]);
  assert.equal(t.n, 1);
  assert.equal(await seatStatus(ev, 'A-01'), 'sold');
  ok('A-01 still has exactly 1 ticket (alice\'s), and Redis was repaired from the database');

  step('Redis restarts and loses everything: seat state is rebuilt from Postgres');
  const soldBefore = (await seatMap(ev)).counts.sold;
  execSync('docker compose restart redis', { cwd: ROOT, stdio: 'ignore' });
  await waitFor('redis back', async () => (await redis.ping()) === 'PONG');
  const after = await waitFor('seat map', async () => { const r = await call('GET', `/events/${ev}/seats`); return r.status === 200 ? r.body : null; });
  assert.equal(after.counts.sold, soldBefore);
  assert.equal(after.counts.held, 0);
  assert.equal((await hold(ev, u('judy'), { seats: ['A-02'] })).body.error, 'SEAT_TAKEN');
  ok(`all ${soldBefore} sold seats are still sold (holds were lost: those shoppers simply pick again)`);

  step('Flash sale: 800 fans, 400 seats, a waiting room in front');
  const hot = (await call('POST', '/admin/events', { body: { name: `Hot ${RUN}`, rows: 10, seatsPerRow: 40, maxPerUser: 2, queue: true, saleStartsInMs: 4000 } })).body.id;
  const early = Array.from({ length: 600 }, (_, i) => u(`early${i}`));
  const lateFans = Array.from({ length: 200 }, (_, i) => u(`late${i}`));
  const tooSoon = await hold(hot, early[0], { quantity: 2 });
  assert.equal(tooSoon.body.error, 'SALE_NOT_OPEN');
  for (let i = 0; i < early.length; i += 100) await Promise.all(early.slice(i, i + 100).map((f) => call('POST', `/events/${hot}/queue`, { user: f })));
  const pos = await Promise.all(early.map(async (f) => (await call('GET', `/events/${hot}/queue/me`, { user: f })).body.position));
  const n = pos.length; const mean = (n + 1) / 2;
  const corr = pos.reduce((s, p, i) => s + (p - mean) * (i + 1 - mean), 0) / pos.reduce((s, _p, i) => s + (i + 1 - mean) ** 2, 0);
  assert.ok(Math.abs(corr) < 0.25, `join order vs position correlation ${corr}`);
  ok(`600 fans join before the sale opens; their places are a lottery (join order vs place: r = ${corr.toFixed(2)})`);
  ok(`before the sale opens, holding seats -> 403 ${tooSoon.body.error}`);

  await waitFor('sale open', async () => (await hold(hot, 'probe', { quantity: 1 })).body.error === 'NOT_ADMITTED', 10000);
  const noToken = await hold(hot, early[0], { quantity: 2 });
  const forged = await hold(hot, early[0], { quantity: 2 }, { token: 'eyJlIjoieCJ9.Zm9yZ2VkLXNpZ25hdHVyZS1mb3JnZWQtc2lnbmF0dXJlLWZvcmc' });
  assert.equal(noToken.body.error, 'NOT_ADMITTED');
  assert.equal(forged.body.reason, 'invalid access token');
  ok(`sale open, but skipping the queue -> 403: "${noToken.body.reason}" / forged token: "${forged.body.reason}"`);
  for (let i = 0; i < lateFans.length; i += 100) await Promise.all(lateFans.slice(i, i + 100).map((f) => call('POST', `/events/${hot}/queue`, { user: f })));
  const t0 = Date.now();

  // Every fan: poll the waiting room, then hold 2 seats and pay.
  const outcome = {};
  const admittedAt = [];
  const admitted = { early: [], late: [] };
  await Promise.all([...early, ...lateFans].map(async (fan) => {
    await sleep(Math.random() * 500);
    let token;
    for (;;) {
      const r = await call('GET', `/events/${hot}/queue/me`, { user: fan });
      if (r.body.status === 'admitted') { token = r.body.accessToken; break; }
      await sleep(400 + Math.random() * 200);
    }
    admittedAt.push(Date.now() - t0);
    admitted[fan.startsWith('late') ? 'late' : 'early'].push(Date.now() - t0);
    const h = await hold(hot, fan, { quantity: 2 }, { token });
    if (h.status !== 201) { outcome[h.body.error] = (outcome[h.body.error] ?? 0) + 1; return; }
    const p = await buy(hot, fan, h.body.holdId);
    outcome[p.status === 201 ? 'bought' : p.body.error] = (outcome[p.status === 201 ? 'bought' : p.body.error] ?? 0) + 1;
  }));
  admittedAt.sort((a, b) => a - b);
  ok(`gatekeeper admitted 800 fans at ~200/s: first after ${admittedAt[0]} ms, last after ${(admittedAt.at(-1) / 1000).toFixed(1)} s`);
  const avg = (a) => a.reduce((x, y) => x + y, 0) / a.length;
  assert.ok(avg(admitted.late) > avg(admitted.early) + 1000, `early ${avg(admitted.early)} late ${avg(admitted.late)}`);
  ok(`the 200 who came after the sale opened queued behind all 600 early fans (admitted on average ${(avg(admitted.early) / 1000).toFixed(1)} s vs ${(avg(admitted.late) / 1000).toFixed(1)} s)`);
  assert.equal(outcome.bought, 200, JSON.stringify(outcome));
  assert.equal(outcome.SOLD_OUT, 600, JSON.stringify(outcome));
  ok(`200 fans bought 2 seats each; 600 got SOLD_OUT. No other errors: ${JSON.stringify(outcome)}`);
  const { rows: [tk] } = await db.query('SELECT count(*)::int AS n, count(DISTINCT seat_id)::int AS d FROM tickets WHERE event_id = $1', [hot]);
  assert.deepEqual(tk, { n: 400, d: 400 });
  assert.deepEqual((await seatMap(hot)).counts, { available: 0, held: 0, sold: 400 });
  ok('Postgres: 400 tickets for 400 distinct seats. Sold out, nothing double-booked, nothing left unsold');

  await db.end(); redis.disconnect();
  console.log('\n\x1b[32mAll checks passed.\x1b[0m');
}

main().catch(async (err) => {
  console.error('\n\x1b[31mFAILED:\x1b[0m', err.message);
  process.exit(1);
});
