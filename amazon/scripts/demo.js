// End-to-end scenario against the running stack. Every step asserts.
//   node scripts/demo.js      (API :8340; PostgreSQL :5454 for inventory checks and the naive-oversell comparison)
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import pg from 'pg';

const API = process.env.API ?? 'http://localhost:8340';
const TAG = randomBytes(2).toString('hex');
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const step = (t) => console.log(`\n\x1b[1m▶ ${t}\x1b[0m`);
const info = (t) => console.log(`    ${t}`);
let checks = 0;
const check = (c, m) => { assert.ok(c, m); checks++; console.log(`  \x1b[32m✔\x1b[0m ${m}`); };
async function call(method, path, { token, session, body, key } = {}) {
  const r = await fetch(`${API}${path}`, { method, headers: { 'content-type': 'application/json', ...(token && { authorization: `Bearer ${token}` }), ...(session && { 'x-session': session }), ...(key && { 'idempotency-key': key }) }, body: body && JSON.stringify(body) });
  return { status: r.status, json: await r.json().catch(() => null), headers: r.headers };
}
async function api(method, path, opts) { const r = await call(method, path, opts); if (r.status >= 400) throw new Error(`${method} ${path} -> ${r.status} ${JSON.stringify(r.json)}`); return r.json; }
async function waitFor(what, fn, ms = 30_000, every = 200) {
  const t0 = Date.now();
  for (;;) { const v = await fn(); if (v) return v; if (Date.now() - t0 > ms) throw new Error(`timed out: ${what}`); await sleep(every); }
}
const many = (n, fn) => Promise.all(Array.from({ length: n }, (_, i) => fn(i)));
const CAT = `audio-${TAG}`;
const product = (p) => api('POST', '/admin/products', { body: { category: CAT, ...p } });
const user = (name, city = 'Pune') => api('POST', '/users', { body: { name, city } });
const add = (u, pid, qty = 1) => api('POST', '/cart/items', { token: u.token, body: { product_id: pid, qty } });
const checkout = (u, payment, key = randomBytes(6).toString('hex')) => call('POST', '/checkout', { token: u.token, key, body: { payment } });
const order = (u, oid) => api('GET', `/orders/${oid}`, { token: u.token });
const settled = (u, oid, states = ['CONFIRMED', 'REJECTED', 'CANCELLED', 'SHIPPED', 'DELIVERED']) => waitFor(`order ${oid}`, async () => { const o = await order(u, oid); return states.includes(o.status) && o; });
const search = (q) => api('GET', `/search?${new URLSearchParams({ category: CAT, ...q })}`);
const CARD = { method: 'CARD', card: '4242424242424242' };

async function main() {
  const db = new pg.Pool({ connectionString: process.env.PG ?? 'postgres://shop:shop@localhost:5454/amazon', max: 120 });
  const stock = async (pid) => (await db.query('SELECT sum(on_hand)::int AS on_hand, sum(reserved)::int AS reserved FROM inventory WHERE product_id = $1', [pid])).rows[0];
  try {
    // ================================================================ catalog + search
    step('Catalog and search (Elasticsearch: fuzzy text, filters, facets, popularity)');
    const sony = await product({ name: 'Sony WH-1000XM5 Wireless Noise Cancelling Headphones', brand: 'Sony', price_cents: 2999000, stock: { 'W-MUM': 20, 'W-DEL': 20 } });
    const boat = await product({ name: 'boAt Rockerz 450 Wireless Headphones', brand: 'boAt', price_cents: 149900, stock: { 'W-MUM': 50 } });
    const boult = await product({ name: 'Boult Q Wireless Headphones', brand: 'Boult', price_cents: 149900, stock: { 'W-MUM': 50 } }); // the flash-sale item
    const jbl = await product({ name: 'JBL Tune 510BT Wireless Headphones', brand: 'JBL', price_cents: 449900, stock: { 'W-DEL': 30 } });
    const caseP = await product({ name: 'Hard Shell Headphone Case', brand: 'Generic', price_cents: 59900, stock: { 'W-BLR': 100 } });
    const cable = await product({ name: 'Braided USB-C Cable', brand: 'Generic', price_cents: 29900, stock: { 'W-DEL': 2 } });
    const mouse = await product({ name: 'Logitech M331 Silent Wireless Mouse', brand: 'Logitech', price_cents: 99900, stock: { 'W-MUM': 10, 'W-BLR': 10 } });
    const r1 = await waitFor('indexed', async () => { const r = await search({ q: 'wireless headphones' }); return r.total === 4 && r; });
    check(!r1.results.some((x) => x.product_id === mouse.product_id), `"wireless headphones": 4 headphones; the wireless MOUSE is excluded (all terms must match)`);
    const typo = await search({ q: 'wirless headphnes' });
    check(typo.total === 4, 'typo "wirless headphnes" still finds all 4 (fuzzy matching)');
    const cheap = await search({ q: 'wireless headphones', max: '500000' });
    check(cheap.total === 3 && cheap.facets.brands.length === 3 && !cheap.results.some((x) => x.brand === 'Sony'),
      `filter price <= 5000: ${cheap.results.map((x) => x.brand).join(', ')}; facets ${JSON.stringify(cheap.facets.brands.map((b) => `${b.brand}:${b.count}`))}`);
    const p1 = await call('GET', `/products/${sony.product_id}`);
    const p2 = await call('GET', `/products/${sony.product_id}`);
    await api('PATCH', `/admin/products/${sony.product_id}`, { body: { price_cents: 2699000 } });
    const p3 = await call('GET', `/products/${sony.product_id}`);
    check(p1.headers.get('x-cache') === 'MISS' && p2.headers.get('x-cache') === 'HIT' && p3.headers.get('x-cache') === 'MISS' && p3.json.price_cents === 2699000,
      'product page: MISS, then HIT from Redis; a price change invalidates it -> MISS with the new price');

    // ================================================================ cart
    step('Cart: guest cart merged at sign-in; price changes are flagged');
    const session = `guest-${TAG}`;
    await api('POST', '/cart/items', { session, body: { product_id: jbl.product_id, qty: 1 } });
    const alice = await user('alice');
    await add(alice, sony.product_id);
    const merged = await api('POST', '/cart/merge', { token: alice.token, session });
    await api('PATCH', `/admin/products/${jbl.product_id}`, { body: { price_cents: 399900 } });
    const cart = await api('GET', '/cart', { token: alice.token });
    check(merged.items.length === 2 && cart.items.find((i) => i.product_id === jbl.product_id).notice === 'price dropped from 4499 to 3999',
      `guest's JBL + alice's Sony = 2 lines after sign-in; JBL shows "${cart.items.find((i) => i.product_id === jbl.product_id).notice}"; total ₹${cart.total_cents / 100}`);

    // ================================================================ happy path
    step('Checkout: queue -> reserve -> pay (signed webhook) -> confirm -> ship -> deliver');
    const key = `k-${TAG}`;
    const t0 = Date.now();
    const c1 = await checkout(alice, CARD, key);
    const dup = await checkout(alice, CARD, key);
    check(c1.status === 202 && c1.json.status === 'PLACED' && dup.json.order_id === c1.json.order_id && dup.json.duplicate,
      `checkout answered 202 in ${Date.now() - t0} ms (work is queued); a double click with the same Idempotency-Key returns the same order`);
    const before = Number((await api('GET', '/admin/stats')).webhooks.duplicates_ignored ?? 0);
    const o1 = await settled(alice, c1.json.order_id);
    await sleep(500);
    const after = Number((await api('GET', '/admin/stats')).webhooks.duplicates_ignored ?? 0);
    check(o1.status === 'CONFIRMED' || o1.status === 'SHIPPED' || o1.status === 'DELIVERED', `order ${o1.order_id}: ${o1.timeline.map((t) => t.status).join(' -> ')} (${o1.timeline[1].note})`);
    check(after > before, `the gateway delivered the webhook twice (at-least-once); the duplicate was ignored (${after - before} so far)`);
    const bob = await user('bob', 'Pune');
    await add(bob, cable.product_id); await add(bob, caseP.product_id);
    const c2 = await checkout(bob, { method: 'UPI' });
    const o2 = await waitFor('delivered', async () => { const o = await order(bob, c2.json.order_id); return o.status === 'DELIVERED' && o; }, 30_000);
    check(o2.shipments.length === 2 && o2.shipments.map((s) => s.warehouse_id).sort().join() === 'W-BLR,W-DEL' && o2.shipments.every((s) => s.timeline.join() === 'CREATED,SHIPPED,OUT_FOR_DELIVERY,DELIVERED'),
      `bob (Pune) buys a cable stocked only in Delhi + a case stocked only in Bengaluru -> 2 shipments, each CREATED -> SHIPPED -> OUT_FOR_DELIVERY -> DELIVERED`);
    const notes = await waitFor('notified', async () => { const n = await api('GET', '/notifications', { token: bob.token }); return n.filter((x) => x.kind === 'DELIVERED').length === 2 && n; });
    check(notes[0].kind === 'ORDER_CONFIRMED' && notes.some((n) => n.kind === 'OUT_FOR_DELIVERY' && n.channels.join() === 'push,sms'),
      `bob was notified ${notes.length} times: ${[...new Set(notes.map((n) => n.kind))].join(', ')} (out-for-delivery by push + SMS)`);

    // ================================================================ compensations
    step('Saga compensations: declined card, payment timeout, late payment, out of stock, cash on delivery');
    const cDecl = await user('carol');
    await add(cDecl, mouse.product_id, 2);
    const s0 = await stock(mouse.product_id);
    const d = await settled(cDecl, (await checkout(cDecl, { method: 'CARD', card: '4000000000000002' })).json.order_id);
    const s1 = await stock(mouse.product_id);
    check(d.status === 'CANCELLED' && d.reason === 'PAYMENT_FAILED' && s1.reserved === s0.reserved && s1.on_hand === s0.on_hand,
      `declined card: ${d.timeline.map((t) => t.status).join(' -> ')}; the 2 reserved mice went back on sale`);
    const slow = await user('dan');
    await add(slow, mouse.product_id);
    const tS = Date.now();
    const sl = await settled(slow, (await checkout(slow, { method: 'CARD', card: '4000000000000003' })).json.order_id);
    check(sl.status === 'CANCELLED' && sl.reason === 'PAYMENT_TIMEOUT', `slow payment: no answer within the 3 s hold -> cancelled after ${((Date.now() - tS) / 1000).toFixed(1)} s, stock released`);
    const ref = await waitFor('refund', async () => { const o = await order(slow, sl.order_id); return o.payment_status === 'REFUNDED' && o; }, 20_000, 300);
    check(ref.status === 'CANCELLED' && ref.timeline.at(-1).status === 'REFUNDED', 'the payment then succeeds after all (6 s) - the order stays cancelled and the money is refunded automatically');
    const eve = await user('eve');
    await add(eve, cable.product_id, 5);
    const oos = await settled(eve, (await checkout(eve, CARD)).json.order_id);
    check(oos.status === 'REJECTED' && oos.reason.startsWith('OUT_OF_STOCK'), `5 cables but only ${(await stock(cable.product_id)).on_hand} left -> REJECTED (${oos.reason}); nothing was charged`);
    const fay = await user('fay', 'Bengaluru');
    await add(fay, caseP.product_id);
    const cod = await settled(fay, (await checkout(fay, { method: 'COD' })).json.order_id);
    check(cod.payment_status === 'COD_DUE' && cod.shipments !== undefined && ['CONFIRMED', 'SHIPPED', 'DELIVERED'].includes(cod.status), 'cash on delivery: confirmed straight away, payment due at the door');

    // ================================================================ flash sale
    step('Flash sale: 400 buyers, 50 units - no overselling');
    const BUYERS = 400;
    const buyers = await many(BUYERS, (i) => user(`buyer${i}`));
    await many(BUYERS, (i) => add(buyers[i], boult.product_id));
    const tF = Date.now();
    const placed = await many(BUYERS, (i) => checkout(buyers[i], { method: 'UPI' }));
    const acceptMs = Date.now() - tF;
    check(placed.every((p) => p.status === 202), `all ${BUYERS} checkouts accepted in ${acceptMs} ms - the order queue absorbs the spike`);
    const finals = await waitFor('flash sale settled', async () => {
      const r = (await db.query(`SELECT status, count(*)::int AS n FROM orders WHERE order_id = ANY($1) GROUP BY status`, [placed.map((p) => p.json.order_id)])).rows;
      const m = Object.fromEntries(r.map((x) => [x.status, x.n]));
      return (m.CONFIRMED ?? 0) + (m.SHIPPED ?? 0) + (m.DELIVERED ?? 0) + (m.REJECTED ?? 0) === BUYERS && m;
    }, 60_000, 500);
    const sold = BUYERS - finals.REJECTED;
    const bs = await stock(boult.product_id);
    check(sold === 50 && bs.on_hand === 0 && bs.reserved === 0, `${sold} orders confirmed, ${finals.REJECTED} rejected as out of stock; stock is exactly 0 (never negative, nothing left reserved)`);
    // the same race without a lock / conditional update
    await db.query('CREATE TABLE IF NOT EXISTS naive_stock_demo (id TEXT PRIMARY KEY, n INT NOT NULL)');
    await db.query('INSERT INTO naive_stock_demo VALUES ($1, 10)', [TAG]);
    let naiveSold = 0;
    await many(100, async () => {
      const { n } = (await db.query('SELECT n FROM naive_stock_demo WHERE id = $1', [TAG])).rows[0]; // read...
      await sleep(5);
      if (n > 0) { await db.query('UPDATE naive_stock_demo SET n = $2 WHERE id = $1', [TAG, n - 1]); naiveSold++; } // ...then write: lost updates
    });
    const left = (await db.query('SELECT n FROM naive_stock_demo WHERE id = $1', [TAG])).rows[0].n;
    await db.query('DELETE FROM naive_stock_demo WHERE id = $1', [TAG]);
    check(naiveSold > 10, `for contrast, naive read-then-write on 10 units: ${naiveSold} "successful" sales and ${left} still "in stock" - ${naiveSold - 10} sales of stock that doesn't exist`);
    const rb = await waitFor('popularity', async () => { const r = await search({ q: 'wireless headphones', max: '200000' }); return r.results[0].product_id === boult.product_id && r; }, 15_000, 500);
    check(rb.results[0].sales === 50, `search: Boult and boAt match the query equally, but Boult now ranks first (${rb.results[0].sales} sales boost the score: ${rb.results[0].score} vs ${rb.results[1].score})`);

    // ================================================================ rate limit, reviews, bought together
    step('Rate limiting, verified reviews, frequently bought together');
    const spam = await user('spammer');
    const burst = await many(12, () => checkout(spam, CARD));
    check(burst.filter((r) => r.status === 429).length === 7, `12 checkouts at once from one account: ${burst.filter((r) => r.status === 429).length} x 429 (token bucket: burst 5, refill 1/s)`);
    const noBuy = await call('POST', `/products/${caseP.product_id}/reviews`, { token: alice.token, body: { rating: 5 } });
    const rv = await call('POST', `/products/${caseP.product_id}/reviews`, { token: bob.token, body: { rating: 4, text: 'solid' } });
    const again = await call('POST', `/products/${caseP.product_id}/reviews`, { token: bob.token, body: { rating: 1 } });
    const page = await waitFor('rating', async () => { const p = await api('GET', `/products/${caseP.product_id}`); return p.rating_count === 1 && p; });
    check(noBuy.status === 403 && rv.status === 201 && again.status === 409 && page.rating_avg === 4,
      'alice never bought the case: 403; bob received it: review accepted; a second review: 409; the product page shows 4.0 (cache invalidated)');
    for (let i = 0; i < 3; i++) { const u = await user(`fan${i}`); await add(u, boat.product_id); await add(u, caseP.product_id); await settled(u, (await checkout(u, { method: 'UPI' })).json.order_id); }
    const fbt = await waitFor('fbt', async () => { const p = await api('GET', `/products/${boat.product_id}`); return p.bought_together[0]?.times >= 3 && p; });
    check(fbt.bought_together[0].product_id === caseP.product_id, `boAt page: "Frequently bought together: ${fbt.bought_together[0].name}" (${fbt.bought_together[0].times} orders)`);
    info(`order timeline: ${o2.timeline.map((t) => t.status).join(' -> ')}`);

    console.log(`\n\x1b[1;32mAll ${checks} checks passed.\x1b[0m`);
  } finally { await db.end(); }
}
main().catch((e) => { console.error('\n\x1b[31m✘', e.message, '\x1b[0m'); process.exit(1); });
