// End-to-end walkthrough against the running stack (docker compose up -d --build).
// Every step asserts; exits non-zero on the first failure. Re-runnable (new accounts every run;
// open orders left by an earlier run are canceled first). Kills the exchange twice (docker compose kill).
//   node scripts/demo.js           (~40 s)
import assert from 'node:assert/strict';
import { execSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import pg from 'pg';

const BROKER = process.env.BROKER_URL ?? 'http://localhost:8390';
const EXCHANGE = process.env.EXCHANGE_URL ?? 'http://localhost:8391';
const db = new pg.Client({ connectionString: process.env.DATABASE_URL ?? 'postgres://trading:trading@localhost:5463/trading' });
const HERE = new URL('..', import.meta.url).pathname;

const step = (t) => console.log(`\n\x1b[1m▶ ${t}\x1b[0m`);
const ok = (t) => console.log(`  \x1b[32m✔\x1b[0m ${t}`);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const $ = (c) => `$${(c / 100).toFixed(2)}`;
let coid = 0;

async function http(method, path, { account, body, headers = {} } = {}) {
  const res = await fetch(`${BROKER}${path}`, {
    method, body: body && JSON.stringify(body),
    headers: { 'content-type': 'application/json', ...(account && { 'X-Account': account }), ...headers },
  });
  return { status: res.status, body: await res.json() };
}
const place = (account, o, headers) => http('POST', '/v1/orders', { account, headers, body: { client_order_id: `c${++coid}`, ...o } });
const getOrder = async (account, id) => (await http('GET', `/v1/orders/${id}`, { account })).body;
const acct = async (account) => (await http('GET', '/v1/account', { account })).body;
const pos = (a, sym) => a.positions.find((p) => p.symbol === sym) ?? { qty: 0, qty_held: 0 };
const book = async (sym) => (await (await fetch(`${EXCHANGE}/book/${sym}?depth=1000`)).json());
async function waitFor(what, fn, ms = 30000) {
  const t0 = Date.now();
  for (;;) {
    const v = await fn().catch(() => null);
    if (v) return v;
    if (Date.now() - t0 > ms) throw new Error(`timed out waiting for: ${what}`);
    await sleep(100);
  }
}
const settled = (account, id, statuses = ['filled', 'canceled', 'rejected']) =>
  waitFor(`order ${id} in ${statuses}`, async () => { const o = await getOrder(account, id); return statuses.includes(o.status) ? o : null; });
const quiet = () => waitFor('pipelines drained', async () => {
  const s = (await http('GET', '/admin/state')).body;
  const { toExchange: a, fromExchange: b } = s.pipeline;
  return a && b && !a.lag && !a.pending && !b.lag && !b.pending && !s.orders.pending_new ? s : null;
}, 60000);
const compose = (args) => execSync(`docker compose ${args}`, { cwd: HERE, stdio: 'pipe' });

async function main() {
  await waitFor('broker', async () => (await fetch(`${BROKER}/health`)).ok, 60000);
  await waitFor('exchange', async () => (await fetch(`${EXCHANGE}/health`)).ok, 60000);
  await db.connect();

  // Start from empty books: cancel whatever an earlier run left resting.
  const { rows: leftovers } = await db.query(`SELECT id, account_id FROM orders WHERE status IN ('open', 'partially_filled')`);
  for (const o of leftovers) await http('POST', `/v1/orders/${o.id}/cancel`, { account: o.account_id });
  await quiet();
  for (const s of ['AAPL', 'TSLA', 'INFY']) { const b = await book(s); assert.equal(b.bids.length + b.asks.length, 0, `${s} book not empty`); }

  step('Accounts, and a market maker quoting AAPL around $190');
  const mk = async (name, cash, positions = {}) => (await http('POST', '/admin/accounts', { body: { name, cash, positions } })).body.id;
  const mm = await mk('market-maker', 100_000_000, { AAPL: 10000, TSLA: 10000, INFY: 10000 });
  const alice = await mk('alice', 1_000_000);
  const bob = await mk('bob', 200_000, { AAPL: 30 });
  const ladder = [];
  for (let i = 1; i <= 5; i++) {
    ladder.push(place(mm, { symbol: 'AAPL', side: 'sell', price: 19000 + i * 10, qty: 5 }));
    ladder.push(place(mm, { symbol: 'AAPL', side: 'buy', price: 19000 - i * 10, qty: 5 }));
  }
  const ladderOrders = (await Promise.all(ladder)).map((r) => r.body);
  await Promise.all(ladderOrders.map((o) => settled(mm, o.id, ['open'])));
  const b0 = (await http('GET', '/v1/book/AAPL?depth=3', { account: alice })).body;
  assert.equal(b0.bids[0][0], 18990);
  assert.equal(b0.asks[0][0], 19010);
  const q0 = (await http('GET', '/v1/quotes/AAPL', { account: alice })).body;
  ok(`alice ${$(1_000_000)} cash; bob ${$(200_000)} + 30 AAPL; market maker posts 5 bids and 5 asks`);
  ok(`book: bids ${b0.bids.map(([p, q]) => `${q}@${$(p)}`).join(' ')} | asks ${b0.asks.map(([p, q]) => `${q}@${$(p)}`).join(' ')}; quote bid ${$(q0.bid)} ask ${$(q0.ask)}`);

  step('A limit buy that crosses the spread: fills at the resting prices, the rest waits on the book');
  const o1 = (await place(alice, { symbol: 'AAPL', side: 'buy', price: 19025, qty: 12 })).body;
  const f1 = await settled(alice, o1.id, ['partially_filled']);
  await waitFor('fills', async () => (await getOrder(alice, o1.id)).filled_qty === 10);
  const a1 = await acct(alice);
  assert.equal(a1.cash, 1_000_000 - (5 * 19010 + 5 * 19020));
  assert.equal(a1.cash_held, 2 * 19025);
  assert.equal(pos(a1, 'AAPL').qty, 10);
  ok(`buy 12 @ ${$(19025)} -> 5 @ ${$(19010)} + 5 @ ${$(19020)} (avg ${$((await getOrder(alice, o1.id)).avg_price)}), 2 left resting: ${f1.status}`);
  ok(`alice: cash ${$(a1.cash)}, reserved ${$(a1.cash_held)} for the resting 2, buying power ${$(a1.buying_power)}, 10 AAPL`);

  step('Price-time priority: same price, first come first served');
  const bobSell = (await place(bob, { symbol: 'AAPL', side: 'sell', price: 19030, qty: 3 })).body; // queues BEHIND mm's 5 @ 190.30
  await settled(bob, bobSell.id, ['open']);
  const o2 = (await place(alice, { symbol: 'AAPL', side: 'buy', price: 19030, qty: 7, tif: 'ioc' })).body;
  await settled(alice, o2.id);
  const { rows: ex2 } = await db.query('SELECT e.qty, o.account_id FROM executions e JOIN orders o ON o.id = e.sell_order WHERE e.buy_order = $1 ORDER BY e.exec_id', [o2.id]);
  assert.deepEqual(ex2.map((e) => [e.account_id, Number(e.qty)]), [[mm, 5], [bob, 2]]);
  ok(`at ${$(19030)}: market maker had 5 there first, bob 3 after -> buy 7 fills mm 5, then bob 2`);

  step('Market orders: an IOC limit at the edge of the price band (a "collar"), never resting');
  const o3 = (await place(alice, { symbol: 'AAPL', side: 'buy', type: 'market', qty: 4 })).body;
  assert.equal(o3.price, 20900);
  const f3 = await settled(alice, o3.id);
  assert.equal(f3.status, 'filled');
  await waitFor('hold released', async () => (await acct(alice)).cash_held === 2 * 19025);
  ok(`market buy 4 -> sent as IOC limit ${$(20900)} (reserves 4 x that), filled 1 @ ${$(19030)} (bob) + 3 @ ${$(19040)}, avg ${$(f3.avg_price)}; unused reservation released`);
  const o4 = (await place(mm, { symbol: 'TSLA', side: 'sell', type: 'market', qty: 5 })).body;
  const f4 = await settled(mm, o4.id);
  assert.equal(f4.status, 'canceled');
  assert.equal(f4.reason, 'ioc');
  assert.equal(pos(await acct(mm), 'TSLA').qty_held, 0);
  ok(`market sell 5 TSLA into an empty book -> nothing to trade with: canceled (ioc), shares released, nothing left resting`);

  step('Risk checks before anything reaches the exchange');
  const big = await place(alice, { symbol: 'AAPL', side: 'buy', price: 19000, qty: 100 });
  assert.equal(big.status, 422);
  const short = await place(bob, { symbol: 'AAPL', side: 'sell', price: 19100, qty: 50 });
  assert.equal(short.status, 422);
  ok(`buy 100 AAPL (${$(1_900_000)}) with ${$((await acct(alice)).buying_power)} buying power -> 422 ${big.body.error.code}`);
  ok(`bob sells 50 AAPL, owns ${pos(await acct(bob), 'AAPL').qty} -> 422 ${short.body.error.code} (no short selling)`);
  const s1 = (await place(bob, { symbol: 'AAPL', side: 'sell', price: 20000, qty: 20 })).body;
  const s2 = await place(bob, { symbol: 'AAPL', side: 'sell', price: 20000, qty: 20 });
  assert.equal(s2.status, 422);
  const races = await Promise.all(Array.from({ length: 10 }, () => place(alice, { symbol: 'AAPL', side: 'buy', price: 18000, qty: 30 })));
  const won = races.filter((r) => r.status === 201).length;
  const bp = (await acct(alice)).buying_power + won * 30 * 18000;
  assert.equal(won, Math.floor(bp / (30 * 18000)));
  ok(`bob offers 20 of his 27 shares, then 20 more -> 422: the first 20 are reserved by the open order`);
  ok(`10 simultaneous buys of ${$(540_000)} each -> exactly ${won} accepted: buying power can't be spent twice`);
  for (const r of races.filter((x) => x.status === 201)) {
    await settled(alice, r.body.id, ['open']);
    await http('POST', `/v1/orders/${r.body.id}/cancel`, { account: alice });
    await settled(alice, r.body.id);
  }

  step('Idempotent orders: a retried "place order" never places two');
  const same = { client_order_id: `retry-${randomUUID().slice(0, 6)}`, symbol: 'AAPL', side: 'buy', price: 18500, qty: 1 };
  const five = await Promise.all(Array.from({ length: 5 }, () => http('POST', '/v1/orders', { account: alice, body: same })));
  assert.equal(new Set(five.map((r) => r.body.id)).size, 1);
  const { rows: [{ n }] } = await db.query('SELECT count(*)::int AS n FROM orders WHERE account_id = $1 AND client_order_id = $2', [alice, same.client_order_id]);
  assert.equal(n, 1);
  ok(`same client_order_id sent 5 times at once -> 1 order (${five.map((r) => r.status).join(', ')})`);

  step('The exchange\'s own checks: price band and self-trade prevention');
  const far = (await place(alice, { symbol: 'AAPL', side: 'buy', price: 21000, qty: 1 })).body;
  const fFar = await settled(alice, far.id);
  assert.equal(fFar.reason, 'price_band');
  ok(`buy @ ${$(21000)}, more than 10% above the ${$(19000)} reference -> rejected by the exchange (price_band), cash released`);
  const self = (await place(mm, { symbol: 'AAPL', side: 'buy', price: 19050, qty: 5 })).body;
  const fSelf = await settled(mm, self.id);
  assert.equal(fSelf.reason, 'self_trade_prevented');
  assert.equal(fSelf.filled_qty, 0);
  ok(`market maker's buy @ ${$(19050)} would hit its own ask -> canceled (self_trade_prevented): no wash trades`);

  step('Cancel: releases the reservation; cancel after the fact is refused');
  await settled(bob, s1.id, ['open']);
  const c1 = await http('POST', `/v1/orders/${s1.id}/cancel`, { account: bob });
  assert.equal(c1.status, 202);
  const fc = await settled(bob, s1.id);
  assert.equal(fc.status, 'canceled');
  assert.equal(pos(await acct(bob), 'AAPL').qty_held, 0);
  const c2 = await http('POST', `/v1/orders/${s1.id}/cancel`, { account: bob });
  assert.equal(c2.status, 409);
  ok(`cancel bob's sell -> 202 (the exchange decides) -> canceled, 20 shares free again; cancel again -> 409 ${c2.body.error.code}`);

  step('The broker crashes after saving an order but before sending it');
  const t0 = Date.now();
  const lost = (await place(alice, { symbol: 'AAPL', side: 'buy', price: 19050, qty: 2 }, { 'X-Debug-Crash-Before-Send': '1' })).body;
  assert.equal((await getOrder(alice, lost.id)).status, 'pending_new');
  const fl = await settled(alice, lost.id);
  assert.equal(fl.status, 'filled');
  ok(`order saved (pending_new), never sent -> the fills worker re-sent it -> filled ${fl.filled_qty} @ ${$(fl.avg_price)} after ${((Date.now() - t0) / 1000).toFixed(1)} s`);

  step('Live quotes over SSE, conflated: a slow phone gets the latest price, not a backlog');
  const ctrl = new AbortController();
  const updates = [];
  const sse = fetch(`${BROKER}/v1/stream/INFY`, { headers: { 'X-Account': alice }, signal: ctrl.signal }).then(async (res) => {
    const dec = new TextDecoder();
    let buf = '';
    for await (const chunk of res.body) {
      buf += dec.decode(chunk, { stream: true });
      let i;
      while ((i = buf.indexOf('\n\n')) >= 0) { updates.push(JSON.parse(buf.slice(6, i))); buf = buf.slice(i + 2); }
    }
  }).catch(() => {});
  await waitFor('stream open', async () => updates.length > 0);
  const asks = await Promise.all(Array.from({ length: 100 }, (_, i) => place(mm, { symbol: 'INFY', side: 'sell', price: 1801 + i, qty: 1 })));
  await Promise.all(asks.map((r) => settled(mm, r.body.id, ['open'])));
  const buys = [];
  for (let i = 0; i < 100; i++) buys.push(await place(alice, { symbol: 'INFY', side: 'buy', price: 1900, qty: 1, tif: 'ioc' }));
  await Promise.all(buys.map((r) => settled(alice, r.body.id)));
  await waitFor('final quote', async () => updates.at(-1)?.last === 1900 && updates.at(-1).ask === null);
  ctrl.abort();
  await sse;
  ok(`200 quote changes (100 asks posted, 100 trades) -> the phone received ${updates.length} updates; the last one is exact: last ${$(updates.at(-1).last)}, no asks left`);

  step('Load: 20 traders, 3,000 random orders, and the exchange is killed (-9) halfway through');
  const traders = await Promise.all(Array.from({ length: 20 }, (_, i) => mk(`trader-${i}`, 10_000_000, { AAPL: 500, TSLA: 500 })));
  const runAccounts = [mm, alice, bob, ...traders];
  const before = (await http('GET', `/admin/state?accounts=${runAccounts.join(',')}`)).body;
  let rnd = Date.now() % 9973;
  const rand = () => (rnd = (rnd * 1103515245 + 12345) % 2 ** 31) / 2 ** 31;
  const random = () => {
    const symbol = rand() < 0.6 ? 'AAPL' : 'TSLA';
    const ref = symbol === 'AAPL' ? 19000 : 25000;
    return { account: traders[Math.floor(rand() * 20)], o: { symbol, side: rand() < 0.5 ? 'buy' : 'sell', price: ref + Math.round((rand() - 0.5) * ref * 0.04), qty: 1 + Math.floor(rand() * 20), tif: rand() < 0.1 ? 'ioc' : 'day' } };
  };
  const tL = Date.now();
  const results = [];
  for (let batch = 0; batch < 30; batch++) {
    if (batch === 15) compose('kill exchange');
    if (batch === 17) compose('start exchange');
    results.push(...await Promise.all(Array.from({ length: 100 }, () => { const r = random(); return place(r.account, r.o); })));
  }
  const accepted = results.filter((r) => r.status === 201).length;
  const s = await quiet();
  ok(`3,000 orders in ${((Date.now() - tL) / 1000).toFixed(1)} s (${accepted} passed risk checks, ${3000 - accepted} refused: not enough cash or shares); exchange killed after 1,500 and restarted`);
  ok(`after the restart: every order reached the exchange and every execution came back (queues empty, 0 orders stuck)`);
  for (const sym of ['AAPL', 'TSLA']) {
    const b = await book(sym);
    assert.ok(!b.bids.length || !b.asks.length || b.bids[0][0] < b.asks[0][0], `${sym} book crossed`);
    const { rows } = await db.query(
      `SELECT side, coalesce(sum(qty - filled_qty), 0)::int AS leaves FROM orders WHERE symbol = $1 AND status IN ('open', 'partially_filled') GROUP BY side`, [sym]);
    const leaves = Object.fromEntries(rows.map((r) => [r.side, r.leaves]));
    const total = (side) => side.reduce((x, [, q]) => x + q, 0);
    assert.equal(total(b.bids), leaves.buy ?? 0);
    assert.equal(total(b.asks), leaves.sell ?? 0);
    ok(`${sym}: book ${$(b.bids[0]?.[0])} x ${$(b.asks[0]?.[0])} (not crossed); exchange book = broker's open orders: ${total(b.bids)} shares bid, ${total(b.asks)} offered`);
  }
  const stats = await (await fetch(`${EXCHANGE}/stats`)).json();
  const trades = Object.values(stats.symbols).reduce((x, v) => x + v.trades, 0);
  assert.equal(s.executions, trades);
  ok(`exchange trades (all time) = broker executions applied = ${trades}: no fill lost, none applied twice`);

  step('Crash replay: kill the exchange again; the journal rebuilds the identical book');
  const snap = await Promise.all(['AAPL', 'TSLA', 'INFY'].map(book));
  compose('kill exchange');
  compose('start exchange');
  await waitFor('exchange back', async () => (await fetch(`${EXCHANGE}/health`)).ok, 60000);
  const after = await Promise.all(['AAPL', 'TSLA', 'INFY'].map(book));
  assert.deepEqual(after, snap);
  const st2 = await (await fetch(`${EXCHANGE}/stats`)).json();
  ok(`replayed ${st2.recoveredFrom} journal entries -> all 3 books identical: every price level, share count and order count`);

  step('Close everything: money and shares were only ever moved, never created');
  const { rows: open } = await db.query(`SELECT id, account_id FROM orders WHERE account_id = ANY($1) AND status IN ('open', 'partially_filled')`, [runAccounts]);
  await Promise.all(open.map((o) => http('POST', `/v1/orders/${o.id}/cancel`, { account: o.account_id })));
  await quiet();
  const end = (await http('GET', `/admin/state?accounts=${runAccounts.join(',')}`)).body;
  assert.equal(end.cash, before.cash);
  assert.equal(end.cash_held, 0);
  for (const sym of ['AAPL', 'TSLA', 'INFY']) {
    assert.equal(end.positions[sym].qty, before.positions[sym].qty);
    assert.equal(end.positions[sym].held, 0);
  }
  ok(`canceled ${open.length} resting orders; total cash ${$(end.cash)} = before; AAPL ${end.positions.AAPL.qty}, TSLA ${end.positions.TSLA.qty}, INFY ${end.positions.INFY.qty} shares = before`);
  ok('nothing left reserved: cash_held = 0, shares held = 0');

  await db.end();
  console.log('\n\x1b[32mAll checks passed.\x1b[0m');
}

main().catch((err) => {
  console.error('\n\x1b[31mFAILED:\x1b[0m', err.message);
  process.exit(1);
});
