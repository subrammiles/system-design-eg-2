// The broker's API: what the trading app on your phone talks to (Robinhood, Zerodha Kite).
//
//   POST /v1/orders                 { client_order_id, symbol, side, type: limit|market, qty, price?, tif? }
//   POST /v1/orders/:id/cancel      GET /v1/orders/:id      GET /v1/orders?status=open
//   GET  /v1/account                cash, buying power, positions
//   GET  /v1/quotes/:symbol         GET /v1/book/:symbol (depth from the exchange)
//   GET  /v1/stream/:symbol         Server-Sent Events: live quotes, conflated
// The customer is the X-Account header (a session token in a real app).
// Operator: POST /admin/accounts { name, cash, positions }   GET /admin/state (invariants + queue lag)
//
// Placing an order = risk check + reserve, in ONE database transaction, then send to the exchange:
//   buy:  cash_held += price * qty   only if cash - cash_held >= that   (buying power)
//   sell: qty_held  += qty           only if qty - qty_held >= qty       (no short selling)
// Fills and cancels come back asynchronously (see fills.js) and release / settle the reservation.
import { randomUUID } from 'node:crypto';
import express from 'express';
import { config, createPg, createRedis, retry, STREAMS } from '../shared/clients.js';
import { holdFor, INSTRUMENTS, marketPrice } from '../shared/instruments.js';
import { newOrderMsg, orderJson, sendToExchange } from '../shared/orders.js';

const EXCHANGE_URL = process.env.EXCHANGE_URL ?? 'http://localhost:8391';
const pg = createPg();
const redis = createRedis();
const sub = createRedis(); // ONE subscriber connection per broker process, fanned out to all SSE clients
await retry('postgres', () => pg.query('SELECT 1 FROM orders LIMIT 1'));

const app = express();
app.use(express.json());
const wrap = (fn) => (req, res, next) => fn(req, res, next).catch(next);
const fail = (res, status, code, message) => res.status(status).json({ error: { code, message } });
const TERMINAL = ['filled', 'canceled', 'rejected'];

app.get('/health', (_req, res) => res.json({ status: 'ok' }));

app.use('/v1', wrap(async (req, res, next) => {
  const { rows: [a] } = await pg.query('SELECT id FROM accounts WHERE id = $1', [req.get('X-Account') ?? '']);
  if (!a) return fail(res, 401, 'unauthenticated', 'unknown account');
  req.account = a.id;
  next();
}));

// ---------------------------------------------------------------- orders
app.post('/v1/orders', wrap(async (req, res) => {
  const { client_order_id: coid, symbol, side, type = 'limit', qty } = req.body ?? {};
  if (typeof coid !== 'string' || !coid) return fail(res, 400, 'invalid', 'client_order_id is required (it makes retries safe)');
  if (!INSTRUMENTS[symbol]) return fail(res, 400, 'invalid', `unknown symbol ${symbol}`);
  if (!['buy', 'sell'].includes(side)) return fail(res, 400, 'invalid', 'side must be buy or sell');
  if (!Number.isSafeInteger(qty) || qty < 1) return fail(res, 400, 'invalid', 'qty must be a positive integer');
  if (!['limit', 'market'].includes(type)) return fail(res, 400, 'invalid', 'type must be limit or market');
  const price = type === 'market' ? marketPrice(symbol, side) : req.body.price;
  const tif = type === 'market' ? 'ioc' : (req.body.tif ?? 'day');
  if (!Number.isSafeInteger(price) || price < 1) return fail(res, 400, 'invalid', 'price (in cents) must be a positive integer');
  if (!['day', 'ioc'].includes(tif)) return fail(res, 400, 'invalid', 'tif must be day or ioc');

  const client = await pg.connect();
  let order;
  try {
    await client.query('BEGIN');
    // Idempotency: the client's own order id is UNIQUE per account. A retry finds the first order.
    const { rows: [inserted] } = await client.query(
      `INSERT INTO orders (id, account_id, client_order_id, symbol, side, type, tif, price, qty)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) ON CONFLICT (account_id, client_order_id) DO NOTHING RETURNING *`,
      [`ord_${randomUUID().slice(0, 13)}`, req.account, coid, symbol, side, type, tif, price, qty]);
    if (!inserted) {
      await client.query('ROLLBACK');
      const { rows: [existing] } = await pg.query('SELECT * FROM orders WHERE account_id = $1 AND client_order_id = $2', [req.account, coid]);
      return res.status(200).set('Idempotent-Replayed', 'true').json(orderJson(existing));
    }
    // Risk check and reservation: a conditional UPDATE, so two concurrent orders can't both spend the same dollars.
    const hold = holdFor({ side, price, qty });
    const ok = side === 'buy'
      ? (await client.query('UPDATE accounts SET cash_held = cash_held + $2 WHERE id = $1 AND cash - cash_held >= $2', [req.account, hold.cash])).rowCount
      : (await client.query('UPDATE positions SET qty_held = qty_held + $3 WHERE account_id = $1 AND symbol = $2 AND qty - qty_held >= $3', [req.account, symbol, hold.shares])).rowCount;
    if (!ok) {
      await client.query('ROLLBACK');
      return side === 'buy'
        ? fail(res, 422, 'insufficient_buying_power', `this order needs $${(hold.cash / 100).toFixed(2)} of buying power`)
        : fail(res, 422, 'insufficient_shares', `you can sell at most the ${symbol} shares you own and haven't already offered (no short selling)`);
    }
    await client.query('COMMIT');
    order = inserted;
  } catch (err) { await client.query('ROLLBACK').catch(() => {}); throw err; } finally { client.release(); }

  // Committed, then sent. If we crash in between, sent_at stays NULL and the fills worker re-sends it;
  // the exchange ignores an order id it has already seen (crash after XADD, before sent_at).
  // sent_at records that the order is in the stream (Redis, AOF): only never-sent orders are re-sent.
  if (!(config.debugHooks && req.get('X-Debug-Crash-Before-Send'))) {
    await sendToExchange(redis, newOrderMsg(order));
    await pg.query('UPDATE orders SET sent_at = now() WHERE id = $1', [order.id]);
  }
  res.status(201).json(orderJson(order));
}));

app.post('/v1/orders/:id/cancel', wrap(async (req, res) => {
  const { rows: [o] } = await pg.query('SELECT * FROM orders WHERE id = $1 AND account_id = $2', [req.params.id, req.account]);
  if (!o) return fail(res, 404, 'not_found', 'no such order');
  if (TERMINAL.includes(o.status)) return fail(res, 409, 'not_open', `order is already ${o.status}`);
  // The exchange decides: the order may fill before the cancel gets there. The answer comes back as an event.
  await sendToExchange(redis, { kind: 'cancel', order_id: o.id, account: o.account_id, symbol: o.symbol });
  res.status(202).json({ ...orderJson(o), cancel_requested: true });
}));

app.get('/v1/orders/:id', wrap(async (req, res) => {
  const { rows: [o] } = await pg.query('SELECT * FROM orders WHERE id = $1 AND account_id = $2', [req.params.id, req.account]);
  if (!o) return fail(res, 404, 'not_found', 'no such order');
  res.json(orderJson(o));
}));

app.get('/v1/orders', wrap(async (req, res) => {
  const open = req.query.status === 'open';
  const { rows } = await pg.query(
    `SELECT * FROM orders WHERE account_id = $1 AND (NOT $2 OR status IN ('pending_new', 'open', 'partially_filled')) ORDER BY created_at DESC LIMIT 500`,
    [req.account, open]);
  res.json({ data: rows.map(orderJson) });
}));

// ---------------------------------------------------------------- portfolio + market data
app.get('/v1/account', wrap(async (req, res) => {
  const { rows: [a] } = await pg.query('SELECT * FROM accounts WHERE id = $1', [req.account]);
  const { rows: pos } = await pg.query('SELECT * FROM positions WHERE account_id = $1 AND qty > 0 ORDER BY symbol', [req.account]);
  const quotes = await Promise.all(pos.map((p) => redis.hget(`md:quote:${p.symbol}`, 'last')));
  res.json({
    id: a.id, name: a.name, cash: Number(a.cash), cash_held: Number(a.cash_held), buying_power: Number(a.cash) - Number(a.cash_held),
    positions: pos.map((p, i) => {
      const last = Number(quotes[i]) || INSTRUMENTS[p.symbol].ref;
      return { symbol: p.symbol, qty: Number(p.qty), qty_held: Number(p.qty_held), last, market_value: last * Number(p.qty) };
    }),
  });
}));

app.get('/v1/quotes/:symbol', wrap(async (req, res) => {
  const q = await redis.hgetall(`md:quote:${req.params.symbol}`);
  if (!q.seq) return fail(res, 404, 'not_found', 'unknown symbol');
  const n = (v) => (v === '' ? null : Number(v));
  res.json({ symbol: req.params.symbol, bid: n(q.bid), ask: n(q.ask), last: n(q.last), seq: Number(q.seq) });
}));

app.get('/v1/book/:symbol', wrap(async (req, res) => {
  const r = await fetch(`${EXCHANGE_URL}/book/${encodeURIComponent(req.params.symbol)}?depth=${Number(req.query.depth ?? 10)}`);
  res.status(r.status).json(await r.json());
}));

// Live quotes. Thousands of phones watch the same symbol, so: one Redis subscription per symbol per
// broker process, fanned out in memory. And CONFLATION: a client gets at most one update per
// interval, always the latest. A slow phone on 3G never builds a backlog of stale prices.
const CONFLATE_MS = Number(process.env.CONFLATE_MS ?? 100);
const watchers = new Map(); // symbol -> Set of { res, latest, dirty }
sub.on('message', (channel, msg) => {
  for (const w of watchers.get(channel.slice(3)) ?? []) { w.latest = msg; w.dirty = true; }
});
setInterval(() => {
  for (const set of watchers.values()) for (const w of set) if (w.dirty) { w.dirty = false; w.res.write(`data: ${w.latest}\n\n`); }
}, CONFLATE_MS).unref();

app.get('/v1/stream/:symbol', wrap(async (req, res) => {
  const sym = req.params.symbol;
  if (!INSTRUMENTS[sym]) return fail(res, 404, 'not_found', 'unknown symbol');
  res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache', connection: 'keep-alive' });
  const q = await redis.hgetall(`md:quote:${sym}`);
  res.write(`data: ${JSON.stringify({ symbol: sym, bid: q.bid ? Number(q.bid) : null, ask: q.ask ? Number(q.ask) : null, last: q.last ? Number(q.last) : null, seq: Number(q.seq ?? 0) })}\n\n`);
  if (!watchers.has(sym)) { watchers.set(sym, new Set()); await sub.subscribe(`md:${sym}`); }
  const w = { res, latest: null, dirty: false };
  watchers.get(sym).add(w);
  res.on('close', () => watchers.get(sym)?.delete(w));
}));

// ---------------------------------------------------------------- operator
app.post('/admin/accounts', wrap(async (req, res) => {
  const { name = 'trader', cash = 0, positions = {} } = req.body ?? {};
  const id = `acc_${randomUUID().slice(0, 8)}`;
  const client = await pg.connect();
  try {
    await client.query('BEGIN');
    await client.query('INSERT INTO accounts (id, name, cash) VALUES ($1, $2, $3)', [id, name, cash]);
    for (const [symbol, qty] of Object.entries(positions)) await client.query('INSERT INTO positions (account_id, symbol, qty) VALUES ($1, $2, $3)', [id, symbol, qty]);
    await client.query('COMMIT');
  } catch (err) { await client.query('ROLLBACK'); throw err; } finally { client.release(); }
  res.status(201).json({ id });
}));

// Totals for a set of accounts (or all), plus how far behind the pipelines are.
app.get('/admin/state', wrap(async (req, res) => {
  const ids = req.query.accounts ? String(req.query.accounts).split(',') : null;
  const { rows: [c] } = await pg.query('SELECT coalesce(sum(cash), 0)::bigint AS cash, coalesce(sum(cash_held), 0)::bigint AS held FROM accounts WHERE $1::text[] IS NULL OR id = ANY($1)', [ids]);
  const { rows: pos } = await pg.query('SELECT symbol, sum(qty)::bigint AS qty, sum(qty_held)::bigint AS held FROM positions WHERE $1::text[] IS NULL OR account_id = ANY($1) GROUP BY symbol ORDER BY symbol', [ids]);
  const { rows: st } = await pg.query(`SELECT status, count(*)::int AS n FROM orders WHERE $1::text[] IS NULL OR account_id = ANY($1) GROUP BY status`, [ids]);
  const { rows: [ex] } = await pg.query('SELECT count(*)::int AS n FROM executions');
  const lag = async (stream, group) => {
    const groups = await redis.xinfo('GROUPS', stream).catch(() => []);
    const g = groups.map((x) => Object.fromEntries(x.reduce((a, v, i, arr) => (i % 2 ? a : [...a, [v, arr[i + 1]]]), []))).find((x) => x.name === group);
    return g ? { pending: Number(g.pending), lag: Number(g.lag ?? 0) } : null;
  };
  res.json({
    cash: Number(c.cash), cash_held: Number(c.held),
    positions: Object.fromEntries(pos.map((p) => [p.symbol, { qty: Number(p.qty), held: Number(p.held) }])),
    orders: Object.fromEntries(st.map((s) => [s.status, s.n])),
    executions: ex.n,
    pipeline: { toExchange: await lag(STREAMS.toExchange, 'exchange'), fromExchange: await lag(STREAMS.fromExchange, 'broker') },
  });
}));

app.use((err, _req, res, _next) => {
  console.error('[broker]', err);
  res.status(500).json({ error: { code: 'internal', message: err.message } });
});

app.listen(config.port, () => console.log('[broker] listening'));
