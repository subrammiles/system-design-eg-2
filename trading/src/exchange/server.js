// The exchange: one sequencer + matching engine for all symbols, fed by a stream of orders.
//
//   exch:in (stream) ──► sequence + JOURNAL (Postgres) ──► Book.submit / Book.cancel ──► exch:out (stream)
//                                                                                    └─► md:quote:{sym}, PUBLISH md:{sym}
//
// Order of operations for each input, and why:
//   1. journal it with the next sequence number   (durable: from here on, it WILL be processed)
//   2. apply it to the in-memory book              (pure, deterministic)
//   3. publish the resulting events, then record "published up to seq N"
//   4. XACK the input
// Crash anywhere? On restart, replay the whole journal into fresh books (same inputs -> same state),
// and re-publish the events of every input after the "published" watermark. Events carry
// deterministic ids (exec id E{seq}.{n}), so the broker can drop the ones it already has.
//
// HTTP (read-only): GET /health, /instruments, /book/:symbol, /stats
import express from 'express';
import { config, consume, createPg, createRedis, retry, STREAMS } from '../shared/clients.js';
import { BAND_PCT, INSTRUMENTS } from '../shared/instruments.js';
import { Book } from './book.js';

const pg = createPg(4);
const redis = createRedis();
const reader = createRedis(); // the blocking XREADGROUP gets its own connection
await retry('postgres', () => pg.query('SELECT 1 FROM journal LIMIT 1'));

const books = new Map(Object.entries(INSTRUMENTS).map(([s, i]) => [s, new Book(s, i.ref, { bandPct: BAND_PCT })]));
let seq = 0;
let ready = false;

function apply(n, body) {
  const book = books.get(body.symbol);
  const tag = (e) => ({ ...e, seq: n, symbol: body.symbol });
  if (!book) return [tag({ type: body.kind === 'cancel' ? 'cancel_rejected' : 'rejected', order_id: body.order_id, reason: 'unknown_symbol' })];
  const ev = body.kind === 'cancel' ? book.cancel(body.order_id, body.account) : book.submit(body, { seq: n });
  return ev.map(tag);
}

async function publish(n, events) {
  const m = redis.multi();
  for (const e of events) m.xadd(STREAMS.fromExchange, '*', 'data', JSON.stringify(e));
  for (const sym of new Set(events.map((e) => e.symbol))) {
    const book = books.get(sym);
    if (!book) continue;
    const q = { ...book.quote(), seq: n };
    m.hset(`md:quote:${sym}`, { bid: q.bid ?? '', ask: q.ask ?? '', last: q.last ?? '', seq: n });
    m.publish(`md:${sym}`, JSON.stringify(q));
  }
  m.set('exch:published', n);
  await m.exec();
}

// ---------------------------------------------------------------- recovery
const t0 = Date.now();
const watermark = Number(await redis.get('exch:published') ?? 0);
const { rows } = await pg.query('SELECT seq, body FROM journal ORDER BY seq');
let republished = 0;
for (const r of rows) {
  seq = Number(r.seq);
  const events = apply(seq, r.body);
  if (seq > watermark) { await publish(seq, events); republished += events.length; }
}
for (const [sym, book] of books) await redis.hset(`md:quote:${sym}`, { bid: book.quote().bid ?? '', ask: book.quote().ask ?? '', last: book.quote().last ?? '', seq });
console.log(`[exchange] replayed ${rows.length} journal entries in ${Date.now() - t0} ms (re-published ${republished} events after seq ${watermark})`);
ready = true;

// ---------------------------------------------------------------- the sequencer loop
consume(reader, STREAMS.toExchange, 'exchange', 'exchange-1', async (msgId, body) => {
  // An order id the engine has already seen is a re-send: ignoring it needs no journal entry.
  if (body.kind === 'new' && books.get(body.symbol)?.seen.has(body.order_id)) return;
  const n = seq + 1;
  const { rowCount } = await pg.query('INSERT INTO journal (seq, msg_id, body) VALUES ($1, $2, $3) ON CONFLICT (msg_id) DO NOTHING', [n, msgId, body]);
  if (!rowCount) return; // journaled before a crash: recovery already replayed and published it
  seq = n;
  await publish(n, apply(n, body));
}).catch((err) => { console.error('[exchange] sequencer died', err); process.exit(1); });

// ---------------------------------------------------------------- read-only HTTP
const app = express();
app.get('/health', (_req, res) => res.status(ready ? 200 : 503).json({ status: ready ? 'ok' : 'recovering' }));
app.get('/instruments', (_req, res) => res.json(Object.entries(INSTRUMENTS).map(([symbol, i]) => ({ symbol, ...i, band: { lo: books.get(symbol).lo, hi: books.get(symbol).hi } }))));
app.get('/book/:symbol', (req, res) => {
  const book = books.get(req.params.symbol);
  if (!book) return res.status(404).json({ error: 'unknown symbol' });
  res.json({ ...book.snapshot(Number(req.query.depth ?? 10) || 10), seq });
});
app.get('/stats', (_req, res) => res.json({
  seq, recoveredFrom: rows.length,
  symbols: Object.fromEntries([...books].map(([s, b]) => [s, { trades: b.trades, resting: b.index.size, ...b.quote() }])),
}));
app.listen(config.port, () => console.log('[exchange] listening'));
