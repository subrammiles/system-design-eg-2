// Gateway: the only thing clients talk to.
//   HTTP       sign-up (+ starting chips), wallet, matchmaking, buy-in (saga step 1), table views,
//              hand history + fairness verification, leaderboard, fraud flags, admin
//   /ws        a player's connection, PROXIED to the game server that owns the table. If that server dies
//              the gateway keeps the client's socket open, waits for another server to take the table
//              over, reconnects upstream and the client gets a full state restore - no reload needed.
//   /watch     spectators: fanned out here from Redis pub/sub, so 1000 watchers cost the game server nothing
import express from 'express';
import http from 'node:http';
import { createHash, randomBytes } from 'node:crypto';
import WebSocket, { WebSocketServer } from 'ws';
import { issueToken, verifyToken } from '../shared/auth.js';
import { commitment, shuffle } from '../shared/cards.js';
import { createPg, createRedis, retry, sleep, withTx } from '../shared/clients.js';
import { config } from '../shared/config.js';
import { transfer } from '../shared/ledger.js';

const pool = createPg(20);
await retry('postgres', () => pool.query('SELECT 1 FROM users LIMIT 1'));
const redis = createRedis();
const sub = createRedis('redis-sub');

const fail = (status, code, message) => Object.assign(new Error(message), { status, code });
const wrap = (fn) => (req, res) => fn(req, res).catch((e) => {
  const status = e.status ?? (e.code === 'INSUFFICIENT_FUNDS' ? 402 : 500);
  if (status === 500) console.error(e);
  res.status(status).json({ code: e.code ?? 'ERROR', error: e.message });
});
const userOf = (req) => verifyToken(req.headers.authorization?.replace(/^Bearer /, '') ?? req.query.token, config.authSecret);
const auth = (req) => { const u = userOf(req); if (!u) throw fail(401, 'UNAUTHENTICATED', 'sign in first'); return u; };
const clientIp = (req) => String(req.headers['x-forwarded-for'] ?? req.socket.remoteAddress).split(',')[0].trim();
const userRow = async (id) => (await pool.query('SELECT user_id, name, rating FROM users WHERE user_id = $1', [id])).rows[0];

// ---------------------------------------------------------------- routing: which game server owns a table?
const score = (table, server) => createHash('sha256').update(`${table}|${server}`).digest().readUInt32BE(0);
/** Servers whose heartbeat (refreshed every leaseMs/3) is fresh; one that missed a beat is treated as gone. */
async function liveServers() {
  const ids = await redis.smembers('servers');
  if (!ids.length) return [];
  const m = redis.multi();
  for (const i of ids) m.get(`alive:${i}`).pttl(`alive:${i}`);
  const r = (await m.exec()).map(([, v]) => v);
  return ids.map((id, i) => ({ id, url: r[2 * i], ttl: r[2 * i + 1] })).filter((s) => s.url && s.ttl > config.timing.leaseMs / 2);
}
/** The current owner if it is alive; otherwise rendezvous hashing over the live servers picks a new home. */
async function route(table) {
  const owner = await redis.get(`owner:${table}`);
  const live = await liveServers();
  if (owner) return live.find((s) => s.id === owner) ?? null; // owner still holds the lease but is dead: wait for it to expire
  if (!live.length) return null;
  return live.reduce((best, s) => (score(table, s.id) > score(table, best.id) ? s : best));
}
async function tableView(table) {
  for (let i = 0; i < 40; i++) {
    const s = await route(table);
    if (s) {
      const r = await fetch(`${s.url}/tables/${encodeURIComponent(table)}/view`).catch(() => null);
      if (r?.ok) return r.json();
    }
    await sleep(250);
  }
  throw fail(503, 'TABLE_UNAVAILABLE', 'no game server could host the table');
}

// ---------------------------------------------------------------- HTTP API
const app = express();
app.use(express.json());
app.get('/health', (_req, res) => res.json({ ok: true }));

app.post('/users', wrap(async (req, res) => {
  const name = String(req.body.name ?? '').trim();
  if (!/^[\w-]{2,24}$/.test(name)) throw fail(400, 'BAD_NAME', 'name: 2-24 letters, digits, - or _');
  const id = `u_${randomBytes(5).toString('hex')}`;
  await withTx(pool, async (c) => {
    await c.query('INSERT INTO users (user_id, name) VALUES ($1, $2)', [id, name]);
    await transfer(c, { from: 'house:cashier', to: `wallet:${id}`, amount: config.startingChips, kind: 'DEPOSIT', ref: `welcome:${id}` });
  });
  res.status(201).json({ user_id: id, name, token: issueToken(id, config.authSecret), chips: config.startingChips });
}));

app.get('/wallet', wrap(async (req, res) => {
  const u = auth(req);
  const bal = (await pool.query('SELECT balance FROM accounts WHERE account = $1', [`wallet:${u}`])).rows[0]?.balance ?? 0;
  const history = (await pool.query(`SELECT t.kind, e.amount, t.ref, t.created_at FROM ledger_entries e JOIN ledger_txns t USING (txn_id)
    WHERE e.account = $1 ORDER BY t.created_at`, [`wallet:${u}`])).rows;
  res.json({ balance: bal, history });
}));

// Matchmaking: a table at these stakes with a free (unclaimed) seat and players of similar rating, or a new table.
// Seats are CLAIMED atomically (Lua) so two players can't be sent to the last seat.
const CLAIM = `if redis.call('HEXISTS', KEYS[2], ARGV[1]) == 1 then return 1 end
if tonumber(redis.call('HGET', KEYS[1], 'claimed') or '0') >= tonumber(redis.call('HGET', KEYS[1], 'maxSeats') or '0') then return 0 end
redis.call('HINCRBY', KEYS[1], 'claimed', 1) redis.call('HSET', KEYS[2], ARGV[1], 1) return 1`;
const claim = (table, user) => redis.eval(CLAIM, 2, `tableinfo:${table}`, `claims:${table}`, user);

app.post('/play', wrap(async (req, res) => {
  const u = auth(req);
  const stakes = String(req.body.stakes ?? '5/10');
  const cfg = config.stakes[stakes];
  if (!cfg) throw fail(400, 'BAD_STAKES', `stakes: ${Object.keys(config.stakes).join(', ')}`);
  const club = String(req.body.club ?? 'public'); // private clubs get their own table pool
  const pool_ = `tables:${stakes}:${club}`;
  const me = await userRow(u);
  const ids = await redis.smembers(pool_);
  const infos = await Promise.all(ids.map(async (id) => ({ id, ...(await redis.hgetall(`tableinfo:${id}`)) })));
  // fullest suitable table first (start games quickly), within the rating window of the table's anchor rating
  const fits = infos.filter((t) => Math.abs(Number(t.rating) - me.rating) <= config.matchmaking.ratingWindow)
    .sort((a, b) => Number(b.claimed) - Number(a.claimed) || a.id.localeCompare(b.id));
  for (const t of fits) if (await claim(t.id, u)) return res.json({ table: t.id, stakes, created: false, rating: me.rating, tableRating: Number(t.rating) });
  const id = `T-${randomBytes(3).toString('hex').toUpperCase()}`;
  await redis.multi().hset(`tableinfo:${id}`, { stakes, maxSeats: cfg.maxSeats, claimed: 0, rating: me.rating, seated: 0 }).sadd(pool_, id).exec();
  await claim(id, u);
  return res.status(201).json({ table: id, stakes, created: true, rating: me.rating, tableRating: me.rating });
}));

/** Buy-in saga, step 1: wallet -> table escrow, recorded as PENDING. The game server seats the player (step 2) or refunds. */
app.post('/tables/:id/buyin', wrap(async (req, res) => {
  const u = auth(req); const table = req.params.id;
  const amount = Number(req.body.amount);
  if (!(await redis.exists(`tableinfo:${table}`))) throw fail(404, 'NO_TABLE', 'no such table');
  if (!(await claim(table, u))) throw fail(409, 'TABLE_FULL', 'table is full');
  const key = String(req.body.request_id ?? randomBytes(8).toString('hex'));
  const out = await withTx(pool, async (c) => {
    const t = await transfer(c, { from: `wallet:${u}`, to: `escrow:${table}`, amount, kind: 'BUYIN', ref: `buyin:${u}:${key}` });
    if (!t.duplicate) await c.query(`INSERT INTO buyins (txn_id, user_id, table_id, amount, status) VALUES ($1, $2, $3, $4, 'PENDING')`, [t.txn_id, u, table, amount]);
    return t;
  });
  res.status(201).json({ txn_id: out.txn_id, amount, table, duplicate: out.duplicate });
}));

app.get('/tables/:id', wrap(async (req, res) => res.json(await tableView(req.params.id))));

// ---- hand history and provable fairness
const dealtFrom = (s) => {
  // recompute the deck from the revealed seeds and deal it exactly like the engine does
  const deck = shuffle(s.serverSeed, s.clientSeeds, s.handNo);
  const order = Array.from({ length: s.maxSeats }, (_, i) => (s.button + 1 + i) % s.maxSeats).filter((x) => s.seatsIn.includes(x));
  const holes = {}; let pos = 0;
  for (let r = 0; r < 2; r++) for (const x of order) (holes[x] ??= []).push(deck[pos++]);
  const board = [];
  for (const n of [3, 1, 1]) { pos++; for (let i = 0; i < n; i++) board.push(deck[pos++]); }
  return { holes, board };
};
app.get('/hands/:table/:no', wrap(async (req, res) => {
  const u = userOf(req);
  const row = (await pool.query('SELECT summary FROM hands WHERE table_id = $1 AND hand_no = $2', [req.params.table, Number(req.params.no)])).rows[0];
  if (!row) throw fail(404, 'NO_HAND', 'not archived (yet)');
  const s = row.summary;
  // history shows the cards that were shown at showdown plus your own; never anybody's mucked cards
  const shown = new Set(Object.keys(s.hands).map(Number));
  const mine = s.players.find((p) => p.user === u)?.seat;
  const holes = Object.fromEntries(Object.entries(s.holes).filter(([x]) => shown.has(Number(x)) || Number(x) === mine));
  res.json({ ...s, holes, players: s.players.map(({ ip, ...p }) => p) });
}));
app.get('/hands/:table/:no/verify', wrap(async (req, res) => {
  const row = (await pool.query('SELECT summary FROM hands WHERE table_id = $1 AND hand_no = $2', [req.params.table, Number(req.params.no)])).rows[0];
  if (!row) throw fail(404, 'NO_HAND', 'not archived (yet)');
  const s = row.summary;
  const d = dealtFrom(s);
  const commitmentOk = commitment(s.serverSeed) === s.commitment;
  const boardOk = s.board.every((c, i) => d.board[i] === c);
  const holesOk = Object.entries(s.holes).every(([x, cards]) => cards.join() === d.holes[x].join());
  res.json({ table: s.table, handNo: s.handNo, commitment: s.commitment, serverSeed: s.serverSeed, clientSeeds: s.clientSeeds, commitmentOk, boardOk, holesOk, fair: commitmentOk && boardOk && holesOk });
}));

app.get('/leaderboard', wrap(async (req, res) => {
  const top = await redis.zrevrange('lb:net', 0, Number(req.query.limit ?? 10) - 1, 'WITHSCORES');
  const ids = top.filter((_, i) => i % 2 === 0);
  const names = ids.length ? Object.fromEntries((await pool.query('SELECT user_id, name, rating FROM users WHERE user_id = ANY($1)', [ids])).rows.map((r) => [r.user_id, r])) : {};
  res.json(ids.map((id, i) => ({ name: names[id]?.name, rating: names[id]?.rating, net: Number(top[i * 2 + 1]) })));
}));
app.get('/fraud', wrap(async (_req, res) => {
  const rows = (await pool.query('SELECT f.kind, f.table_id, f.detail, array(SELECT name FROM users WHERE user_id = ANY(f.users) ORDER BY name) AS names FROM fraud_flags f ORDER BY id')).rows;
  res.json(rows);
}));
app.get('/admin/ledger', wrap(async (_req, res) => {
  const { rows } = await pool.query('SELECT account, balance FROM accounts ORDER BY account');
  res.json({ total: rows.reduce((a, r) => a + Number(r.balance), 0), accounts: rows });
}));
app.get('/me', wrap(async (req, res) => {
  const u = auth(req);
  const [row, net, bal] = await Promise.all([userRow(u), redis.zscore('lb:net', u), pool.query('SELECT balance FROM accounts WHERE account = $1', [`wallet:${u}`])]);
  res.json({ ...row, net: Number(net ?? 0), wallet: bal.rows[0]?.balance ?? 0 });
}));
app.get('/admin/servers', wrap(async (_req, res) => {
  const live = await liveServers();
  res.json(await Promise.all(live.map(async (s) => ({ ...s, ...(await fetch(`${s.url}/stats`).then((r) => r.json()).catch(() => ({}))) }))));
}));

const server = http.createServer(app);

// ---------------------------------------------------------------- player WebSocket proxy
const players = new WebSocketServer({ noServer: true });
players.on('connection', async (client, req, user, table) => {
  const me = await userRow(user);
  const ip = clientIp(req);
  let up = null; let closed = false; let attempts = 0; const pending = [];
  const later = () => {
    if (closed) return;
    if (++attempts > 80) { client.close(1011, 'table unavailable'); return; }
    setTimeout(connect, 250);
  };
  async function connect() {
    if (closed) return;
    const s = await route(table).catch(() => null);
    if (!s) { later(); return; }
    const q = new URLSearchParams({ table, user, name: me.name, ip });
    const ws = new WebSocket(`${s.url.replace(/^http/, 'ws')}/ws?${q}`, { headers: { 'x-internal': config.internalSecret }, handshakeTimeout: 1000 });
    up = ws;
    // heartbeat: a server that dies without closing its sockets (crash, network partition) sends no FIN/RST;
    // without pings the proxy would sit on a dead connection until TCP gives up, minutes later
    let alive = true;
    const beat = setInterval(() => { if (!alive) { ws.terminate(); return; } alive = false; ws.ping(); }, 1000);
    ws.on('pong', () => { alive = true; });
    ws.on('open', () => { attempts = 0; while (pending.length) ws.send(pending.shift()); });
    ws.on('message', (d) => { if (client.readyState === WebSocket.OPEN) client.send(d.toString()); });
    ws.on('error', () => {});
    ws.on('close', (code) => {
      clearInterval(beat);
      if (up === ws) up = null;
      if (closed) return;
      if (code === 4001) { client.close(1011, 'rejected'); return; }
      later(); // 4300 not the owner / 4100 table moved / 1006 server died: find the table's new home, transparently
    });
  }
  client.on('message', (m) => { const s = m.toString(); if (up?.readyState === WebSocket.OPEN) up.send(s); else pending.push(s); });
  client.on('close', () => { closed = true; up?.close(); });
  connect();
});

// ---------------------------------------------------------------- spectators: one Redis subscription, local fan-out
const watchers = new Map(); // table -> Set<ws>
sub.on('pmessage', (_p, channel, msg) => { for (const ws of watchers.get(channel.slice(5)) ?? []) ws.send(msg); });
await sub.psubscribe('spec:*');
const spectators = new WebSocketServer({ noServer: true });
spectators.on('connection', async (ws, _req, table) => {
  (watchers.get(table) ?? watchers.set(table, new Set()).get(table)).add(ws);
  ws.on('close', () => watchers.get(table)?.delete(ws));
  try { const v = await tableView(table); ws.send(JSON.stringify({ type: 'state', events: [], view: v.view })); } catch { /* updates still flow */ }
});
app.get('/admin/watchers', (_req, res) => res.json(Object.fromEntries([...watchers].map(([t, s]) => [t, s.size]))));

server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url, 'http://x');
  const table = url.searchParams.get('table');
  if (url.pathname === '/watch' && table) return spectators.handleUpgrade(req, socket, head, (ws) => spectators.emit('connection', ws, req, table));
  const user = verifyToken(url.searchParams.get('token'), config.authSecret);
  if (url.pathname !== '/ws' || !user || !table) { socket.destroy(); return undefined; }
  return players.handleUpgrade(req, socket, head, (ws) => players.emit('connection', ws, req, user, table));
});
server.listen(config.port, () => console.log(`gateway :${config.port}`));
