// Game server: hosts many tables, each a single-threaded ACTOR (mailbox) around the deterministic engine.
//   ownership  a table lives on ONE server: a Redis lease owner:{table} (renewed every second). A crashed
//              server's leases expire and another server takes the table over.
//   fast path  state in memory; every accepted command's events are appended to ev:{table} (a Redis
//              stream) BEFORE anyone sees them - fenced: the append fails if we no longer own the lease
//   recovery   snapshot (every N events) + the events after it, replayed through the same engine
//   slow path  finished hands -> `hands` stream -> archiver -> PostgreSQL
// Clients never connect here directly: the gateway proxies their WebSocket to the owning server.
import express from 'express';
import http from 'node:http';
import { randomBytes } from 'node:crypto';
import { WebSocketServer } from 'ws';
import { createPg, createRedis, retry, withTx } from '../shared/clients.js';
import { config } from '../shared/config.js';
import { GameError, apply, decide, initTable, pot, seatOf, view } from '../shared/engine.js';
import { transfer } from '../shared/ledger.js';
import { Mailbox } from '../shared/mailbox.js';

const ME = config.server.id;
const T = config.timing;
const pool = createPg(10);
await retry('postgres', () => pool.query('SELECT 1 FROM buyins LIMIT 1'));
const redis = createRedis();
const actors = new Map();

// append events only while we still hold the lease (fencing against a "zombie" owner)
const APPEND = `if redis.call('GET', KEYS[1]) ~= ARGV[1] then return redis.error_reply('NOT_OWNER') end
local ids = {}
for i = 2, #ARGV do ids[#ids + 1] = redis.call('XADD', KEYS[2], '*', 'e', ARGV[i]) end
return ids`;
// a seat claim (matchmaking) is released once: by the departure, or by the buy-in refund
const RELEASE = `if redis.call('HDEL', KEYS[2], ARGV[1]) == 1 then redis.call('HINCRBY', KEYS[1], 'claimed', -1) end return 1`;
const release = (table, user) => redis.eval(RELEASE, 2, `tableinfo:${table}`, `claims:${table}`, user);
const RENEW = `if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('PEXPIRE', KEYS[1], ARGV[2]) end return 0`;

const strip = (e) => { // what clients may see of an event
  if (e.type === 'HAND_STARTED') { const { serverSeed, ...rest } = e; return rest; } // the seed is revealed only at the end
  if (e.type === 'SEATED') { const { ip, clientSeed, ...rest } = e; return rest; }
  return e;
};
const mask = (text) => config.chat.banned.reduce((t, w) => t.replace(new RegExp(`\\b${w}\\b`, 'gi'), '*'.repeat(w.length)), text);

/** Who is in the current hand and with how many chips they started it. */
const rosterOf = (st) => ({ handNo: st.hand.no, players: st.hand.seatsIn.map((s) => {
  const x = st.seats[s];
  return { seat: s, user: x?.user ?? null, name: x?.name ?? '?', ip: x?.ip ?? null, start: (x?.stack ?? 0) + (st.hand.committed[s] ?? 0) };
}) });

class TableActor {
  constructor(id, state, lastId) {
    Object.assign(this, { id, state, lastId, mailbox: new Mailbox(), sockets: new Map(), timers: {}, grace: new Map(), sinceSnapshot: 0, mutes: new Map(), chatTimes: new Map() });
  }
  post(fn) { return this.mailbox.post(fn); }

  // ------------------------------------------------------------ the core: command -> events -> persist -> apply -> broadcast
  async command(cmd) {
    const events = decide(this.state, cmd, { serverSeed: randomBytes(32).toString('hex') });
    if (!events.length) return [];
    const ids = await redis.eval(APPEND, 2, `owner:${this.id}`, `ev:${this.id}`, ME, ...events.map((e) => JSON.stringify(e)));
    this.lastId = ids.at(-1);
    const steps = [];
    for (const e of events) { const prev = this.state; this.state = apply(prev, e); steps.push([e, prev, this.state]); }
    this.sinceSnapshot += events.length;
    if (this.sinceSnapshot >= config.snapshotEvery) {
      await redis.set(`snap:${this.id}`, JSON.stringify({ state: this.state, lastId: this.lastId }));
      this.sinceSnapshot = 0;
    }
    for (const [e, prev, next] of steps) await this.after(e, prev, next);
    await redis.hset(`tableinfo:${this.id}`, 'seated', this.state.seats.filter(Boolean).length);
    this.broadcast(events);
    this.schedule();
    return events;
  }

  /** Side effects of an event, run after it is durable. `prev` = the state just before it. */
  async after(e, prev, next) {
    if (e.type === 'HAND_STARTED') this.roster = rosterOf(next);
    if (e.type === 'HAND_ENDED') await this.archive(e, prev);
    if (e.type === 'LEFT') {
      // cash out: escrow -> wallet; the stream id of the event makes it idempotent
      if (e.stack > 0) await withTx(pool, (c) => transfer(c, { from: `escrow:${this.id}`, to: `wallet:${e.user}`, amount: e.stack, kind: 'CASHOUT', ref: `cashout:${this.id}:${this.lastId}:${e.user}` }));
      await release(this.id, e.user);
    }
  }

  /** Slow path: a summary of the finished hand -> `hands` stream (archiver -> PostgreSQL). */
  async archive(e, prev) {
    const h = prev.hand;
    const roster = this.roster?.handNo === h.no ? this.roster.players : rosterOf(prev).players;
    const won = (s) => e.pots.reduce((a, p) => a + (p.payouts[s] ?? 0), 0);
    const players = roster.map((p) => ({ ...p, committed: h.committed[p.seat] ?? 0, end: p.start - (h.committed[p.seat] ?? 0) + won(p.seat), folded: h.folded.includes(p.seat) }));
    const summary = { table: this.id, handNo: h.no, button: h.button, seatsIn: h.seatsIn, maxSeats: prev.cfg.maxSeats, bb: prev.cfg.bb, board: h.board, holes: h.holes, showdown: e.showdown,
      pots: e.pots, hands: e.hands, players, serverSeed: e.serverSeed, commitment: h.commitment, clientSeeds: h.clientSeeds };
    await redis.xadd('hands', '*', 'h', JSON.stringify(summary));
  }

  broadcast(events) {
    const pub = events.map(strip);
    for (const [user, set] of this.sockets) {
      const msg = JSON.stringify({ type: 'state', events: pub, view: view(this.state, user) });
      for (const ws of set) ws.send(msg);
    }
    // spectators are served by the gateway from pub/sub: they cost this server one publish, however many there are
    redis.publish(`spec:${this.id}`, JSON.stringify({ type: 'state', events: pub, view: view(this.state) })).catch(() => {});
  }

  // ------------------------------------------------------------ timers (they only ever POST commands to the mailbox)
  schedule() {
    clearTimeout(this.timers.turn);
    const h = this.state.hand;
    if (h && h.toAct !== null) {
      const seat = this.state.seats[h.toAct];
      const away = seat.sittingOut; // sat out (disconnected past the grace period): act for them at once
      const { turnSeq } = h; const s = h.toAct;
      this.timers.turn = setTimeout(() => this.post(() => this.command({ type: 'TIMEOUT', seat: s, turnSeq })).catch((err) => console.error('[timeout]', err.message)), away ? 200 : T.turnMs);
    }
    if (!h && !this.timers.next) {
      this.timers.next = setTimeout(() => { this.timers.next = null; this.post(() => this.command({ type: 'START' })).catch((err) => console.error('[start]', err.message)); }, T.nextHandMs);
    }
  }
  stop() { clearTimeout(this.timers.turn); clearTimeout(this.timers.next); for (const g of this.grace.values()) clearTimeout(g); for (const set of this.sockets.values()) for (const ws of set) ws.close(4100, 'table moved'); }

  // ------------------------------------------------------------ connections
  connect(user, name, ip, ws) {
    return this.post(async () => {
      (this.sockets.get(user) ?? this.sockets.set(user, new Set()).get(user)).add(ws);
      clearTimeout(this.grace.get(user)); this.grace.delete(user);
      const s = seatOf(this.state, user);
      if (s >= 0 && this.state.seats[s].sittingOut && this.state.seats[s].stack > 0) await this.command({ type: 'SIT_IN', user });
      // reconnect = full state restoration: your seat, your cards, the pot, whose turn it is
      ws.send(JSON.stringify({ type: 'state', events: [], view: view(this.state, user), restored: s >= 0 }));
    });
  }
  disconnect(user, ws) {
    return this.post(async () => {
      const set = this.sockets.get(user); set?.delete(ws);
      if (set?.size) return;
      this.sockets.delete(user);
      if (seatOf(this.state, user) < 0) return;
      this.grace.set(user, setTimeout(() => this.post(() => this.command({ type: 'SIT_OUT', user })).catch(() => {}), T.graceMs));
    });
  }

  // ------------------------------------------------------------ messages from a player
  async handle(user, name, ip, m) {
    switch (m.type) {
      case 'act': return this.post(() => this.command({ type: 'ACT', user, action: m.action, amount: m.amount, turnSeq: m.turnSeq }));
      case 'sit': return this.post(() => this.sit(user, name, ip, m));
      case 'leave': return this.post(() => this.command({ type: 'LEAVE', user }));
      case 'chat': return this.post(async () => {
        const now = Date.now();
        const times = (this.chatTimes.get(user) ?? []).filter((t) => now - t < config.chat.windowMs);
        if (times.length >= config.chat.perWindow) throw new GameError('SLOW_DOWN', 'you are sending messages too fast');
        times.push(now); this.chatTimes.set(user, times);
        const msg = JSON.stringify({ type: 'chat', from: name, text: mask(String(m.text ?? '').slice(0, 300)) });
        for (const [u, set] of this.sockets) if (!this.mutes.get(u)?.has(name)) for (const ws of set) ws.send(msg);
        redis.publish(`spec:${this.id}`, msg).catch(() => {});
        return [];
      });
      case 'mute': return this.post(async () => { (this.mutes.get(user) ?? this.mutes.set(user, new Set()).get(user)).add(m.name); return []; });
      default: throw new GameError('BAD_MESSAGE', `unknown message ${m.type}`);
    }
  }

  /** Buy-in saga, step 2: the chips are already in escrow (gateway); take the seat, or refund. */
  async sit(user, name, ip, m) {
    const out = await withTx(pool, async (c) => {
      const b = (await c.query('SELECT * FROM buyins WHERE txn_id = $1 AND user_id = $2 AND table_id = $3 FOR UPDATE', [m.txn_id, user, this.id])).rows[0];
      if (!b || b.status !== 'PENDING') throw new GameError('BAD_BUYIN', 'no pending buy-in for this table');
      try {
        const ev = await this.command({ type: 'SIT', user, name, ip, seat: m.seat, stack: Number(b.amount), clientSeed: String(m.client_seed ?? randomBytes(8).toString('hex')), txn: b.txn_id });
        await c.query(`UPDATE buyins SET status = 'SEATED' WHERE txn_id = $1`, [b.txn_id]);
        return { ev };
      } catch (e) {
        if (!(e instanceof GameError)) throw e;
        // compensation: give the chips back - committed with this transaction, THEN report the error
        await transfer(c, { from: `escrow:${this.id}`, to: `wallet:${user}`, amount: Number(b.amount), kind: 'REFUND', ref: `refund:${b.txn_id}` });
        await c.query(`UPDATE buyins SET status = 'REFUNDED' WHERE txn_id = $1`, [b.txn_id]);
        return { refused: e };
      }
    });
    if (out.refused) { await release(this.id, user); throw Object.assign(out.refused, { refunded: true }); }
    return out.ev;
  }
}

// ---------------------------------------------------------------- hosting, recovery, leases
const loading = new Map();
async function host(id) {
  if (actors.has(id)) return actors.get(id);
  if (loading.has(id)) return loading.get(id);
  const p = (async () => {
    const got = await redis.set(`owner:${id}`, ME, 'PX', T.leaseMs, 'NX');
    if (!got && (await redis.get(`owner:${id}`)) !== ME) return null; // someone else owns it
    const info = await redis.hgetall(`tableinfo:${id}`);
    const snap = JSON.parse((await redis.get(`snap:${id}`)) ?? 'null');
    let state = snap?.state ?? initTable(id, config.stakes[info.stakes] ?? config.stakes['5/10']);
    const rows = await redis.xrange(`ev:${id}`, snap ? `(${snap.lastId}` : '-', '+');
    for (const [, fields] of rows) state = apply(state, JSON.parse(fields[1]));
    const a = new TableActor(id, state, rows.at(-1)?.[0] ?? snap?.lastId ?? '0-0');
    actors.set(id, a);
    await redis.hset(`tableinfo:${id}`, 'host', ME);
    if (state.hand) a.roster = rosterOf(state);
    a.recovered = { snapshot: !!snap, replayed: rows.length, version: state.version };
    if (rows.length || snap) console.log(`[${ME}] took over ${id}: snapshot ${snap ? 'yes' : 'no'} + ${rows.length} events -> version ${state.version}, hand #${state.handNo}${state.hand ? ` (${state.hand.street}, pot ${pot(state.hand)})` : ''}`);
    a.schedule();
    return a;
  })().finally(() => loading.delete(id));
  loading.set(id, p);
  return p;
}
setInterval(async () => {
  await redis.multi().set(`alive:${ME}`, config.server.url, 'PX', T.leaseMs).sadd('servers', ME).exec().catch(() => {});
  for (const [id, a] of actors) {
    if (!(await redis.eval(RENEW, 1, `owner:${id}`, ME, T.leaseMs).catch(() => 0))) { console.log(`[${ME}] lost the lease on ${id}`); a.stop(); actors.delete(id); }
  }
}, Math.floor(T.leaseMs / 3));
await redis.multi().set(`alive:${ME}`, config.server.url, 'PX', T.leaseMs).sadd('servers', ME).exec();

// ---------------------------------------------------------------- HTTP (internal) + WebSocket
const app = express();
app.get('/health', (_req, res) => res.json({ ok: true, server: ME }));
app.get('/stats', (_req, res) => res.json({ server: ME, tables: [...actors.keys()], playerSockets: [...actors.values()].reduce((n, a) => n + [...a.sockets.values()].reduce((m, s) => m + s.size, 0), 0) }));
app.get('/tables/:id/view', async (req, res) => {
  const a = await host(req.params.id);
  if (!a) return res.status(409).json({ code: 'NOT_OWNER' });
  return res.json({ host: ME, recovered: a.recovered, view: view(a.state) });
});
const server = http.createServer(app);
new WebSocketServer({ server, path: '/ws' }).on('connection', async (ws, req) => {
  const q = new URL(req.url, 'http://x').searchParams;
  if (req.headers['x-internal'] !== config.internalSecret) return ws.close(4001, 'gateway only');
  const [table, user, name, ip] = ['table', 'user', 'name', 'ip'].map((k) => q.get(k));
  const a = await host(table);
  if (!a) return ws.close(4300, 'not owner');
  ws.on('message', async (raw) => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    try {
      const events = await a.handle(user, name, ip, m);
      if (m.id) ws.send(JSON.stringify({ type: 'ack', id: m.id, events: (events ?? []).length }));
    } catch (e) {
      ws.send(JSON.stringify({ type: 'error', id: m.id, code: e.code ?? 'ERROR', error: e.message, refunded: e.refunded ?? undefined }));
    }
  });
  ws.on('close', () => a.disconnect(user, ws).catch(() => {}));
  await a.connect(user, name, ip, ws).catch((e) => ws.close(4100, e.message.slice(0, 100)));
  return undefined;
});
server.listen(config.port, () => console.log(`[${ME}] game server :${config.port}`));
