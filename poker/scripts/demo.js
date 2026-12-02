// End-to-end scenario against the running stack. Every step asserts.
//   node scripts/demo.js      (gateway :8350; PostgreSQL :5455 for ledger and hand-archive checks;
//                              uses `docker compose kill/start` for the crash test)
import assert from 'node:assert/strict';
import { execSync } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import pg from 'pg';
import WebSocket from 'ws';

const API = process.env.API ?? 'http://localhost:8350';
const WS = API.replace(/^http/, 'ws');
const ROOT = new URL('..', import.meta.url).pathname;
const TAG = randomBytes(2).toString('hex');
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const step = (t) => console.log(`\n\x1b[1m▶ ${t}\x1b[0m`);
const info = (t) => console.log(`    ${t}`);
let checks = 0;
const check = (c, m) => { assert.ok(c, m); checks++; console.log(`  \x1b[32m✔\x1b[0m ${m}`); };
async function call(method, path, { token, body } = {}) {
  const r = await fetch(`${API}${path}`, { method, headers: { 'content-type': 'application/json', ...(token && { authorization: `Bearer ${token}` }) }, body: body && JSON.stringify(body) });
  return { status: r.status, json: await r.json().catch(() => null) };
}
async function api(method, path, opts) { const r = await call(method, path, opts); if (r.status >= 400) throw new Error(`${method} ${path} -> ${r.status} ${JSON.stringify(r.json)}`); return r.json; }
async function waitFor(what, fn, ms = 30_000, every = 100) {
  const t0 = Date.now();
  for (;;) { const v = await fn(); if (v) return v; if (Date.now() - t0 > ms) throw new Error(`timed out: ${what}`); await sleep(every); }
}
const compose = (args) => execSync(`docker compose ${args}`, { cwd: ROOT, stdio: 'pipe' });

// ---------------------------------------------------------------- a bot player: a real WebSocket client
class Player {
  constructor(acct, ip) { Object.assign(this, acct, { ip, msgs: [], chats: [], view: null, strategy: null, acted: new Set(), pend: new Map(), seq: 0, restored: [] }); }
  connect(table) {
    this.table = table;
    return new Promise((resolve, reject) => {
      const ws = new WebSocket(`${WS}/ws?${new URLSearchParams({ table, token: this.token })}`, { headers: { 'x-forwarded-for': this.ip } });
      this.ws = ws; let first = true;
      ws.on('message', (d) => { const m = JSON.parse(d); this.on(m); if (first && m.type === 'state') { first = false; resolve(m); } });
      ws.on('close', () => { if (this.ws === ws) this.closedAt = Date.now(); });
      ws.on('error', reject);
    });
  }
  on(m) {
    m.at = Date.now();
    if (m.type === 'ack' || m.type === 'error') { const p = this.pend.get(m.id); if (p) { this.pend.delete(m.id); p(m); } return; }
    if (m.type === 'chat') { this.chats.push(m); return; }
    if (m.type !== 'state') return;
    this.msgs.push(m); this.view = m.view;
    if (m.restored) this.restored.push(m);
    this.maybeAct();
  }
  send(m) { const id = ++this.seq; return new Promise((res) => { this.pend.set(id, res); this.ws.send(JSON.stringify({ ...m, id })); }); }
  play(strategy) { this.strategy = strategy; this.maybeAct(); }
  maybeAct() {
    const v = this.view; const h = v?.hand;
    if (!this.strategy || !h || !v.you?.options || h.toAct !== v.you.seat) return;
    const key = `${h.no}:${h.turnSeq}`;
    if (this.acted.has(key)) return;
    this.acted.add(key);
    const d = this.strategy(v, this);
    if (d) setTimeout(() => this.send({ type: 'act', turnSeq: h.turnSeq, ...d }), 15);
  }
  events(type) { return this.msgs.flatMap((m) => m.events.filter((e) => e.type === type).map((e) => ({ ...e, at: m.at }))); }
}
// a loose, friendly player: sees lots of flops and showdowns
const casual = (v) => {
  const o = v.you.options; const r = Math.random();
  if (o.canCheck) return r < 0.25 ? { action: 'raise', amount: o.minRaiseTo } : { action: 'check' };
  return o.toCall <= 60 || r < 0.5 ? { action: 'call' } : { action: 'fold' };
};
const signup = async (name, ip) => new Player(await api('POST', '/users', { body: { name: `${name}-${TAG}` } }), ip);

async function main() {
  const db = new pg.Pool({ connectionString: process.env.PG ?? 'postgres://poker:poker@localhost:5455/poker' });
  const balance = async (acct) => Number((await db.query('SELECT balance FROM accounts WHERE account = $1', [acct])).rows[0]?.balance ?? 0);
  const all = [];
  try {
    // ================================================================ accounts, matchmaking
    step('Accounts, chips ledger and rating-based matchmaking');
    const [alice, bob, carol, dave, erin] = await Promise.all(['alice', 'bob', 'carol', 'dave', 'erin'].map((n, i) => signup(n, `10.0.0.${i + 1}`)));
    all.push(alice, bob, carol, dave);
    const w = await api('GET', '/wallet', { token: alice.token });
    const led = await api('GET', '/admin/ledger');
    check(w.balance === 10000 && w.history[0].kind === 'DEPOSIT' && led.total === 0,
      `everyone starts with 10000 chips (a DEPOSIT from house:cashier); double-entry: all ${led.accounts.length} accounts sum to ${led.total}`);
    await db.query('UPDATE users SET rating = 1900 WHERE user_id = $1', [erin.user_id]);
    const club = `club-${TAG}`;
    const play = (p, stakes = '5/10') => api('POST', '/play', { token: p.token, body: { stakes, club } });
    const ma = await play(alice); const mb = await play(bob); const mc = await play(carol); const me = await play(erin);
    const T1 = ma.table;
    check(ma.created && mb.table === T1 && mc.table === T1 && me.table !== T1 && me.created,
      `alice opens ${T1}; bob and carol are matched into it; erin (rating 1900, outside the ±200 window) gets her own table ${me.table}`);

    // ================================================================ buy-in saga
    step('Buy-in saga: wallet -> table escrow -> seat (or refund)');
    const buy = (p, table, amount) => call('POST', `/tables/${table}/buyin`, { token: p.token, body: { amount } });
    const seats = {};
    for (const p of [alice, bob, carol]) {
      const b = (await buy(p, T1, 1000)).json;
      await p.connect(T1);
      const r = await p.send({ type: 'sit', txn_id: b.txn_id, client_seed: `${p.name}-seed` });
      assert.equal(r.type, 'ack', JSON.stringify(r));
      seats[p.name] = seatOfView(p.view, p.name);
    }
    const buyins = (await db.query('SELECT status, count(*)::int AS n FROM buyins WHERE table_id = $1 GROUP BY 1', [T1])).rows;
    check((await balance(`wallet:${alice.user_id}`)) === 9000 && (await balance(`escrow:${T1}`)) === 3000 && buyins[0]?.status === 'SEATED' && buyins[0].n === 3,
      `alice, bob, carol bought in 1000 each: wallets 9000, escrow:${T1} = 3000, buy-ins SEATED`);
    const poor = await buy(dave, T1, 50000);
    await play(dave);
    const tiny = (await buy(dave, T1, 50)).json; // the table's minimum is 200: the money moves, then the seat is refused
    await dave.connect(T1);
    const refused = await dave.send({ type: 'sit', txn_id: tiny.txn_id });
    const davesWallet = await balance(`wallet:${dave.user_id}`);
    check(poor.status === 402 && refused.code === 'BAD_BUYIN' && refused.refunded && davesWallet === 10000,
      `dave: buying in 50000 -> 402 (wallet can't go negative); 50 chips -> escrowed, seat refused (${refused.error}) -> REFUNDED, wallet back to ${davesWallet}`);
    const abandoned = (await buy(dave, T1, 500)).json; // ...and never sits down
    dave.ws.close();

    // ================================================================ play
    step('Playing: hands run on the table actor; each player sees only their own cards');
    for (const p of [alice, bob, carol]) p.play(casual);
    await waitFor('6 hands', () => alice.view.handNo >= 6 && !alice.view.hand, 60_000);
    const started = alice.events('HAND_STARTED');
    check(started.length >= 6 && started.every((e) => /^[0-9a-f]{64}$/.test(e.commitment) && !('serverSeed' in e)),
      `${alice.view.handNo} hands played; every HAND_STARTED carried the deck commitment sha256(serverSeed) and never the seed itself`);
    const v = (await api('GET', `/tables/${T1}`)).view;
    const onTable = v.seats.filter(Boolean).reduce((a, s) => a + s.stack, 0) + (v.hand?.pot ?? 0);
    const [esc, pendingBuyins] = await withTxRead(db, T1, balance);
    check(onTable === 3000 && onTable + pendingBuyins === esc,
      `chips conserved: stacks ${v.seats.filter(Boolean).map((s) => `${s.name.split('-')[0]} ${s.stack}`).join(', ')}${v.hand ? ` + pot ${v.hand.pot}` : ''} = ${onTable}; escrow ${esc} = that + ${pendingBuyins} of pending buy-ins`);
    const lastHand = alice.view.handNo;
    await waitFor('archived', async () => (await db.query('SELECT count(*)::int AS n FROM hands WHERE table_id = $1', [T1])).rows[0].n >= lastHand);
    const sd = (await db.query(`SELECT hand_no FROM hands WHERE table_id = $1 AND (summary->>'showdown')::boolean ORDER BY hand_no LIMIT 1`, [T1])).rows[0]?.hand_no ?? 1;
    const ver = await api('GET', `/hands/${T1}/${sd}/verify`);
    check(ver.fair && ver.commitmentOk && ver.boardOk && ver.holesOk && ver.clientSeeds.includes(`${alice.name}-seed`),
      `hand #${sd} verified after the fact: sha256(revealed seed) = commitment; seeds [server + ${ver.clientSeeds.length} client] re-deal the exact board and hole cards`);
    const hist = await api('GET', `/hands/${T1}/${sd}`, { token: alice.token });
    const shown = Object.keys(hist.hands).map(Number);
    check(Object.keys(hist.holes).map(Number).every((s) => shown.includes(s) || s === seats[alice.name]) && !JSON.stringify(hist).includes('10.0.0'),
      `hand history for alice: cards shown at showdown (${Object.values(hist.hands).map((h) => h.name).join(' vs ')}) + her own; mucked cards and IPs stay hidden`);

    // ================================================================ rules enforced on the server
    step('The server is the referee: out-of-turn, illegal sizes, double clicks, timeouts');
    for (const p of [alice, bob, carol]) p.play(null);
    const turn = await waitFor('a fresh turn', () => {
      const p = [alice, bob, carol].find((x) => x.view.hand && x.view.you?.options && x.view.hand.toAct === x.view.you.seat);
      return p && Date.now() - p.msgs.at(-1).at < 150 && p;
    }, 20_000, 10);
    const other = [alice, bob, carol].find((x) => x !== turn);
    const o = turn.view.you.options; const seq = turn.view.hand.turnSeq;
    const [oot, tiny2] = await Promise.all([other.send({ type: 'act', action: 'call' }), turn.send({ type: 'act', action: 'raise', amount: turn.view.hand.currentBet + 1, turnSeq: seq })]);
    const burst = await Promise.all(Array.from({ length: 20 }, () => turn.send({ type: 'act', action: o.canCheck ? 'check' : 'call', turnSeq: seq })));
    const okN = burst.filter((r) => r.type === 'ack').length;
    check(oot.code === 'NOT_YOUR_TURN' && tiny2.code === 'ILLEGAL' && okN === 1 && burst.filter((r) => r.type === 'error').every((r) => ['STALE', 'NOT_YOUR_TURN', 'NO_HAND'].includes(r.code)),
      `${other.name.split('-')[0]} acting out of turn: NOT_YOUR_TURN; "${tiny2.error}"; 20 identical clicks at once -> ${okN} accepted, ${20 - okN} rejected (the mailbox runs them one at a time)`);
    const t0 = Date.now();
    const auto = await waitFor('auto action', () => alice.events('ACTED').find((e) => e.auto && e.at > t0), 10_000);
    check(['fold', 'check'].includes(auto.action), `nobody acts: after ${auto.at - t0} ms (turn timer 1.5 s) the server auto-${auto.action}s for seat ${auto.seat}`);
    for (const p of [alice, bob, carol]) p.play(casual);

    // ================================================================ disconnects
    step('Disconnects: a short drop restores the full state; a long one sits you out');
    const freshHand = (p) => waitFor('a new hand', () => p.view.hand?.turnSeq === 0 && p.view.you?.cards && Date.now() - p.msgs.at(-1).at < 100 && p.view, 30_000, 5);
    for (const p of [alice, bob, carol]) p.play(null); // freeze the betting: only the 1.5 s turn timers move the hand on
    await freshHand(bob);
    const before = { no: bob.view.hand.no, cards: bob.view.you.cards.join(' ') };
    bob.ws.close(); await sleep(300);
    const back = await bob.connect(T1);
    for (const p of [alice, bob, carol]) p.play(casual);
    check(back.restored && back.view.you.seat === seats[bob.name] && back.view.hand?.no === before.no && back.view.you.cards.join(' ') === before.cards,
      `bob drops for 0.3 s and reconnects: restored seat ${back.view.you.seat}, hand #${back.view.hand?.no ?? '-'}, his cards ${back.view.you.cards?.join(' ') ?? '-'}`);
    bob.ws.close();
    const satOut = await waitFor('sat out', () => alice.events('SAT_OUT').find((e) => e.seat === seats[bob.name]), 10_000);
    const handsWithout = await waitFor('hand without bob', () => alice.events('HAND_STARTED').find((e) => e.at > satOut.at), 10_000);
    check(!handsWithout.seatsIn.includes(seats[bob.name]),
      `gone for longer than the 2.5 s grace period: SAT_OUT; hand #${handsWithout.handNo} is dealt to seats [${handsWithout.seatsIn}] only`);
    await bob.connect(T1);
    const sitIn = await waitFor('sat in', () => alice.events('SAT_IN').find((e) => e.seat === seats[bob.name] && e.at > satOut.at), 10_000);
    const withBob = await waitFor('hand with bob', () => alice.events('HAND_STARTED').find((e) => e.at > sitIn.at && e.seatsIn.includes(seats[bob.name])), 20_000);
    check(!!withBob, `bob comes back: SAT_IN, dealt into hand #${withBob.handNo}`);
    const ab = (await db.query('SELECT status FROM buyins WHERE txn_id = $1', [abandoned.txn_id])).rows[0];
    check(ab.status === 'REFUNDED' && (await balance(`wallet:${dave.user_id}`)) === 10000,
      `dave's abandoned buy-in (escrowed, never seated) was refunded by the sweeper; wallet ${await balance(`wallet:${dave.user_id}`)}`);

    // ================================================================ spectators + chat
    step('Spectators and chat');
    const watchers = await Promise.all(Array.from({ length: 40 }, () => new Promise((res, rej) => {
      const ws = new WebSocket(`${WS}/watch?table=${T1}`); const got = [];
      ws.on('message', (d) => got.push(JSON.parse(d)));
      ws.on('open', () => res({ ws, got })); ws.on('error', rej);
    })));
    await waitFor('spectator updates', () => watchers.every((x) => x.got.filter((m) => m.events?.length).length >= 5), 20_000);
    const servers = await api('GET', '/admin/servers');
    const wcount = (await api('GET', '/admin/watchers'))[T1];
    const host1 = servers.find((s) => s.tables?.includes(T1));
    check(wcount === 40 && host1.playerSockets === 3 && watchers.every((x) => x.got.every((m) => m.type !== 'state' || m.view.you === null)),
      `40 spectators on the gateway, ${host1.id} still holds only ${host1.playerSockets} player sockets (it publishes each update once); spectators get no hole cards`);
    await sleep(2100);
    const r1 = await alice.send({ type: 'chat', text: 'you idiot, nice hand' });
    const masked = await waitFor('chat', () => bob.chats.find((m) => m.from === alice.name), 5000);
    await sleep(2100);
    const flood = await Promise.all(Array.from({ length: 5 }, (_, i) => carol.send({ type: 'chat', text: `spam ${i}` })));
    await carol.send({ type: 'mute', name: alice.name }); await sleep(2100);
    await alice.send({ type: 'chat', text: 'gg all' });
    await waitFor('gg', () => bob.chats.find((m) => m.text === 'gg all'), 5000); await sleep(300);
    check(r1.type === 'ack' && masked.text === 'you *****, nice hand' && flood.filter((r) => r.code === 'SLOW_DOWN').length === 2 && !carol.chats.some((m) => m.text === 'gg all') && watchers[0].got.some((m) => m.type === 'chat'),
      `chat: "${masked.text}" (filtered); 5 messages at once -> 3 sent, 2 SLOW_DOWN; carol muted alice and no longer sees her; spectators see the chat`);

    // ================================================================ crash recovery
    step('A game server dies mid-hand: another one takes the table over');
    for (const p of [alice, bob, carol]) p.play(null);
    const fresh = await freshHand(alice);
    await waitFor('everyone dealt in', () => [bob, carol].every((p) => p.view.hand?.no === fresh.hand.no && p.view.you?.cards), 2000, 5);
    const snapshot = Object.fromEntries([alice, bob, carol].map((p) => [p.name, p.view.you.cards?.join(' ')]));
    const { host } = await api('GET', `/tables/${T1}`);
    const tKill = Date.now();
    compose(`kill ${host}`);
    info(`killed ${host} during hand #${fresh.hand.no} (pot ${fresh.hand.pot}; alice holds ${snapshot[alice.name]})`);
    await waitFor('restored', () => [alice, bob, carol].every((p) => p.restored.some((m) => m.at > tKill)), 30_000);
    const after = (await api('GET', `/tables/${T1}`));
    const rest = [alice, bob, carol].map((p) => p.restored.find((m) => m.at > tKill));
    const downtime = Math.max(...rest.map((m) => m.at)) - tKill;
    check(after.host !== host && rest.every((m) => m.view.hand?.no === fresh.hand.no) && [alice, bob, carol].every((p, i) => rest[i].view.you.cards.join(' ') === snapshot[p.name]) && [alice, bob, carol].every((p) => !p.closedAt || p.closedAt < tKill),
      `${after.host} took over in ${downtime} ms (lease expiry): same hand #${fresh.hand.no}, same cards for everyone; no client socket was dropped (the gateway re-routed them)`);
    check(after.recovered.snapshot && after.recovered.replayed < 20 && after.recovered.version >= Math.max(...rest.map((m) => m.view.version)) - 1 && after.recovered.version > 300,
      `recovery = snapshot + ${after.recovered.replayed} events from the Redis stream, replayed through the same engine (version ${after.recovered.version})`);
    for (const p of [alice, bob, carol]) p.play(casual);
    await waitFor('play continues', () => alice.view.handNo >= fresh.hand.no + 2, 30_000);
    compose(`start ${host}`);
    await waitFor('server back', async () => (await api('GET', '/admin/servers')).length === 2, 30_000);
    await sleep(1500);
    check((await api('GET', `/tables/${T1}`)).host === after.host,
      `play went on (hand #${alice.view.handNo}); ${host} is back but does not steal the table - ${after.host} still holds the lease`);

    // ================================================================ fraud
    step('Collusion: shared IP and chip dumping (archiver)');
    const [mallory, mule] = await Promise.all([signup('mallory', '10.66.6.6'), signup('mule', '10.66.6.6')]);
    all.push(mallory, mule);
    const T2 = (await play(mallory, '50/100')).table;
    assert.equal((await play(mule, '50/100')).table, T2);
    for (const p of [mallory, mule]) { const b = (await buy(p, T2, 10000)).json; await p.connect(T2); assert.equal((await p.send({ type: 'sit', txn_id: b.txn_id })).type, 'ack'); }
    mallory.play((x) => (x.you.options.canCheck ? { action: 'raise', amount: x.you.options.minRaiseTo } : { action: 'call' }));
    mule.play((x, p) => { // shove 40% of the stack in, then fold to any bet
      const opt = x.you.options;
      if (p.lastHand !== x.hand.no) { p.lastHand = x.hand.no; const s = x.seats[x.you.seat]; return { action: 'raise', amount: Math.min(opt.maxRaiseTo, Math.max(opt.minRaiseTo, Math.floor(0.4 * (s.stack + s.bet)))) }; }
      return opt.canCheck ? { action: 'check' } : { action: 'fold' };
    });
    const flags = await waitFor('fraud flags', async () => {
      const f = (await api('GET', '/fraud')).filter((x) => x.table_id === T2);
      return f.some((x) => x.kind === 'CHIP_DUMP') && f.some((x) => x.kind === 'SAME_IP') && f;
    }, 40_000, 300);
    const dump = flags.find((x) => x.kind === 'CHIP_DUMP');
    check(flags.find((x) => x.kind === 'SAME_IP').names.length === 2 && dump.names.includes(mule.name),
      `flagged: SAME_IP (mallory + mule from 10.66.6.6) and CHIP_DUMP: "${dump.detail}"`);

    // ================================================================ cash out, ledger, ratings
    step('Leaving: cash-out from escrow, ledger, leaderboard and ratings');
    for (const p of [alice, bob, carol, mallory, mule]) p.play(null);
    for (const p of [mallory, mule, alice, bob, carol]) assert.equal((await p.send({ type: 'leave' })).type, 'ack');
    const left = (p) => p.events('LEFT').find((e) => e.user === p.user_id);
    await waitFor('LEFT events', () => [alice, bob, carol].every(left), 5000);
    const wal = await Promise.all([alice, bob, carol].map((p) => balance(`wallet:${p.user_id}`)));
    check([alice, bob, carol].every((p, i) => wal[i] === 9000 + left(p).stack) && wal.reduce((a, b) => a + b, 0) === 30000 && (await balance(`escrow:${T1}`)) === 0,
      `cash-out: wallets ${wal.join(' + ')} = 30000 (= 9000 + final stack each); escrow:${T1} back to 0`);
    const final = alice.view.handNo;
    await waitFor('all archived', async () => (await db.query('SELECT count(*)::int AS n FROM hands WHERE table_id = $1', [T1])).rows[0].n >= final, 15_000);
    const holes = Object.fromEntries((await db.query('SELECT hand_no, summary FROM hands WHERE table_id = $1', [T1])).rows.map((r) => [r.hand_no, r.summary]));
    let scanned = 0;
    const leaks = [];
    for (const p of [alice, bob, carol, { name: 'spectator', msgs: watchers.flatMap((x) => x.got.filter((m) => m.type === 'state')) }]) {
      for (const m of p.msgs) {
        const h = m.view.hand; if (!h || !holes[h.no]) continue;
        const s = holes[h.no]; const mine = p.user_id ? s.players.find((x) => x.user === p.user_id)?.seat : -1;
        const visible = JSON.stringify({ ...m, view: { ...m.view, last: null } });
        for (const [seat, cards] of Object.entries(s.holes)) if (Number(seat) !== mine) for (const c of cards) if (!h.board.includes(c) && visible.includes(`"${c}"`)) leaks.push(`${p.name} saw ${c}`);
        scanned++;
      }
    }
    check(leaks.length === 0 && scanned > 100, `scanned ${scanned} live messages against the archived hole cards: no player or spectator ever saw another player's cards (${final} hands, all archived)`);
    const mine = await Promise.all([alice, bob, carol].map((p) => api('GET', '/me', { token: p.token })));
    const lb = await api('GET', '/leaderboard?limit=5');
    check(mine.reduce((a, x) => a + x.net, 0) === 0 && mine.reduce((a, x) => a + x.rating, 0) === 3600 && mine.some((x) => x.rating !== 1200) && lb.every((x, i) => i === 0 || lb[i - 1].net >= x.net),
      `leaderboard net ${mine.map((x) => `${x.name.split('-')[0]} ${x.net > 0 ? '+' : ''}${x.net}`).join(', ')} (zero-sum); Elo ratings ${mine.map((x) => x.rating).join(' / ')}`);
    const ledger = await api('GET', '/admin/ledger');
    check(ledger.total === 0, `ledger: ${ledger.accounts.length} accounts still sum to 0 - no chip was created or destroyed`);

    console.log(`\n\x1b[1;32mAll ${checks} checks passed.\x1b[0m`);
  } finally {
    for (const p of all) p.ws?.close();
    await db.end();
  }
}
async function withTxRead(db, table) { // escrow and pending buy-ins read at one instant
  const c = await db.connect();
  try {
    await c.query('BEGIN ISOLATION LEVEL REPEATABLE READ');
    const e = Number((await c.query('SELECT balance FROM accounts WHERE account = $1', [`escrow:${table}`])).rows[0].balance);
    const p = Number((await c.query(`SELECT coalesce(sum(amount), 0) AS s FROM buyins WHERE table_id = $1 AND status = 'PENDING'`, [table])).rows[0].s);
    await c.query('COMMIT');
    return [e, p];
  } finally { c.release(); }
}
function seatOfView(v, name) { return v.seats.findIndex((s) => s?.name === name); }
main().then(() => setTimeout(() => process.exit(0), 200)).catch((e) => { console.error('\n\x1b[31m✘', e.message, '\x1b[0m'); try { execSync('docker compose start game-1 game-2', { cwd: ROOT, stdio: 'ignore' }); } catch { /* ignore */ } process.exit(1); });
