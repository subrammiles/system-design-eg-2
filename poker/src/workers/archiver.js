// Archiver: the slow path. Consumes finished hands from the `hands` stream (consumer group, at-least-once):
//   - stores the hand in PostgreSQL (history, replays, compliance) - idempotent on (table, hand_no)
//   - leaderboard (Redis ZSET of net chips won) and skill ratings (pairwise Elo on each hand's result)
//   - fraud signals: players sharing an IP at one table; CHIP DUMPING (one player repeatedly puts a big
//     share of their stack in and folds it to the same opponent)
// It also runs the buy-in saga's timeout: chips escrowed for a seat nobody took are refunded.
import { createPg, createRedis, retry, withTx } from '../shared/clients.js';
import { config } from '../shared/config.js';
import { transfer } from '../shared/ledger.js';

const pool = createPg(5);
await retry('postgres', () => pool.query('SELECT 1 FROM hands LIMIT 1'));
const redis = createRedis();
const reader = createRedis('redis-reader');
const ME = 'archiver-1'; // a fixed name: after a restart we re-read our own unacked entries
const K = 8;
const BUYIN_TTL_S = Number(process.env.BUYIN_TTL_S ?? 120);

async function flag(c, kind, users, table, detail) {
  const r = await c.query('INSERT INTO fraud_flags (kind, users, table_id, detail) VALUES ($1, $2, $3, $4) ON CONFLICT (kind, users) DO NOTHING RETURNING id', [kind, [...users].sort(), table, detail]);
  if (r.rowCount) console.log(`[archiver] FRAUD ${kind} ${users.join(',')} - ${detail}`);
}

async function handle(s) {
  const players = s.players.filter((p) => p.user);
  const net = Object.fromEntries(players.map((p) => [p.user, p.end - p.start]));
  const fresh = await withTx(pool, async (c) => {
    const ins = await c.query('INSERT INTO hands (table_id, hand_no, summary) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING', [s.table, s.handNo, s]);
    if (!ins.rowCount) return false; // a redelivery: already counted
    // ratings: every pair of players in the hand is a "game" decided by who did better
    const users = Object.keys(net).sort();
    const rating = Object.fromEntries((await c.query('SELECT user_id, rating FROM users WHERE user_id = ANY($1) ORDER BY user_id FOR UPDATE', [users])).rows.map((r) => [r.user_id, r.rating]));
    const delta = Object.fromEntries(users.map((u) => [u, 0]));
    for (const a of users) for (const b of users) {
      if (a >= b || net[a] === net[b]) continue;
      const ea = 1 / (1 + 10 ** ((rating[b] - rating[a]) / 400));
      const d = Math.round(K * ((net[a] > net[b] ? 1 : 0) - ea)); // rounded per pair: ratings stay zero-sum
      delta[a] += d; delta[b] -= d;
    }
    for (const u of users) if (delta[u]) await c.query('UPDATE users SET rating = rating + $2 WHERE user_id = $1', [u, delta[u]]);
    // fraud: shared IP at one table
    const byIp = new Map();
    for (const p of players) if (p.ip) (byIp.get(p.ip) ?? byIp.set(p.ip, new Set()).get(p.ip)).add(p.user);
    for (const [ip, us] of byIp) if (us.size > 1) await flag(c, 'SAME_IP', [...us], s.table, `${us.size} players from ${ip} at ${s.table}`);
    // fraud: chip dumping - a big fold to a single winner, again and again between the same pair
    const winners = [...new Set(s.pots.flatMap((p) => p.winners))];
    if (winners.length === 1) {
      const w = players.find((p) => p.seat === winners[0]);
      for (const p of players) {
        if (!w || p.user === w.user || !p.folded || p.committed < config.fraud.dumpFoldShare * p.start || p.committed < 5 * s.bb) continue;
        const n = await redis.hincrby('dumps', `${p.user}>${w.user}`, 1);
        if (n >= config.fraud.dumpHands) await flag(c, 'CHIP_DUMP', [p.user, w.user], s.table, `${p.name} folded ${n} big pots (${p.committed} of ${p.start} this time) to ${w.name}`);
      }
    }
    return true;
  });
  if (fresh) {
    const m = redis.multi();
    for (const [u, n] of Object.entries(net)) if (n) m.zincrby('lb:net', n, u);
    await m.exec();
  }
}

// abandoned buy-ins: escrowed, never seated -> refund (the game server's seat step locks the same row)
setInterval(() => withTx(pool, async (c) => {
  const { rows } = await c.query(`SELECT * FROM buyins WHERE status = 'PENDING' AND created_at < now() - make_interval(secs => $1) FOR UPDATE SKIP LOCKED`, [BUYIN_TTL_S]);
  for (const b of rows) {
    await transfer(c, { from: `escrow:${b.table_id}`, to: `wallet:${b.user_id}`, amount: Number(b.amount), kind: 'REFUND', ref: `refund:${b.txn_id}` });
    await c.query(`UPDATE buyins SET status = 'REFUNDED' WHERE txn_id = $1`, [b.txn_id]);
    await redis.eval(`if redis.call('HDEL', KEYS[2], ARGV[1]) == 1 then redis.call('HINCRBY', KEYS[1], 'claimed', -1) end return 1`, 2, `tableinfo:${b.table_id}`, `claims:${b.table_id}`, b.user_id);
    console.log(`[archiver] buy-in ${b.txn_id} abandoned -> refunded ${b.amount}`);
  }
}).catch((e) => console.error('[sweeper]', e.message)), 1000);

console.log('archiver: consuming `hands`');
let cursor = '0'; // our own pending (unacked) entries first, then new ones
for (;;) {
  const res = await reader.xreadgroup('GROUP', 'archiver', ME, 'COUNT', 50, 'BLOCK', 2000, 'STREAMS', 'hands', cursor).catch((e) => { console.error(e.message); return null; });
  const entries = res?.[0]?.[1] ?? [];
  if (cursor === '0' && !entries.length) { cursor = '>'; continue; }
  for (const [id, fields] of entries) {
    try { await handle(JSON.parse(fields[1])); await redis.xack('hands', 'archiver', id); } catch (e) { console.error('[archiver]', e); }
  }
}
