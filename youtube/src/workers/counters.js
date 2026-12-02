// Distributed counters - the "heavy hitter" problem (a viral video: a million views/likes a second).
//
//   API instance  counts in memory, flushes ONE message per second with all its deltas  (level 1)
//   this worker   Redis INCRBY  views:{id} / likes:{id}   -> what users see, real time  (read path)
//                 accumulates per video, every 2 s ONE batched UPDATE for all changed   (level 2)
//                 videos -> PostgreSQL never sees a hot row updated per view
//   also          trending (hourly buckets), co-watch pairs for "up next", and HOT promotion:
//                 >= N views in the last hour -> hot -> pushed to every CDN edge (EDGE_PUSH)
import { config } from '../shared/config.js';
import { consume, createPg, createProducer, createRedis, outbox, retry, withTx } from '../shared/clients.js';
import { hourBucket } from '../shared/rules.js';

const pool = createPg(5);
await retry('postgres', () => pool.query('SELECT 1 FROM videos LIMIT 1'));
const redis = createRedis();
const producer = await createProducer();
const pending = new Map();    // video -> {views, likes}
const changed = new Set();    // videos whose stats should be re-indexed
const known = new Set();      // videos whose Redis counters are initialised from the DB
const stats = { messages: 0, view_deltas: 0, db_batches: 0, db_rows: 0 };
const COWATCH = `
local prev = redis.call('LRANGE', KEYS[1], 0, 9)
for _, p in ipairs(prev) do
  if p ~= ARGV[1] then
    redis.call('ZINCRBY', 'cowatch:' .. p, 1, ARGV[1])
    redis.call('ZINCRBY', 'cowatch:' .. ARGV[1], 1, p)
  end
end
redis.call('LPUSH', KEYS[1], ARGV[1]) redis.call('LTRIM', KEYS[1], 0, 19) redis.call('EXPIRE', KEYS[1], 2592000)`;

async function ensureCounters(vids) {
  const missing = vids.filter((v) => !known.has(v));
  if (!missing.length) return;
  const rows = (await pool.query('SELECT video_id, views, likes FROM videos WHERE video_id = ANY($1)', [missing])).rows;
  const m = redis.multi();
  for (const r of rows) m.set(`views:${r.video_id}`, r.views, 'NX').set(`likes:${r.video_id}`, r.likes, 'NX');
  await m.exec();
  for (const r of rows) known.add(r.video_id);
}

await consume('counters', [config.topics.engagement], async (e) => {
  if (e.type !== 'DELTAS') return;
  stats.messages++;
  const vids = [...new Set([...Object.keys(e.views ?? {}), ...Object.keys(e.likes ?? {})])];
  await ensureCounters(vids);
  const h = hourBucket(e.at);
  const m = redis.multi();
  for (const [v, n] of Object.entries(e.views ?? {})) {
    m.incrby(`views:${v}`, n).zincrby(`trend:${h}`, n, v).expire(`trend:${h}`, 26 * 3600).zincrby(`vh:${h}`, n, v).expire(`vh:${h}`, 3 * 3600);
    const p = pending.get(v) ?? { views: 0, likes: 0 }; p.views += n; pending.set(v, p);
    stats.view_deltas += n;
  }
  for (const [v, n] of Object.entries(e.likes ?? {})) {
    m.incrby(`likes:${v}`, n);
    const p = pending.get(v) ?? { views: 0, likes: 0 }; p.likes += n; pending.set(v, p);
  }
  await m.exec();
  // co-watch: each viewer's recent history pairs with the new watch ("people who watched X watched Y").
  // Atomic per viewer: the same viewer's watches can arrive in different messages processed concurrently.
  for (const w of e.watches ?? []) await redis.eval(COWATCH, 1, `hist:${w.viewer}`, w.video);
  // hot promotion
  for (const v of Object.keys(e.views ?? {})) {
    const [a, b] = await Promise.all([redis.zscore(`vh:${h}`, v), redis.zscore(`vh:${h - 1}`, v)]);
    if (Number(a ?? 0) + Number(b ?? 0) >= config.hot.viewsPerHour) {
      await withTx(pool, async (c) => {
        const r = await c.query('UPDATE videos SET hot = true WHERE video_id = $1 AND NOT hot RETURNING video_id', [v]);
        if (r.rowCount) {
          await outbox(c, config.topics.catalog, v, { type: 'EDGE_PUSH', video_id: v });
          console.log(`[counters] ${v} is HOT (>= ${config.hot.viewsPerHour} views/h) -> push to every edge`);
        }
      });
    }
  }
}, { concurrency: 3 });

// Level 2: one statement for every changed video.
setInterval(async () => {
  if (!pending.size) return;
  const batch = [...pending];
  pending.clear();
  try {
    await pool.query(`UPDATE videos v SET views = v.views + d.views, likes = v.likes + d.likes
      FROM (SELECT * FROM unnest($1::text[], $2::bigint[], $3::bigint[]) AS t(video_id, views, likes)) d WHERE v.video_id = d.video_id`,
    [batch.map(([v]) => v), batch.map(([, p]) => p.views), batch.map(([, p]) => p.likes)]);
    stats.db_batches++;
    stats.db_rows += batch.length;
    for (const [v] of batch) changed.add(v);
    await redis.hset('stats:counters', stats);
  } catch (err) {
    console.error('[counters] flush failed, re-queued', err.message);
    for (const [v, p] of batch) { const q = pending.get(v) ?? { views: 0, likes: 0 }; q.views += p.views; q.likes += p.likes; pending.set(v, q); }
  }
}, config.counters.dbFlushMs).unref();
// Search ranking uses views: re-index changed videos every 10 s (not on every view).
setInterval(async () => {
  const vids = [...changed];
  changed.clear();
  for (const v of vids) await producer.send(config.topics.catalog, v, { type: 'VIDEO_STATS', video_id: v }).catch(() => {});
}, 10_000).unref();
console.log('[counters] consuming', config.topics.engagement);
