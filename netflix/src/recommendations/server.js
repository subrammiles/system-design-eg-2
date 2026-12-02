// Recommendation service: near-real-time models updated from the playback stream, served as rows.
//
//   models (Redis, updated by the playback-events consumer)
//     trend:{country}:{hour}   plays per hour bucket; "Trending Now" = last 24 h with decaying weights
//     cowatch:{video}          "people who watched X also watched Y" (item-item co-occurrence, counted
//                              when a profile has watched >= 50% of two titles)
//     aff:{profile}            genre affinity (taste) - also used by search personalization
//     hist:{profile}, fin:{profile}   recently watched / finished (finished titles are not recommended)
//   GET /rows?profile&country&maturity  -> Trending Now, Because you watched X, Top Picks for You
// Everything is filtered by licensing window (country), maturity and "not already finished".
import express from 'express';
import { consume, createPg, createRedis, retry } from '../shared/clients.js';
import { config, MATURITY } from '../shared/config.js';
import { isAvailable, maturityAllowed, trendingWeights } from '../shared/rules.js';

const pool = createPg(3);
await retry('postgres', () => pool.query('SELECT 1 FROM videos LIMIT 1'));
const redis = createRedis();
let catalog = new Map(); // video_id -> {title, genres, maturity, popularity, windows}

async function refreshCatalog() {
  const vids = (await pool.query(`SELECT v.video_id, v.title, v.genres, v.maturity, v.popularity FROM videos v JOIN media m USING (media_id) WHERE m.status = 'READY'`)).rows;
  const wins = (await pool.query('SELECT * FROM content_availability')).rows;
  const byVid = new Map();
  for (const w of wins) (byVid.get(w.video_id) ?? byVid.set(w.video_id, []).get(w.video_id)).push(w);
  catalog = new Map(vids.map((v) => [v.video_id, { ...v, windows: byVid.get(v.video_id) ?? [] }]));
}
await refreshCatalog();
setInterval(() => refreshCatalog().catch((e) => console.error('[recs] catalog', e.message)), 10_000).unref();

// ---------------------------------------------------------------- model updates
async function onEvent(e) {
  if (e.type === 'PLAY_START') {
    const k = `trend:${e.country}:${Math.floor((e.client_ts ?? Date.now()) / 3600_000)}`;
    await redis.multi().zincrby(k, 1, e.video_id).expire(k, 26 * 3600).exec();
    return;
  }
  if (!['HEARTBEAT', 'PROGRESS'].includes(e.type) || !e.duration_s) return;
  const ratio = e.position_s / e.duration_s;
  const pid = e.profile_id;
  if (ratio >= 0.5 && (await redis.set(`seen:${pid}:${e.video_id}`, '1', 'EX', 30 * 86400, 'NX'))) {
    const prev = (await redis.lrange(`hist:${pid}`, 0, 9)).filter((x) => x !== e.video_id);
    const m = redis.multi().lpush(`hist:${pid}`, e.video_id).ltrim(`hist:${pid}`, 0, 19);
    for (const w of prev) m.zincrby(`cowatch:${w}`, 1, e.video_id).zincrby(`cowatch:${e.video_id}`, 1, w);
    for (const g of catalog.get(e.video_id)?.genres ?? []) m.zincrby(`aff:${pid}`, 1, g);
    await m.exec();
  }
  if (ratio >= 0.9) await redis.sadd(`fin:${pid}`, e.video_id);
}
await consume('recommendations', [config.topics.playback], onEvent);

// ---------------------------------------------------------------- serving
const app = express();
app.get('/health', (_req, res) => res.json({ ok: true, titles: catalog.size }));
app.get('/rows', async (req, res) => {
  try {
    const { profile: pid, country = 'IN', maturity = 'ADULT' } = req.query;
    if (!MATURITY.includes(maturity)) return res.status(400).json({ error: 'bad maturity' });
    const finished = new Set(await redis.smembers(`fin:${pid}`));
    const ok = (id) => { const v = catalog.get(id); return v && !finished.has(id) && maturityAllowed(maturity, v.maturity) && isAvailable(v.windows, country); };
    const item = (id) => ({ video_id: id, title: catalog.get(id).title });
    const rows = [];

    const weights = trendingWeights();
    const tmp = `tmp:trend:${country}:${weights[0].bucket}`;
    if (!(await redis.exists(tmp))) {
      await redis.zunionstore(tmp, weights.length, ...weights.map((w) => `trend:${country}:${w.bucket}`), 'WEIGHTS', ...weights.map((w) => w.weight));
      await redis.expire(tmp, 15);
    }
    let trending = (await redis.zrevrange(tmp, 0, 60)).filter(ok);
    if (trending.length < 5) trending = [...new Set([...trending, ...[...catalog.keys()].filter(ok).sort((a, b) => catalog.get(b).popularity - catalog.get(a).popularity)])];
    rows.push({ title: 'Trending Now', reason: `most played in ${country}, last 24 h (decayed)`, items: trending.slice(0, 15).map(item) });

    const hist = await redis.lrange(`hist:${pid}`, 0, 1);
    for (const h of hist) {
      if (!catalog.has(h)) continue;
      let similar = (await redis.zrevrange(`cowatch:${h}`, 0, 40)).filter((id) => id !== h && ok(id));
      if (similar.length < 5) {
        const g = new Set(catalog.get(h).genres);
        similar = [...new Set([...similar, ...[...catalog.keys()].filter((id) => id !== h && ok(id) && catalog.get(id).genres.some((x) => g.has(x)))
          .sort((a, b) => catalog.get(b).popularity - catalog.get(a).popularity)])];
      }
      rows.push({ title: `Because you watched ${catalog.get(h).title}`, reason: 'co-watched by other members, then similar genres', items: similar.slice(0, 15).map(item) });
    }

    const taste = await redis.zrevrange(`aff:${pid}`, 0, 2);
    if (taste.length) {
      const seen = new Set(await redis.lrange(`hist:${pid}`, 0, -1));
      const picks = [...catalog.keys()].filter((id) => ok(id) && !seen.has(id) && catalog.get(id).genres.some((g) => taste.includes(g)))
        .sort((a, b) => catalog.get(b).popularity - catalog.get(a).popularity);
      rows.push({ title: 'Top Picks for You', reason: `your taste: ${taste.join(', ')}`, items: picks.slice(0, 15).map(item) });
    }
    return res.json(rows);
  } catch (err) {
    console.error('[recs]', err);
    return res.status(500).json({ error: err.message });
  }
});
app.listen(config.port, () => console.log(`[recommendations] :${config.port}`));
