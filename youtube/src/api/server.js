// API (run 2+ instances behind the gateway). The backend returns metadata and URLs - never video bytes.
//
//   users/channels  POST /users   POST|DELETE /channels/:id/subscribe   GET /feed (hybrid fan-out)
//   upload          POST /uploads -> pre-signed PUT URL straight to object storage (backend not in the path)
//   videos          GET /videos/:id   (L1 in-process 1 s -> L2 Redis, hot keys REPLICATED x4 -> PostgreSQL,
//                                      single-flight; counts from the distributed counters)
//                   PATCH /videos/:id (CDC -> search + every cache layer)   GET /videos/:id/next   GET /trending
//   playback        GET /play/:id     tiered: hot -> nearest edge, long tail -> origin; live -> edge
//   engagement      POST /videos/:id/view   POST|DELETE /videos/:id/like   (in-memory pre-aggregation -> Kafka)
//   comments        POST|GET /videos/:id/comments (cursor pagination)   GET /comments/:id/replies
//   search          GET /search?q   GET /search/suggest?q
//   live            POST /live/start   POST /live/:id/stop   GET /live/:id
import express from 'express';
import { randomBytes } from 'node:crypto';
import { issueToken, verifyToken } from '../shared/auth.js';
import { INDEX, searchBody, suggestBody } from '../shared/catalog.js';
import { createPg, createProducer, createRedis, es, outbox, retry, withTx } from '../shared/clients.js';
import { config } from '../shared/config.js';
import { mergeFeed, signPath, trendingWeights } from '../shared/rules.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1 FROM videos LIMIT 1'));
const redis = createRedis();
const sub = createRedis('redis-sub');
const producer = await createProducer();
const app = express();
app.use(express.json({ limit: '64kb' }));
const id = (p) => `${p}_${randomBytes(6).toString('hex')}`;
class ApiError extends Error { constructor(status, code, message, extra = {}) { super(message); Object.assign(this, { status, code, extra }); } }
const wrap = (fn) => (req, res, next) => Promise.resolve(fn(req, res)).catch(next);
app.get('/health', (_req, res) => res.json({ ok: true, instance: config.instanceId }));

async function auth(req, _res, next) {
  try {
    const uid = verifyToken((req.get('authorization') ?? '').replace(/^Bearer /i, ''), config.authSecret);
    req.user = uid ? (await pool.query('SELECT * FROM users WHERE user_id = $1', [uid])).rows[0] : null;
    if (!req.user) throw new ApiError(401, 'UNAUTHORIZED', 'valid token required');
    next();
  } catch (err) { next(err); }
}
const optionalUser = (req) => verifyToken((req.get('authorization') ?? '').replace(/^Bearer /i, ''), config.authSecret);
const admin = (req, _res, next) => next(req.get('x-admin-key') === config.adminKey ? undefined : new ApiError(403, 'FORBIDDEN', 'admin only'));

// ================================================================ users / channels
app.post('/users', wrap(async (req, res) => {
  const { handle, name = handle } = req.body ?? {};
  if (!/^[a-z0-9_.]{3,30}$/i.test(handle ?? '')) throw new ApiError(400, 'BAD_HANDLE', 'handle: 3-30 letters, digits, _ or .');
  const uid = id('usr');
  try { await pool.query('INSERT INTO users (user_id, handle, name) VALUES ($1, $2, $3)', [uid, handle.toLowerCase(), name]); } catch (e) {
    if (e.code === '23505') throw new ApiError(409, 'HANDLE_TAKEN', 'handle taken');
    throw e;
  }
  res.status(201).json({ user_id: uid, handle: handle.toLowerCase(), token: issueToken(uid, config.authSecret) });
}));
app.post('/channels/:id/subscribe', auth, wrap(async (req, res) => {
  if (req.params.id === req.user.user_id) throw new ApiError(400, 'SELF', 'cannot subscribe to yourself');
  await withTx(pool, async (c) => {
    const r = await c.query('INSERT INTO subscriptions (subscriber_id, channel_id) VALUES ($1, $2) ON CONFLICT DO NOTHING', [req.user.user_id, req.params.id]);
    if (r.rowCount) await c.query('UPDATE users SET subscriber_count = subscriber_count + 1 WHERE user_id = $1', [req.params.id]);
  });
  res.json({ subscribed: true });
}));
app.delete('/channels/:id/subscribe', auth, wrap(async (req, res) => {
  await withTx(pool, async (c) => {
    const r = await c.query('DELETE FROM subscriptions WHERE subscriber_id = $1 AND channel_id = $2', [req.user.user_id, req.params.id]);
    if (r.rowCount) await c.query('UPDATE users SET subscriber_count = subscriber_count - 1 WHERE user_id = $1', [req.params.id]);
  });
  res.json({ subscribed: false });
}));
app.get('/feed', auth, wrap(async (req, res) => {
  const inbox = (await pool.query(`SELECT f.video_id, f.published_at, v.title, u.handle FROM feed_inbox f JOIN videos v USING (video_id) JOIN users u ON u.user_id = f.channel_id
     WHERE f.user_id = $1 ORDER BY f.published_at DESC LIMIT 50`, [req.user.user_id])).rows.map((r) => ({ ...r, via: 'inbox (fan-out on write)' }));
  const pulled = (await pool.query(`SELECT v.video_id, v.published_at, v.title, u.handle FROM subscriptions s JOIN users u ON u.user_id = s.channel_id
     JOIN videos v ON v.channel_id = s.channel_id
     WHERE s.subscriber_id = $1 AND u.subscriber_count > $2 AND v.status IN ('READY', 'LIVE') AND v.duplicate_of IS NULL AND v.published_at > now() - interval '7 days'
     ORDER BY v.published_at DESC LIMIT 50`, [req.user.user_id, config.feed.fanoutLimit])).rows.map((r) => ({ ...r, via: 'pulled (fan-out on read)' }));
  res.json(mergeFeed(inbox, pulled));
}));

// ================================================================ upload: pre-signed URL
app.post('/uploads', auth, wrap(async (req, res) => {
  const { title, description = '', tags = [], filename = 'video.mp4' } = req.body ?? {};
  if (!title) throw new ApiError(400, 'BAD_UPLOAD', 'title required');
  const vid = id('vid');
  const key = `${vid}/${filename.replace(/[^\w.-]/g, '_')}`;
  const expires = Math.floor(Date.now() / 1000) + 15 * 60;
  await withTx(pool, async (c) => {
    await c.query(`INSERT INTO videos (video_id, channel_id, title, description, tags, status) VALUES ($1, $2, $3, $4, $5, 'UPLOADING')`, [vid, req.user.user_id, title, description, tags]);
    await c.query('INSERT INTO uploads (upload_id, video_id, object_key, expires_at) VALUES ($1, $2, $3, $4)', [id('upl'), vid, key, new Date(expires * 1000)]);
  });
  res.status(201).json({ video_id: vid, method: 'PUT', upload_url: `${config.publicStorageUrl}${signPath(`/uploads/${key}`, expires, config.uploadSecret)}`, expires_at: new Date(expires * 1000) });
}));

// ================================================================ video metadata: hot-key safe read path
const R = config.hot.metaReplicas;
const l1 = new Map();
const inflight = new Map();
const metaStats = { l1: 0, l2: Array(R).fill(0), db: 0 };
await sub.subscribe('meta-invalidate');
sub.on('message', (_ch, vid) => l1.delete(vid));
async function loadMeta(vid) {
  metaStats.db++;
  const v = (await pool.query(`SELECT v.*, u.handle, u.name AS channel_name, a.duration_s, a.storyboard FROM videos v JOIN users u ON u.user_id = v.channel_id
     LEFT JOIN assets a USING (asset_id) WHERE v.video_id = $1`, [vid])).rows[0];
  if (!v) return null;
  const json = JSON.stringify(v);
  const m = redis.multi();
  for (let r = 0; r < R; r++) m.set(`meta:${vid}:${r}`, json, 'EX', 300); // replicated: each copy can live on a different cache node
  await m.exec();
  return v;
}
async function meta(vid) {
  const h = l1.get(vid);
  if (h && Date.now() - h.at < 1000) { metaStats.l1++; return { v: h.v, src: 'L1' }; }
  const r = Math.floor(Math.random() * R);
  const s = await redis.get(`meta:${vid}:${r}`);
  let v;
  let src = `L2:replica${r}`;
  if (s) { v = JSON.parse(s); metaStats.l2[r]++; } else {
    if (!inflight.has(vid)) inflight.set(vid, loadMeta(vid).finally(() => inflight.delete(vid))); // single-flight per instance
    v = await inflight.get(vid);
    src = 'DB';
  }
  if (v) l1.set(vid, { at: Date.now(), v });
  if (l1.size > 50_000) l1.clear();
  return { v, src };
}
app.get('/videos/:id', wrap(async (req, res) => {
  const { v, src } = await meta(req.params.id);
  if (!v || ['UPLOADING', 'FAILED'].includes(v.status) && !optionalUser(req)) throw new ApiError(404, 'NOT_FOUND', 'video not found');
  const [views, likes, comments] = await redis.mget(`views:${v.video_id}`, `likes:${v.video_id}`, `comments:${v.video_id}`);
  res.set('X-Meta-Source', src).json({
    video_id: v.video_id, title: v.title, description: v.description, tags: v.tags, channel: { id: v.channel_id, handle: v.handle, name: v.channel_name },
    status: v.status, kind: v.kind, duration_s: v.duration_s ? Number(v.duration_s) : null, hot: v.hot, duplicate_of: v.duplicate_of, dedup: v.dedup,
    views: Math.max(Number(views ?? 0), Number(v.views)), likes: Math.max(Number(likes ?? 0), Number(v.likes)), comment_count: Math.max(Number(comments ?? 0), Number(v.comment_count)), published_at: v.published_at,
  });
}));
app.patch('/videos/:id', auth, wrap(async (req, res) => {
  const allowed = ['title', 'description', 'tags'];
  const sets = Object.entries(req.body ?? {}).filter(([k]) => allowed.includes(k));
  const r = await withTx(pool, async (c) => {
    const u = await c.query(`UPDATE videos SET ${sets.map(([k], i) => `${k} = $${i + 3}`).join(', ')} WHERE video_id = $1 AND channel_id = $2`, [req.params.id, req.user.user_id, ...sets.map(([, v]) => v)]);
    if (u.rowCount) await outbox(c, config.topics.catalog, req.params.id, { type: 'VIDEO_UPDATED', video_id: req.params.id });
    return u.rowCount;
  });
  if (!r) throw new ApiError(404, 'NOT_FOUND', 'not your video');
  res.json({ updated: true });
}));

// ================================================================ playback: tiered delivery
const nearestEdge = (req) => config.edges.find((e) => e.region === req.get('x-region')) ?? config.edges[0];
app.get('/play/:id', wrap(async (req, res) => {
  const { v } = await meta(req.params.id);
  if (!v || !['READY', 'LIVE'].includes(v.status)) throw new ApiError(v ? 409 : 404, v ? 'NOT_PLAYABLE' : 'NOT_FOUND', v ? `video is ${v.status}` : 'video not found');
  const live = v.status === 'LIVE';
  // Hot (and live) videos are on every edge; the long tail is served by the origin tier on demand,
  // so it doesn't evict hot content from the small edge caches.
  const edge = live || v.hot ? nearestEdge(req) : null;
  const base = edge ? edge.public : config.origin.public;
  res.json({
    video_id: v.video_id, live, tier: edge ? `edge:${edge.id}` : 'origin', url: `${base}/media/${v.manifest_path}`,
    poster: v.storyboard ? `${base}/media/${v.storyboard.poster}` : null,
    storyboard: v.storyboard ? { vtt: `${base}/media/${v.storyboard.vtt}`, sprite: `${base}/media/${v.storyboard.sprite}`, tiles: v.storyboard.tiles } : null,
  });
}));

// ================================================================ engagement: level-1 aggregation in memory
let deltas = { views: {}, likes: {}, watches: [] };
setInterval(async () => {
  const d = deltas;
  if (!Object.keys(d.views).length && !Object.keys(d.likes).length) return;
  deltas = { views: {}, likes: {}, watches: [] };
  await producer.send(config.topics.engagement, config.instanceId, { type: 'DELTAS', instance: config.instanceId, at: Date.now(), ...d })
    .catch((e) => console.error('[api] engagement flush failed', e.message));
}, config.counters.apiFlushMs).unref();

app.post('/videos/:id/view', wrap(async (req, res) => {
  const viewer = optionalUser(req) ?? String(req.body?.viewer_id ?? '').slice(0, 64);
  if (!viewer) throw new ApiError(400, 'NO_VIEWER', 'viewer_id required for anonymous views');
  // One counted view per viewer per video per hour: refreshes and bots don't inflate the count.
  const counted = await redis.set(`viewed:${req.params.id}:${viewer}`, '1', 'EX', config.counters.viewDedupS, 'NX');
  if (counted) {
    deltas.views[req.params.id] = (deltas.views[req.params.id] ?? 0) + 1;
    if (deltas.watches.length < 5000) deltas.watches.push({ viewer, video: req.params.id });
  }
  res.status(202).json({ counted: Boolean(counted) });
}));
app.post('/videos/:id/like', auth, wrap(async (req, res) => {
  const r = await pool.query('INSERT INTO likes (user_id, video_id) VALUES ($1, $2) ON CONFLICT DO NOTHING', [req.user.user_id, req.params.id]);
  if (r.rowCount) deltas.likes[req.params.id] = (deltas.likes[req.params.id] ?? 0) + 1;
  res.json({ liked: true, changed: Boolean(r.rowCount) });
}));
app.delete('/videos/:id/like', auth, wrap(async (req, res) => {
  const r = await pool.query('DELETE FROM likes WHERE user_id = $1 AND video_id = $2', [req.user.user_id, req.params.id]);
  if (r.rowCount) deltas.likes[req.params.id] = (deltas.likes[req.params.id] ?? 0) - 1;
  res.json({ liked: false, changed: Boolean(r.rowCount) });
}));

// ================================================================ comments
app.post('/videos/:id/comments', auth, wrap(async (req, res) => {
  const text = String(req.body?.text ?? '').trim();
  if (!text || text.length > 2000) throw new ApiError(400, 'BAD_COMMENT', 'text: 1-2000 characters');
  const n = await redis.incr(`crate:${req.user.user_id}:${Math.floor(Date.now() / 60_000)}`);
  await redis.expire(`crate:${req.user.user_id}:${Math.floor(Date.now() / 60_000)}`, 120);
  if (n > 20) throw new ApiError(429, 'SLOW_DOWN', 'too many comments, try again in a minute');
  const parent = req.body?.parent_id ? Number(req.body.parent_id) : null;
  const c = await withTx(pool, async (tx) => {
    const row = (await tx.query('INSERT INTO comments (video_id, user_id, parent_id, text) VALUES ($1, $2, $3, $4) RETURNING *', [req.params.id, req.user.user_id, parent, text])).rows[0];
    if (parent) await tx.query('UPDATE comments SET reply_count = reply_count + 1 WHERE comment_id = $1', [parent]);
    else row.count = (await tx.query('UPDATE videos SET comment_count = comment_count + 1 WHERE video_id = $1 RETURNING comment_count', [req.params.id])).rows[0].comment_count;
    return row;
  });
  // The count users see lives next to views/likes (metadata may be cached for minutes): monotonic set.
  if (c.count) await redis.eval("if tonumber(ARGV[1]) > tonumber(redis.call('GET', KEYS[1]) or '0') then redis.call('SET', KEYS[1], ARGV[1]) end", 1, `comments:${req.params.id}`, c.count);
  delete c.count;
  res.status(201).json(c);
}));
app.get('/videos/:id/comments', wrap(async (req, res) => {
  const limit = Math.min(Number(req.query.limit ?? 20), 50);
  const cursor = req.query.cursor ? Number(req.query.cursor) : Number.MAX_SAFE_INTEGER;
  // Keyset pagination (comment_id < cursor): page 1000 costs the same as page 1, and new comments don't shift pages.
  const rows = (await pool.query(`SELECT c.comment_id, c.text, c.reply_count, c.created_at, u.handle FROM comments c JOIN users u USING (user_id)
     WHERE c.video_id = $1 AND c.parent_id IS NULL AND c.comment_id < $2 ORDER BY c.comment_id DESC LIMIT $3`, [req.params.id, cursor, limit])).rows;
  res.json({ comments: rows, next_cursor: rows.length === limit ? rows.at(-1).comment_id : null });
}));
app.get('/comments/:id/replies', wrap(async (req, res) => {
  res.json((await pool.query(`SELECT c.comment_id, c.text, c.created_at, u.handle FROM comments c JOIN users u USING (user_id) WHERE c.parent_id = $1 ORDER BY c.comment_id`, [req.params.id])).rows);
}));

// ================================================================ discovery
app.get('/search', wrap(async (req, res) => {
  const t0 = Date.now();
  const r = await es('POST', `/${INDEX}/_search`, searchBody({ q: String(req.query.q ?? '').slice(0, 100) }));
  res.json({ took_ms: Date.now() - t0, total: r.hits.total.value, results: r.hits.hits.map((h) => ({ ...h._source, score: Number(h._score.toFixed(3)) })) });
}));
app.get('/search/suggest', wrap(async (req, res) => {
  res.json((await es('POST', `/${INDEX}/_search`, suggestBody(String(req.query.q ?? '').slice(0, 50)))).hits.hits.map((h) => h._source.title));
}));
async function playable(ids) {
  if (!ids.length) return [];
  const rows = (await pool.query(`SELECT video_id, title, channel_id FROM videos WHERE video_id = ANY($1) AND status IN ('READY', 'LIVE') AND duplicate_of IS NULL`, [ids])).rows;
  const byId = new Map(rows.map((r) => [r.video_id, r]));
  return ids.map((x) => byId.get(x)).filter(Boolean);
}
app.get('/videos/:id/next', wrap(async (req, res) => {
  const vid = req.params.id;
  const co = (await redis.zrevrange(`cowatch:${vid}`, 0, 20)).filter((x) => x !== vid);
  const out = (await playable(co)).map((v) => ({ ...v, why: 'viewers of this video also watched' }));
  if (out.length < 10) {
    const mlt = await es('POST', `/${INDEX}/_search`, { size: 10, _source: ['video_id'], query: { more_like_this: { fields: ['title', 'tags.text', 'description'], like: [{ _index: INDEX, _id: vid }], min_term_freq: 1, min_doc_freq: 1 } } }).catch(() => ({ hits: { hits: [] } }));
    const more = await playable(mlt.hits.hits.map((h) => h._source.video_id).filter((x) => x !== vid && !co.includes(x)));
    out.push(...more.map((v) => ({ ...v, why: 'similar title / tags' })));
  }
  res.json(out.slice(0, 10));
}));
app.get('/trending', wrap(async (_req, res) => {
  const w = trendingWeights();
  const key = `trending:${w[0].bucket}`;
  if (!(await redis.exists(key))) {
    await redis.zunionstore(key, w.length, ...w.map((x) => `trend:${x.bucket}`), 'WEIGHTS', ...w.map((x) => x.weight));
    await redis.expire(key, 30);
  }
  const ids = await redis.zrevrange(key, 0, 30);
  res.json((await playable(ids)).slice(0, 20));
}));

// ================================================================ live
app.post('/live/start', auth, wrap(async (req, res) => {
  const title = String(req.body?.title ?? '').trim();
  if (!title) throw new ApiError(400, 'BAD_LIVE', 'title required');
  const sid = id('live');
  const vid = id('vid');
  const key = `sk_${randomBytes(12).toString('hex')}`;
  for (const port of config.live.ports) {
    try {
      await withTx(pool, async (c) => {
        await c.query(`INSERT INTO videos (video_id, channel_id, title, description, kind, status, manifest_path) VALUES ($1, $2, $3, $4, 'LIVE', 'LIVE_PENDING', $5)`,
          [vid, req.user.user_id, title, req.body?.description ?? '', `live/${sid}/master.m3u8`]);
        await c.query(`INSERT INTO live_streams (stream_id, video_id, channel_id, stream_key, port, status) VALUES ($1, $2, $3, $4, $5, 'CREATED')`, [sid, vid, req.user.user_id, key, port]);
        await outbox(c, config.topics.live, sid, { type: 'LIVE_START', stream_id: sid });
      });
      return res.status(201).json({ stream_id: sid, video_id: vid, rtmp_url: `rtmp://${config.live.publicRtmpHost}:${port}/live`, stream_key: key,
        note: 'point your encoder (OBS / ffmpeg) at rtmp_url with stream_key' });
    } catch (e) { if (e.code !== '23505') throw e; } // port busy: try the next ingest slot
  }
  throw new ApiError(503, 'NO_INGEST_CAPACITY', 'all ingest slots are busy');
}));
app.post('/live/:id/stop', auth, wrap(async (req, res) => {
  const r = await withTx(pool, async (c) => {
    const s = (await c.query('SELECT * FROM live_streams WHERE stream_id = $1 AND channel_id = $2', [req.params.id, req.user.user_id])).rows[0];
    if (s) await outbox(c, config.topics.live, s.stream_id, { type: 'LIVE_STOP', stream_id: s.stream_id });
    return s;
  });
  if (!r) throw new ApiError(404, 'NOT_FOUND', 'stream not found');
  res.status(202).json({ stopping: true });
}));
app.get('/live/:id', wrap(async (req, res) => {
  const s = (await pool.query('SELECT stream_id, video_id, status, segments, rejected_publishers, port, started_at, ended_at FROM live_streams WHERE stream_id = $1', [req.params.id])).rows[0];
  if (!s) throw new ApiError(404, 'NOT_FOUND', 'stream not found');
  res.json(s);
}));

// ================================================================ admin / ops
app.get('/admin/videos/:id', admin, wrap(async (req, res) => {
  const v = (await pool.query('SELECT v.*, a.status AS asset_status, a.renditions, a.storyboard, a.duration_s, a.created_at AS asset_created, a.ready_at FROM videos v LEFT JOIN assets a USING (asset_id) WHERE video_id = $1', [req.params.id])).rows[0];
  if (!v) throw new ApiError(404, 'NOT_FOUND', 'not found');
  const tasks = v.asset_id ? (await pool.query('SELECT task_id, kind, rendition, status, attempts, worker, encode_ms, output FROM encode_tasks WHERE asset_id = $1 ORDER BY task_id', [v.asset_id])).rows : [];
  res.json({ ...v, tasks });
}));
app.get('/admin/stats', admin, wrap(async (_req, res) => {
  res.json({ instance: config.instanceId, meta_cache: metaStats, counters: await redis.hgetall('stats:counters') });
}));

// eslint-disable-next-line no-unused-vars
app.use((err, _req, res, _next) => {
  if (err.type === 'entity.parse.failed') return res.status(400).json({ code: 'BAD_JSON' });
  const status = err.status ?? 500;
  if (status >= 500) console.error('[api]', err);
  return res.status(status).json({ code: err.code ?? 'INTERNAL', error: status >= 500 ? 'internal error' : err.message, ...err.extra });
});
app.listen(config.port, () => console.log(`[api ${config.instanceId}] :${config.port}`));
