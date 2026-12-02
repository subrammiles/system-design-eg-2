// API: users & follow graph, media upload, posts, feed, likes/comments, stories, explore/suggestions.
//
//   POST /users                         POST|DELETE /users/:id/follow      GET /users/:handle (mutuals)
//   POST /close-friends/:id
//   POST /media   (raw image/jpeg or video/mp4 body) -> original to object storage -> processing
//   GET  /media/:id                     POST /posts {media_id, caption}    GET /posts/:id
//   GET  /feed?cursor                   ranked; each item has CDN URLs per size, a BlurHash and a viewport hint
//   POST /posts/:id/like  POST|GET /posts/:id/comments
//   POST /stories {media_id}  GET /stories/tray  GET /stories/:userId (marks viewed)
//   GET  /explore  GET /suggested       (precomputed by the offline recommendation job)
import express from 'express';
import { randomBytes } from 'node:crypto';
import { issueToken, verifyToken } from '../shared/auth.js';
import { createPg, createProducer, createRedis, createS3, retry, s3Put, withTx } from '../shared/clients.js';
import { config } from '../shared/config.js';
import { feedScore, mutuals, storyTray, viewportHints } from '../shared/rules.js';

const pool = createPg(20);
await retry('postgres', () => pool.query('SELECT 1 FROM users LIMIT 1'));
const redis = createRedis();
const s3 = createS3();
const producer = await createProducer();
const F = config.feed;
const id = (p) => `${p}_${randomBytes(6).toString('hex')}`;
const app = express();
class ApiError extends Error { constructor(status, code, message) { super(message); Object.assign(this, { status, code }); } }
const wrap = (fn) => (req, res, next) => Promise.resolve(fn(req, res)).catch(next);
async function auth(req, _res, next) {
  try {
    const uid = verifyToken((req.get('authorization') ?? '').replace(/^Bearer /i, ''), config.authSecret);
    req.user = uid && (await pool.query('SELECT user_id, handle FROM users WHERE user_id = $1', [uid])).rows[0];
    if (!req.user) throw new ApiError(401, 'UNAUTHORIZED', 'token required');
    next();
  } catch (e) { next(e); }
}
app.get('/health', (_req, res) => res.json({ ok: true }));

// ================================================================ users & interest graph
app.post('/users', express.json(), wrap(async (req, res) => {
  const handle = String(req.body?.handle ?? '').toLowerCase();
  if (!/^[a-z0-9_.]{2,30}$/.test(handle)) throw new ApiError(400, 'BAD_HANDLE', 'bad handle');
  const uid = id('u');
  await pool.query('INSERT INTO users (user_id, handle, name) VALUES ($1, $2, $3)', [uid, handle, req.body?.name ?? handle]);
  res.status(201).json({ user_id: uid, handle, token: issueToken(uid, config.authSecret) });
}));
app.post('/users/:id/follow', auth, wrap(async (req, res) => {
  const n = await withTx(pool, async (c) => {
    const r = await c.query('INSERT INTO follows (follower_id, followee_id) VALUES ($1, $2) ON CONFLICT DO NOTHING', [req.user.user_id, req.params.id]);
    if (!r.rowCount) return null;
    await c.query('UPDATE users SET following_count = following_count + 1 WHERE user_id = $1', [req.user.user_id]);
    return (await c.query('UPDATE users SET followers_count = followers_count + 1 WHERE user_id = $1 RETURNING followers_count', [req.params.id])).rows[0].followers_count;
  });
  if (n !== null) {
    await redis.sadd(`following:${req.user.user_id}`, req.params.id);
    if (n >= F.celebrityFollowers) await redis.sadd('celebs', req.params.id);
  }
  res.json({ following: true });
}));
app.post('/close-friends/:id', auth, wrap(async (req, res) => {
  await pool.query('INSERT INTO close_friends (user_id, friend_id) VALUES ($1, $2) ON CONFLICT DO NOTHING', [req.user.user_id, req.params.id]);
  res.json({ close_friend: true });
}));
app.get('/users/:handle', auth, wrap(async (req, res) => {
  const u = (await pool.query('SELECT user_id, handle, followers_count, following_count FROM users WHERE handle = $1', [req.params.handle])).rows[0];
  if (!u) throw new ApiError(404, 'NOT_FOUND', 'no such user');
  const iFollow = (await pool.query('SELECT followee_id FROM follows WHERE follower_id = $1', [req.user.user_id])).rows.map((r) => r.followee_id);
  const theirFollowers = (await pool.query('SELECT follower_id FROM follows WHERE followee_id = $1', [u.user_id])).rows.map((r) => r.follower_id);
  const m = mutuals(iFollow, theirFollowers);
  const names = (await pool.query('SELECT handle FROM users WHERE user_id = ANY($1) LIMIT 3', [m])).rows.map((r) => r.handle);
  res.json({ ...u, you_follow: iFollow.includes(u.user_id), follows_you: theirFollowers.length > 0 && (await pool.query('SELECT 1 FROM follows WHERE follower_id = $1 AND followee_id = $2', [u.user_id, req.user.user_id])).rowCount > 0,
    mutuals: m.length, followed_by: names });
}));

// ================================================================ media & posts
app.post('/media', auth, express.raw({ type: ['image/*', 'video/*'], limit: '30mb' }), wrap(async (req, res) => {
  const type = req.get('content-type');
  if (!/^(image\/(jpeg|png)|video\/mp4)$/.test(type) || !req.body?.length) throw new ApiError(400, 'BAD_MEDIA', 'send image/jpeg, image/png or video/mp4 bytes');
  const mid = id('m');
  const kind = type.startsWith('video') ? 'VIDEO' : 'PHOTO';
  const key = `${mid}/original.${type.split('/')[1]}`;
  await s3Put(s3, config.s3.uploads, key, req.body, type);
  await pool.query(`INSERT INTO media (media_id, owner_id, kind, status, original_key, bytes) VALUES ($1, $2, $3, 'PROCESSING', $4, $5)`, [mid, req.user.user_id, kind, key, req.body.length]);
  await producer.send(config.topics.media, mid, { type: 'MEDIA_UPLOADED', media_id: mid, kind, key });
  res.status(202).json({ media_id: mid, status: 'PROCESSING' });
}));
const mediaView = (m) => ({ media_id: m.media_id, kind: m.kind, status: m.status, blurhash: m.blurhash, width: m.width, height: m.height,
  urls: m.variants ? Object.fromEntries(Object.entries(m.variants).map(([k, v]) => [k, `${config.cdnUrl}/media/${v}`])) : null });
app.get('/media/:id', wrap(async (req, res) => {
  const m = (await pool.query('SELECT * FROM media WHERE media_id = $1', [req.params.id])).rows[0];
  if (!m) throw new ApiError(404, 'NOT_FOUND', 'no such media');
  res.json(mediaView(m));
}));
app.post('/posts', auth, express.json(), wrap(async (req, res) => {
  const m = (await pool.query('SELECT * FROM media WHERE media_id = $1 AND owner_id = $2', [req.body?.media_id, req.user.user_id])).rows[0];
  if (!m) throw new ApiError(404, 'NOT_FOUND', 'media not found');
  if (m.status !== 'READY') throw new ApiError(409, 'MEDIA_PROCESSING', 'media is still being processed');
  const pid = id('p');
  const kind = m.kind === 'VIDEO' ? 'REEL' : 'PHOTO';
  await pool.query('INSERT INTO posts (post_id, user_id, media_id, kind, caption) VALUES ($1, $2, $3, $4, $5)', [pid, req.user.user_id, m.media_id, kind, String(req.body?.caption ?? '').slice(0, 2200)]);
  await producer.send(config.topics.posts, req.user.user_id, { type: 'POST_CREATED', post_id: pid, user_id: req.user.user_id, at: Date.now() });
  res.status(201).json({ post_id: pid, kind });
}));

async function likeCounts(ids) {
  if (!ids.length) return new Map();
  const pipe = redis.pipeline();
  for (const p of ids) for (let s = 0; s < config.likeShards; s++) pipe.get(`likes:${p}:${s}`);
  const r = await pipe.exec();
  return new Map(ids.map((p, i) => [p, r.slice(i * config.likeShards, (i + 1) * config.likeShards).reduce((x, [, v]) => x + Number(v ?? 0), 0)]));
}
async function hydrate(ids) {
  if (!ids.length) return [];
  const rows = (await pool.query(`SELECT p.*, u.handle, m.kind AS media_kind, m.status, m.variants, m.blurhash, m.width, m.height, m.media_id,
      (SELECT count(*)::int FROM comments c WHERE c.post_id = p.post_id) AS comments
    FROM posts p JOIN users u USING (user_id) JOIN media m USING (media_id) WHERE p.post_id = ANY($1)`, [ids])).rows;
  const likes = await likeCounts(ids);
  const by = new Map(rows.map((r) => [r.post_id, { post_id: r.post_id, user_id: r.user_id, handle: r.handle, kind: r.kind, caption: r.caption,
    created_at: r.created_at, likes: likes.get(r.post_id) ?? 0, comments: r.comments, media: mediaView(r) }]));
  return ids.map((x) => by.get(x)).filter(Boolean);
}
app.get('/posts/:id', wrap(async (req, res) => {
  const [p] = await hydrate([req.params.id]);
  if (!p) throw new ApiError(404, 'NOT_FOUND', 'no such post');
  res.json(p);
}));
app.post('/posts/:id/like', auth, wrap(async (req, res) => {
  const p = (await pool.query('SELECT user_id FROM posts WHERE post_id = $1', [req.params.id])).rows[0];
  if (!p) throw new ApiError(404, 'NOT_FOUND', 'no such post');
  const r = await pool.query('INSERT INTO likes (post_id, user_id) VALUES ($1, $2) ON CONFLICT DO NOTHING', [req.params.id, req.user.user_id]);
  if (r.rowCount) {
    // sharded counter: a viral post's likes land on 16 keys (16 Redis Cluster slots), not one hot key
    await redis.multi().incr(`likes:${req.params.id}:${Math.floor(Math.random() * config.likeShards)}`).hincrby(`aff:${req.user.user_id}`, p.user_id, 1).exec();
  }
  res.json({ liked: true, changed: r.rowCount > 0 });
}));
app.post('/posts/:id/comments', auth, express.json(), wrap(async (req, res) => {
  const p = (await pool.query('SELECT user_id FROM posts WHERE post_id = $1', [req.params.id])).rows[0];
  if (!p) throw new ApiError(404, 'NOT_FOUND', 'no such post');
  const c = (await pool.query('INSERT INTO comments (post_id, user_id, text) VALUES ($1, $2, $3) RETURNING id, created_at', [req.params.id, req.user.user_id, String(req.body?.text ?? '').slice(0, 2200)])).rows[0];
  await redis.hincrby(`aff:${req.user.user_id}`, p.user_id, 3);
  res.status(201).json(c);
}));
app.get('/posts/:id/comments', wrap(async (req, res) => {
  res.json((await pool.query('SELECT c.id, c.text, u.handle, c.created_at FROM comments c JOIN users u USING (user_id) WHERE post_id = $1 ORDER BY id', [req.params.id])).rows);
}));

// ================================================================ feed
app.get('/feed', auth, wrap(async (req, res) => {
  const uid = req.user.user_id;
  // Stage 1 - candidates: pushed post ids (precomputed timeline) + celebrities pulled at read time
  const pushed = await redis.zrevrange(`tl:${uid}`, 0, F.size - 1);
  const celebs = await redis.sinter(`following:${uid}`, 'celebs');
  const pulled = celebs.length ? (await pool.query(`SELECT post_id FROM posts WHERE user_id = ANY($1) AND created_at > now() - interval '7 days' ORDER BY created_at DESC LIMIT 200`, [celebs])).rows.map((r) => r.post_id) : [];
  const cands = await hydrate([...new Set([...pushed, ...pulled])]);
  // Stage 2 - score each candidate: P(engage) from engagement, relationship, content type, recency
  const aff = await redis.hgetall(`aff:${uid}`);
  const ranked = cands.map((p) => ({ ...p, score: feedScore({ likes: p.likes, comments: p.comments, affinity: Number(aff[p.user_id] ?? 0), ageMs: Date.now() - new Date(p.created_at).getTime(), kind: p.kind }) }))
    .sort((a, b) => b.score - a.score);
  const offset = Number(req.query.cursor ?? 0);
  const page = ranked.slice(offset, offset + F.pageSize);
  const hints = viewportHints(page.length, F);
  res.json({
    candidates: cands.length, pulled_from_celebrities: celebs.length,
    posts: page.map((p, i) => ({ ...p, load: hints[i],
      // placeholder rows carry no image URL yet - only the BlurHash; the client asks again as they scroll in
      media: hints[i] === 'placeholder' ? { ...p.media, urls: null } : hints[i] === 'prefetch' ? { ...p.media, urls: { thumb: p.media.urls?.thumb } } : p.media })),
    next_cursor: offset + F.pageSize < ranked.length ? String(offset + F.pageSize) : null,
  });
}));

// ================================================================ stories (24 h)
app.post('/stories', auth, express.json(), wrap(async (req, res) => {
  const m = (await pool.query(`SELECT media_id FROM media WHERE media_id = $1 AND owner_id = $2 AND status = 'READY'`, [req.body?.media_id, req.user.user_id])).rows[0];
  if (!m) throw new ApiError(409, 'MEDIA_NOT_READY', 'media not found or still processing');
  const expires = Date.now() + config.stories.ttlSeconds * 1000;
  // a sorted set scored by expiry + a key TTL: stories vanish on their own
  await redis.multi().zadd(`stories:${req.user.user_id}`, expires, m.media_id).expire(`stories:${req.user.user_id}`, config.stories.ttlSeconds).exec();
  res.status(201).json({ media_id: m.media_id, expires_at: new Date(expires) });
}));
async function activeStories(uid) {
  await redis.zremrangebyscore(`stories:${uid}`, '-inf', Date.now());
  return redis.zrange(`stories:${uid}`, 0, -1, 'WITHSCORES');
}
app.get('/stories/tray', auth, wrap(async (req, res) => {
  const uid = req.user.user_id;
  const followees = await redis.smembers(`following:${uid}`);
  const withStories = [];
  const latest = {};
  for (const f of followees) {
    const s = await activeStories(f);
    if (s.length) { withStories.push(f); latest[f] = Number(s.at(-1)); }
  }
  const close = new Set((await pool.query('SELECT friend_id FROM close_friends WHERE user_id = $1', [uid])).rows.map((r) => r.friend_id));
  const order = storyTray(withStories, { closeFriends: close, affinity: Object.fromEntries(Object.entries(await redis.hgetall(`aff:${uid}`)).map(([k, v]) => [k, Number(v)])), latest });
  const handles = new Map((await pool.query('SELECT user_id, handle FROM users WHERE user_id = ANY($1)', [order])).rows.map((r) => [r.user_id, r.handle]));
  const seen = new Set(await redis.smembers(`seen-stories:${uid}`));
  res.json(order.map((a) => ({ user_id: a, handle: handles.get(a), close_friend: close.has(a), seen: seen.has(a) })));
}));
app.get('/stories/:userId', auth, wrap(async (req, res) => {
  const s = await activeStories(req.params.userId);
  if (!s.length) throw new ApiError(404, 'NO_STORIES', 'no active stories');
  await redis.multi().sadd(`seen-stories:${req.user.user_id}`, req.params.userId).hincrby(`aff:${req.user.user_id}`, req.params.userId, 1).exec();
  const media = (await pool.query('SELECT * FROM media WHERE media_id = ANY($1)', [s.filter((_, i) => i % 2 === 0)])).rows;
  res.json(media.map((m) => ({ ...mediaView(m), expires_at: new Date(Number(s[s.indexOf(m.media_id) + 1])) })));
}));

// ================================================================ recommendations (served from the offline job's output)
app.get('/suggested', auth, wrap(async (req, res) => {
  const ids = JSON.parse((await redis.get(`suggest:${req.user.user_id}`)) ?? '[]');
  const rows = (await pool.query('SELECT user_id, handle FROM users WHERE user_id = ANY($1)', [ids])).rows;
  const by = new Map(rows.map((r) => [r.user_id, r]));
  res.json({ computed_at: await redis.get('recs:computed_at'), accounts: ids.map((x) => by.get(x)).filter(Boolean) });
}));
app.get('/explore', auth, wrap(async (req, res) => {
  res.json({ posts: await hydrate(JSON.parse((await redis.get(`explore:${req.user.user_id}`)) ?? '[]')) });
}));
app.post('/admin/recs/run', wrap(async (_req, res) => { await redis.publish('recs:run', '1'); res.status(202).json({ queued: true }); }));

// eslint-disable-next-line no-unused-vars
app.use((err, _req, res, _next) => {
  const status = err.status ?? 500;
  if (status >= 500) console.error('[api]', err);
  res.status(status).json({ code: err.code ?? 'INTERNAL', error: status >= 500 ? 'internal error' : err.message });
});
app.listen(config.port, () => console.log(`[api] :${config.port}`));
