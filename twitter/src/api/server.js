// API: user, graph, tweet, timeline, engagement, search and notification endpoints (+ WebSocket push).
//
//   POST /users {handle, name}                        GET /users/:handle
//   POST|DELETE /users/:id/follow                      GET /users/:id/followers|following?cursor
//   POST /tweets {text, reply_to?}   DELETE /tweets/:id   GET /tweets/:id (+ thread)
//   POST /tweets/:id/retweet          POST|DELETE /tweets/:id/like
//   GET /timeline?mode=following|foryou&cursor        GET /users/:id/tweets?cursor
//   GET /search?q   GET /trends   GET /notifications   WS /ws?token=  (notifications in real time)
//
// Writes go to Cassandra / PostgreSQL, then an event to Kafka; fan-out, notifications and search
// indexing happen asynchronously in workers.
import express from 'express';
import http from 'node:http';
import { WebSocketServer } from 'ws';
import { issueToken, verifyToken } from '../shared/auth.js';
import { createCassandra, createPg, createProducer, createRedis, es, retry, withTx } from '../shared/clients.js';
import { config } from '../shared/config.js';
import { Snowflake, cmpId, decodeSnowflake, forYouScore, hashtags, idForTime, mentions } from '../shared/rules.js';
import { TweetStore } from '../shared/tweets.js';

const pool = createPg(30);
await retry('postgres', () => pool.query('SELECT 1 FROM users LIMIT 1'));
const redis = createRedis();
const sub = createRedis('redis-sub');
const cass = createCassandra();
await retry('cassandra', () => cass.connect());
const producer = await createProducer();
const ids = new Snowflake(config.machineId);
const store = new TweetStore({ cass, redis, pool });
const F = config.feed;
const app = express();
app.use(express.json({ limit: '32kb' }));
class ApiError extends Error { constructor(status, code, message) { super(message); Object.assign(this, { status, code }); } }
const wrap = (fn) => (req, res, next) => Promise.resolve(fn(req, res)).catch(next);
async function auth(req, _res, next) {
  try {
    const uid = verifyToken((req.get('authorization') ?? '').replace(/^Bearer /i, ''), config.authSecret);
    req.user = uid && (await userById(uid));
    if (!req.user) throw new ApiError(401, 'UNAUTHORIZED', 'token required');
    next();
  } catch (e) { next(e); }
}
async function userById(id) {
  const c = await redis.get(`user:${id}`);
  if (c) return JSON.parse(c);
  const u = (await pool.query('SELECT user_id, handle, name FROM users WHERE user_id = $1', [id])).rows[0];
  if (u) await redis.set(`user:${id}`, JSON.stringify(u), 'EX', 600);
  return u;
}
const emit = (topic, key, ev) => producer.send(topic, key, { ...ev, at: Date.now() });
app.get('/health', (_req, res) => res.json({ ok: true }));

// ================================================================ users & graph
app.post('/users', wrap(async (req, res) => {
  const { handle, name = handle } = req.body ?? {};
  if (!/^[a-z0-9_]{2,30}$/i.test(handle ?? '')) throw new ApiError(400, 'BAD_HANDLE', 'handle: 2-30 letters/digits/_');
  const id = ids.next();
  try { await pool.query('INSERT INTO users (user_id, handle, name) VALUES ($1, $2, $3)', [id, handle.toLowerCase(), name]); } catch (e) {
    if (e.code === '23505') throw new ApiError(409, 'TAKEN', 'handle taken');
    throw e;
  }
  res.status(201).json({ user_id: id, handle: handle.toLowerCase(), token: issueToken(id, config.authSecret) });
}));
app.get('/users/:handle', wrap(async (req, res) => {
  const u = (await pool.query('SELECT user_id, handle, name, followers_count, following_count FROM users WHERE handle = $1', [req.params.handle.toLowerCase()])).rows[0];
  if (!u) throw new ApiError(404, 'NOT_FOUND', 'no such user');
  res.json({ ...u, strategy: u.followers_count >= F.celebrityFollowers ? 'pull (celebrity)' : 'push' });
}));
app.post('/users/:id/follow', auth, wrap(async (req, res) => {
  const me = req.user.user_id; const them = req.params.id;
  if (me === them) throw new ApiError(400, 'SELF', 'cannot follow yourself');
  const added = await withTx(pool, async (c) => {
    const r = await c.query('INSERT INTO follows (follower_id, followee_id) VALUES ($1, $2) ON CONFLICT DO NOTHING', [me, them]);
    if (!r.rowCount) return null;
    await c.query('UPDATE users SET following_count = following_count + 1 WHERE user_id = $1', [me]);
    return (await c.query('UPDATE users SET followers_count = followers_count + 1 WHERE user_id = $1 RETURNING followers_count', [them])).rows[0].followers_count;
  });
  if (added !== null) {
    await redis.sadd(`following:${me}`, them);
    if (added >= F.celebrityFollowers) await redis.sadd('celebs', them); // dynamic switch: push -> pull
    await emit(config.topics.tweets, them, { type: 'FOLLOWED', follower: me, followee: them });
    await emit(config.topics.engagements, them, { type: 'FOLLOW', actor: req.user.handle, target_user: them });
  }
  res.json({ following: true, followers: added });
}));
app.delete('/users/:id/follow', auth, wrap(async (req, res) => {
  const me = req.user.user_id; const them = req.params.id;
  const left = await withTx(pool, async (c) => {
    const r = await c.query('DELETE FROM follows WHERE follower_id = $1 AND followee_id = $2', [me, them]);
    if (!r.rowCount) return null;
    await c.query('UPDATE users SET following_count = following_count - 1 WHERE user_id = $1', [me]);
    return (await c.query('UPDATE users SET followers_count = followers_count - 1 WHERE user_id = $1 RETURNING followers_count', [them])).rows[0].followers_count;
  });
  if (left !== null) {
    await redis.srem(`following:${me}`, them);
    if (left < F.celebrityFollowers) await redis.srem('celebs', them);
    await emit(config.topics.tweets, them, { type: 'UNFOLLOWED', follower: me, followee: them });
  }
  res.json({ following: false });
}));
/** Followers / following: adjacency list paged by keyset cursor (no OFFSET scans). */
app.get('/users/:id/:list(followers|following)', wrap(async (req, res) => {
  const followers = req.params.list === 'followers';
  const cursor = String(req.query.cursor ?? '');
  const limit = Math.min(Number(req.query.limit ?? 50), 200);
  const rows = (await pool.query(followers
    ? 'SELECT follower_id AS id FROM follows WHERE followee_id = $1 AND follower_id > $2 ORDER BY follower_id LIMIT $3'
    : 'SELECT followee_id AS id FROM follows WHERE follower_id = $1 AND followee_id > $2 ORDER BY followee_id LIMIT $3', [req.params.id, cursor, limit])).rows;
  res.json({ users: rows.map((r) => r.id), next_cursor: rows.length === limit ? rows.at(-1).id : null });
}));

// ================================================================ tweets
app.post('/tweets', auth, wrap(async (req, res) => {
  const text = String(req.body?.text ?? '').trim();
  if (!text || [...text].length > 280) throw new ApiError(400, 'BAD_TWEET', 'text: 1-280 characters');
  const replyTo = req.body?.reply_to ? String(req.body.reply_to) : null;
  let parent = null;
  if (replyTo) { parent = (await store.raw([replyTo])).get(replyTo); if (!parent || parent.deleted) throw new ApiError(404, 'NOT_FOUND', 'replied-to tweet not found'); }
  const t = { tweet_id: ids.next(), user_id: req.user.user_id, handle: req.user.handle, text, kind: replyTo ? 'REPLY' : 'TWEET', parent_id: replyTo };
  await store.insert(t);
  await emit(config.topics.tweets, t.user_id, { type: 'TWEET_CREATED', tweet: t, hashtags: hashtags(text) });
  if (parent) {
    await redis.hincrby(`stats:${replyTo}`, 'replies', 1);
    await emit(config.topics.engagements, parent.user_id, { type: 'REPLY', actor: req.user.handle, target_user: parent.user_id, tweet_id: replyTo });
  }
  for (const h of mentions(text)) {
    const u = (await pool.query('SELECT user_id FROM users WHERE handle = $1', [h])).rows[0];
    if (u) await emit(config.topics.engagements, u.user_id, { type: 'MENTION', actor: req.user.handle, target_user: u.user_id, tweet_id: t.tweet_id });
  }
  res.status(201).json({ ...t, created_at: decodeSnowflake(t.tweet_id).ms });
}));
app.post('/tweets/:id/retweet', auth, wrap(async (req, res) => {
  const orig = (await store.raw([req.params.id])).get(req.params.id);
  if (!orig || orig.deleted) throw new ApiError(404, 'NOT_FOUND', 'tweet not found');
  const target = orig.kind === 'RETWEET' ? orig.parent_id : orig.tweet_id; // retweeting a retweet points at the original
  const rid = ids.next();
  const r = await pool.query('INSERT INTO retweets (tweet_id, user_id, retweet_id) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING', [target, req.user.user_id, rid]);
  if (!r.rowCount) throw new ApiError(409, 'ALREADY', 'already retweeted');
  const t = { tweet_id: rid, user_id: req.user.user_id, handle: req.user.handle, text: null, kind: 'RETWEET', parent_id: target }; // a pointer, no copy
  await store.insert(t);
  await redis.hincrby(`stats:${target}`, 'retweets', 1);
  await emit(config.topics.tweets, t.user_id, { type: 'TWEET_CREATED', tweet: t, hashtags: [] });
  const o = (await store.raw([target])).get(target);
  await emit(config.topics.engagements, o.user_id, { type: 'RETWEET', actor: req.user.handle, target_user: o.user_id, tweet_id: target });
  res.status(201).json(t);
}));
app.delete('/tweets/:id', auth, wrap(async (req, res) => {
  const t = (await store.raw([req.params.id])).get(req.params.id);
  if (!t || t.user_id !== req.user.user_id) throw new ApiError(404, 'NOT_FOUND', 'not your tweet');
  await store.markDeleted(t.tweet_id);
  await emit(config.topics.tweets, t.user_id, { type: 'TWEET_DELETED', tweet_id: t.tweet_id });
  res.json({ deleted: true });
}));
app.get('/tweets/:id', wrap(async (req, res) => {
  const [t] = await store.hydrate([req.params.id]);
  if (!t) throw new ApiError(404, 'NOT_FOUND', 'tweet not found');
  res.json({ ...t, thread: await store.hydrate(await store.replyIds(t.tweet_id)) });
}));
app.post('/tweets/:id/like', auth, wrap(async (req, res) => {
  const t = (await store.raw([req.params.id])).get(req.params.id);
  if (!t || t.deleted) throw new ApiError(404, 'NOT_FOUND', 'tweet not found');
  const liked = await withTx(pool, async (c) => {
    const r = await c.query('INSERT INTO likes (tweet_id, user_id) VALUES ($1, $2) ON CONFLICT DO NOTHING', [t.tweet_id, req.user.user_id]);
    if (!r.rowCount) return false;
    // one of N counter rows, at random: concurrent likes on a viral tweet don't wait for one row lock
    await c.query(`INSERT INTO like_counter (tweet_id, shard, n) VALUES ($1, $2, 1) ON CONFLICT (tweet_id, shard) DO UPDATE SET n = like_counter.n + 1`,
      [t.tweet_id, Math.floor(Math.random() * config.likeShards)]);
    return true;
  });
  if (liked) {
    await redis.hincrby(`aff:${req.user.user_id}`, t.user_id, 1); // affinity: you engage with this author
    await emit(config.topics.engagements, t.user_id, { type: 'LIKE', actor: req.user.handle, target_user: t.user_id, tweet_id: t.tweet_id });
  }
  res.json({ liked: true, changed: liked });
}));
app.delete('/tweets/:id/like', auth, wrap(async (req, res) => {
  const removed = await withTx(pool, async (c) => {
    const r = await c.query('DELETE FROM likes WHERE tweet_id = $1 AND user_id = $2', [req.params.id, req.user.user_id]);
    if (r.rowCount) await c.query(`INSERT INTO like_counter (tweet_id, shard, n) VALUES ($1, $2, -1) ON CONFLICT (tweet_id, shard) DO UPDATE SET n = like_counter.n - 1`,
      [req.params.id, Math.floor(Math.random() * config.likeShards)]);
    return r.rowCount > 0;
  });
  res.json({ liked: false, changed: removed });
}));

// ================================================================ timelines
/** Feed gap: no cached timeline (new / long-inactive user, evicted) -> rebuild by PULLING recent tweets. */
async function ensureTimeline(uid) {
  if (await redis.exists(`tlbuilt:${uid}`)) return false;
  const followees = (await pool.query('SELECT followee_id FROM follows WHERE follower_id = $1', [uid])).rows.map((r) => r.followee_id);
  const celebs = new Set(await redis.smembers('celebs'));
  const since = idForTime(Date.now() - F.rebuildDays * 86_400_000);
  const m = redis.multi().del(`tl:${uid}`);
  let n = 0;
  for (const f of [...followees.filter((x) => !celebs.has(x)), uid]) {
    for (const id of await store.userTweetIds(f, { after: since, limit: 100 })) { m.zadd(`tl:${uid}`, decodeSnowflake(id).ms, id); n++; }
  }
  m.zremrangebyrank(`tl:${uid}`, 0, -(F.timelineSize + 1)).set(`tlbuilt:${uid}`, '1', 'EX', 7 * 86_400);
  await m.exec();
  return { rebuilt: n };
}
/** Following timeline: pushed ids (Redis) + pulled celebrity tweets, merged newest first. */
async function followingIds(uid, cursor, limit) {
  const maxScore = cursor ? decodeSnowflake(cursor).ms : '+inf';
  const pushed = (await redis.zrevrangebyscore(`tl:${uid}`, maxScore, '-inf', 'LIMIT', 0, limit * 3)).filter((id) => !cursor || cmpId(id, cursor) < 0);
  const celebs = await redis.sinter(`following:${uid}`, 'celebs');
  const pulled = (await Promise.all(celebs.map((c) => store.userTweetIds(c, { before: cursor, limit })))).flat();
  return { ids: [...new Set([...pushed, ...pulled])].sort((a, b) => cmpId(b, a)).slice(0, limit), pulledFrom: celebs.length };
}
app.get('/timeline', auth, wrap(async (req, res) => {
  const uid = req.user.user_id;
  const rebuilt = await ensureTimeline(uid);
  if (req.query.mode === 'foryou') {
    // Stage 1 - candidate generation (cheap): recent tweets from the following timeline + celebrities.
    const { ids: cand } = await followingIds(uid, null, F.forYouCandidates);
    const tweets = (await store.hydrate(cand)).filter((t) => Date.now() - t.created_at < 48 * 3600_000);
    // Stage 2 - scoring (expensive model, here a weighted formula) on ~300 candidates, not everything.
    const aff = await redis.hgetall(`aff:${uid}`);
    const scored = tweets.map((t) => {
      const o = t.original && !t.original.unavailable ? t.original : t;
      return { ...t, score: forYouScore({ likes: o.likes, retweets: o.retweets, replies: o.replies, ageMs: Date.now() - t.created_at, affinity: Number(aff[o.user_id] ?? 0), isReply: t.kind === 'REPLY' }) };
    }).sort((a, b) => b.score - a.score);
    const offset = Number(req.query.cursor ?? 0);
    const page = scored.slice(offset, offset + F.pageSize);
    return res.json({ mode: 'foryou', candidates: tweets.length, tweets: page, next_cursor: offset + F.pageSize < scored.length ? String(offset + F.pageSize) : null });
  }
  const cursor = req.query.cursor ? String(req.query.cursor) : null;
  const { ids: page, pulledFrom } = await followingIds(uid, cursor, F.pageSize);
  const tweets = await store.hydrate(page);
  return res.json({ mode: 'following', rebuilt: rebuilt || undefined, pulled_from_celebrities: pulledFrom, tweets, next_cursor: page.length === F.pageSize ? page.at(-1) : null });
}));
app.get('/users/:id/tweets', wrap(async (req, res) => {
  const page = await store.userTweetIds(req.params.id, { before: req.query.cursor, limit: F.pageSize });
  res.json({ tweets: await store.hydrate(page), next_cursor: page.length === F.pageSize ? page.at(-1) : null });
}));

// ================================================================ search, trends, notifications
app.get('/search', wrap(async (req, res) => {
  const q = String(req.query.q ?? '').slice(0, 100);
  const tag = q.startsWith('#') ? q.slice(1).toLowerCase() : null;
  const r = await es('POST', '/tweets/_search', { size: 20, query: { function_score: {
    query: tag ? { term: { hashtags: tag } } : { multi_match: { query: q, fields: ['text', 'handle^2'], fuzziness: 'AUTO' } },
    functions: [{ gauss: { created_at: { origin: 'now', scale: '1d', decay: 0.5 } } }], boost_mode: 'multiply' } } });
  res.json({ total: r.hits.total.value, tweets: await store.hydrate(r.hits.hits.map((h) => h._source.tweet_id)) });
}));
app.get('/trends', wrap(async (_req, res) => {
  const now = Math.floor(Date.now() / 60_000);
  const keys = Array.from({ length: config.trends.windowMinutes }, (_, i) => `trend:${now - i}`);
  await redis.zunionstore('trends:now', keys.length, ...keys);
  const top = await redis.zrevrange('trends:now', 0, 9, 'WITHSCORES');
  const out = [];
  for (let i = 0; i < top.length; i += 2) out.push({ hashtag: `#${top[i]}`, tweets: Number(top[i + 1]) });
  res.json(out);
}));
app.get('/notifications', auth, wrap(async (req, res) => {
  res.json((await pool.query('SELECT kind, priority, text, tweet_id, created_at FROM notifications WHERE user_id = $1 ORDER BY id DESC LIMIT 50', [req.user.user_id])).rows);
}));
app.get('/admin/stats', wrap(async (_req, res) => res.json({ fanout: await redis.hgetall('stats:fanout'), celebrities: await redis.smembers('celebs') })));

// eslint-disable-next-line no-unused-vars
app.use((err, _req, res, _next) => {
  const status = err.status ?? 500;
  if (status >= 500) console.error('[api]', err);
  res.status(status).json({ code: err.code ?? 'INTERNAL', error: status >= 500 ? 'internal error' : err.message });
});

// ================================================================ real-time push (WebSocket)
const server = http.createServer(app);
const sockets = new Map();
new WebSocketServer({ server, path: '/ws' }).on('connection', (ws, req) => {
  const uid = verifyToken(new URL(req.url, 'http://x').searchParams.get('token'), config.authSecret);
  if (!uid) return ws.close(4001);
  if (!sockets.has(uid)) sockets.set(uid, new Set());
  sockets.get(uid).add(ws);
  ws.on('close', () => sockets.get(uid)?.delete(ws));
  return undefined;
});
await sub.psubscribe('notify:*');
sub.on('pmessage', (_p, ch, msg) => { for (const ws of sockets.get(ch.slice(7)) ?? []) ws.send(msg); });
server.listen(config.port, () => console.log(`[api] :${config.port}`));
