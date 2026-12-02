// API: users, friendships (state machine -> FRIEND edges), mutual friends (Bloom prefilter), PYMK,
// pages, posts with privacy audiences, shares (pointers), likes (sharded counts), comments (observer
// subscriptions), two-stage EdgeRank feed with cache + fallback, notifications.
//
//   POST /users {handle, city, phone}   POST /contacts {phones}
//   POST /friends/:id {action: request|accept|reject|unfriend|block|unblock}   GET /friends
//   POST /mutuals {ids}   GET /pymk
//   POST /pages {name}  POST /pages/:id/follow
//   POST /posts {type, text, audience, page_id?}   GET /posts/:id   DELETE /posts/:id
//   POST /posts/:id/share {text, audience}   POST /posts/:id/like   POST /posts/:id/comments {text}
//   GET  /feed?cursor   GET /notifications   GET /admin/stats
import express from 'express';
import { createHash } from 'node:crypto';
import { issueToken, verifyToken } from '../shared/auth.js';
import { createPg, createProducer, createRedis, retry } from '../shared/clients.js';
import { config } from '../shared/config.js';
import { Bloom, CONTENT_WEIGHT, TransitionError, candidateScore, canSee, edgeRank, pair, pymk, transition } from '../shared/rules.js';
import { Tao } from '../shared/tao.js';

const pool = createPg(30);
await retry('postgres', () => pool.query('SELECT 1 FROM objects LIMIT 1'));
const redis = createRedis();
const producer = await createProducer();
const tao = new Tao(pool, redis);
const app = express();
app.use(express.json());
class ApiError extends Error { constructor(status, code, message) { super(message); Object.assign(this, { status, code }); } }
const wrap = (fn) => (req, res, next) => Promise.resolve(fn(req, res)).catch(next);
const hashPhone = (p) => createHash('sha256').update(String(p).replace(/\D/g, '')).digest('hex');
async function auth(req, _res, next) {
  try {
    const uid = verifyToken((req.get('authorization') ?? '').replace(/^Bearer /i, ''), config.authSecret);
    req.user = uid && (await tao.obj(uid));
    if (!req.user || req.user.otype !== 'USER') throw new ApiError(401, 'UNAUTHORIZED', 'token required');
    next();
  } catch (e) { next(e); }
}
const emit = (key, e) => producer.send(config.topics.events, key, { ...e, at: Date.now() });
app.get('/health', (_req, res) => res.json({ ok: true }));

// ================================================================ users
app.post('/users', wrap(async (req, res) => {
  const b = req.body ?? {};
  const u = await tao.write(async (w) => {
    const o = await w.objAdd('USER', { handle: String(b.handle), name: b.name ?? b.handle, city: b.city ?? null });
    if (b.phone) await w.c.query('INSERT INTO phones (phone_hash, user_id) VALUES ($1, $2)', [hashPhone(b.phone), o.id]);
    return o;
  });
  res.status(201).json({ user_id: u.id, handle: u.handle, token: issueToken(u.id, config.authSecret) });
}));
app.post('/contacts', auth, wrap(async (req, res) => {
  const hashes = (req.body?.phones ?? []).map(hashPhone); // only hashes are stored
  await pool.query('INSERT INTO contacts (user_id, phone_hash) SELECT $1, unnest($2::text[]) ON CONFLICT DO NOTHING', [req.user.id, hashes]);
  await redis.del(`pymk:${req.user.id}`);
  res.json({ uploaded: hashes.length });
}));

// ================================================================ friendships (undirected: both edges or neither)
const dropDerived = (...users) => redis.del(...users.flatMap((u) => [`bloom:${u}`, `pymk:${u}`, `feed:${u}`]));
app.post('/friends/:id', auth, wrap(async (req, res) => {
  const me = req.user.id; const other = req.params.id;
  if (me === other) throw new ApiError(400, 'SELF', 'cannot friend yourself');
  if ((await tao.obj(other))?.otype !== 'USER') throw new ApiError(404, 'NOT_FOUND', 'no such person');
  const [lo, hi] = pair(me, other);
  const action = String(req.body?.action ?? 'request');
  let out;
  for (let attempt = 0; ; attempt++) {
    try {
      out = await tao.write(async (w) => {
        const row = (await w.c.query('SELECT status, requester FROM friendships WHERE user_lo = $1 AND user_hi = $2 FOR UPDATE', [lo, hi])).rows[0] ?? null;
        const next = transition(row, action, me);
        const changed = next.status !== (row?.status ?? null) || next.requester !== (row?.requester ?? null);
        if (!changed) return { ...next, changed };
        if (!row) {
          const ins = await w.c.query('INSERT INTO friendships (user_lo, user_hi, status, requester) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING', [lo, hi, next.status, next.requester]);
          if (!ins.rowCount) throw Object.assign(new Error('raced'), { raced: true });
        } else if (next.status === null) await w.c.query('DELETE FROM friendships WHERE user_lo = $1 AND user_hi = $2', [lo, hi]);
        else await w.c.query('UPDATE friendships SET status = $3, requester = $4, updated_at = now() WHERE user_lo = $1 AND user_hi = $2', [lo, hi, next.status, next.requester]);
        // the friendship row and BOTH directed FRIEND edges commit together (TAO writes the inverse edge)
        if (next.status === 'ACCEPTED') await w.assocAdd(me, 'FRIEND', other);
        if (row?.status === 'ACCEPTED') await w.assocDel(me, 'FRIEND', other);
        if (next.status === 'BLOCKED') await w.assocAdd(me, 'BLOCKS', other).then(() => w.assocAdd(other, 'BLOCKS', me));
        if (row?.status === 'BLOCKED') { await w.assocDel(me, 'BLOCKS', other); await w.assocDel(other, 'BLOCKS', me); }
        return { ...next, changed };
      });
      break;
    } catch (e) {
      if (e.raced && attempt < 3) continue;
      if (e instanceof TransitionError) throw new ApiError(409, e.code, e.message);
      throw e;
    }
  }
  if (out.changed) {
    await dropDerived(me, other);
    if (out.event) await emit(lo, { type: out.event, target: out.event === 'FRIEND_REQUEST' ? other : out.requester, actor: me, actor_name: req.user.handle });
  }
  res.json({ status: out.status, changed: out.changed });
}));
app.get('/friends', auth, wrap(async (req, res) => {
  const ids = await tao.assocIds(req.user.id, 'FRIEND');
  const objs = await tao.objGet(ids);
  res.json(ids.map((i) => ({ user_id: i, handle: objs.get(i)?.handle })));
}));

// ================================================================ mutual friends: Bloom filter prefilter, then the exact join
async function bloomOf(uid) {
  const buf = await redis.getBuffer(`bloom:${uid}`);
  if (buf) return Bloom.deserialize(buf);
  const friends = await tao.assocIds(uid, 'FRIEND');
  const b = Bloom.forCapacity(Math.max(friends.length, 16), config.bloom.fpr);
  for (const f of friends) b.add(f);
  await redis.set(`bloom:${uid}`, b.serialize(), 'EX', 3600);
  return b;
}
app.post('/mutuals', auth, wrap(async (req, res) => {
  const me = req.user.id;
  const ids = (req.body?.ids ?? []).slice(0, 2000);
  const bloom = await bloomOf(me);
  const lists = await tao.assocRangeMany(ids, 'FRIEND');
  const stats = { checked: ids.length, skipped_by_bloom: 0, exact_joins: 0, false_positive_joins: 0, bloom_bytes: bloom.bits.length + 8 };
  const counts = {};
  for (const x of ids) {
    // their friends that are PROBABLY my friends; none => definitely no mutual friend, skip the join
    if (!lists.get(x).some((f) => bloom.has(f.id2))) { counts[x] = 0; stats.skipped_by_bloom++; continue; }
    stats.exact_joins++;
    counts[x] = Number((await pool.query(`SELECT count(*)::int AS n FROM assocs a JOIN assocs b ON a.id2 = b.id2
      WHERE a.id1 = $1 AND a.atype = 'FRIEND' AND b.id1 = $2 AND b.atype = 'FRIEND'`, [me, x])).rows[0].n);
    if (!counts[x]) stats.false_positive_joins++;
  }
  res.json({ counts, stats });
}));

// ================================================================ People You May Know
app.get('/pymk', auth, wrap(async (req, res) => {
  const me = req.user.id;
  const hit = await redis.get(`pymk:${me}`);
  if (hit) return res.json({ ...JSON.parse(hit), cached: true });
  const friends = new Set(await tao.assocIds(me, 'FRIEND'));
  const friendsOf = new Map([...(await tao.assocRangeMany([...friends], 'FRIEND'))].map(([k, v]) => [k, new Set(v.map((x) => x.id2))]));
  const contacts = new Set((await pool.query('SELECT p.user_id FROM contacts c JOIN phones p USING (phone_hash) WHERE c.user_id = $1', [me])).rows.map((r) => r.user_id));
  const exclude = new Set((await pool.query(`SELECT CASE WHEN user_lo = $1 THEN user_hi ELSE user_lo END AS o FROM friendships WHERE (user_lo = $1 OR user_hi = $1) AND status <> 'ACCEPTED'`, [me])).rows.map((r) => r.o));
  const affinity = new Map(Object.entries(await redis.hgetall(`aff:${me}`)).map(([k, v]) => [k, Number(v)]));
  const twoHop = [...new Set([...friendsOf.values()].flatMap((s) => [...s]).concat([...contacts]))];
  const objs = await tao.objGet(twoHop);
  const city = new Map([...objs].map(([k, o]) => [k, o.city]));
  const list = pymk(me, friends, friendsOf, { affinity, contacts, city, myCity: req.user.city, exclude });
  const names = await tao.objGet([...new Set(list.flatMap((s) => [s.user_id, ...s.via]))]);
  const body = { people: list.map((s) => ({ ...s, handle: names.get(s.user_id)?.handle, via: s.via.map((v) => names.get(v)?.handle) })) };
  await redis.set(`pymk:${me}`, JSON.stringify(body), 'EX', 600);
  return res.json({ ...body, cached: false });
}));

// ================================================================ pages, posts, privacy
app.post('/pages', auth, wrap(async (req, res) => {
  const p = await tao.write(async (w) => { const o = await w.objAdd('PAGE', { name: req.body?.name, handle: req.body?.name, owner: req.user.id }); return o; });
  res.status(201).json({ page_id: p.id });
}));
app.post('/pages/:id/follow', auth, wrap(async (req, res) => {
  await tao.write((w) => w.assocAdd(req.user.id, 'FOLLOWS', req.params.id));
  await redis.del(`feed:${req.user.id}`);
  res.json({ following: true });
}));
const AUDIENCES = new Set(['PUBLIC', 'FRIENDS_OF_FRIENDS', 'FRIENDS', 'ONLY_ME']);
async function createPost(user, { type = 'STATUS', text = '', audience = 'FRIENDS', page_id: pageId, parent_id: parentId }) {
  if (!AUDIENCES.has(audience)) throw new ApiError(400, 'BAD_AUDIENCE', `audience must be one of ${[...AUDIENCES]}`);
  if (!(type in CONTENT_WEIGHT)) throw new ApiError(400, 'BAD_TYPE', `type must be one of ${Object.keys(CONTENT_WEIGHT)}`);
  const owner = pageId ?? user.id;
  return tao.write(async (w) => {
    const p = await w.objAdd('POST', { author: owner, by: user.id, type, text: String(text).slice(0, 5000), audience: pageId ? 'PUBLIC' : audience, parent_id: parentId ?? null });
    await w.assocAdd(owner, 'AUTHORED', p.id);
    await w.assocAdd(p.id, 'SUBSCRIBER', user.id); // the author observes their own post
    if (parentId) await w.assocAdd(parentId, 'SHARED_AS', p.id); // a share is a POINTER to the original
    return p;
  });
}
app.post('/posts', auth, wrap(async (req, res) => {
  if (req.body?.page_id && (await tao.obj(req.body.page_id))?.owner !== req.user.id) throw new ApiError(403, 'NOT_OWNER', 'not your page');
  const p = await createPost(req.user, req.body ?? {});
  res.status(201).json({ post_id: p.id });
}));

/** Relationship facts the privacy check needs, for one viewer and many authors. */
async function relations(viewer, authors) {
  const friends = new Set(await tao.assocIds(viewer, 'FRIEND'));
  const blocks = new Set(await tao.assocIds(viewer, 'BLOCKS'));
  const theirs = await tao.assocRangeMany(authors.filter((a) => !friends.has(a) && a !== viewer), 'FRIEND');
  return (author) => ({
    isFriend: friends.has(author), blocked: blocks.has(author),
    isFriendOfFriend: (theirs.get(author) ?? []).some((f) => friends.has(f.id2)),
  });
}
const UNAVAILABLE = { unavailable: true, text: "This content isn't available right now" };
/** Render posts for a viewer; shares resolve their original at READ time (deleted or not allowed -> unavailable). */
async function render(viewer, posts) {
  const parents = await tao.objGet(posts.map((p) => p.parent_id).filter(Boolean));
  const all = [...posts, ...parents.values()];
  const rel = await relations(viewer, [...new Set(all.map((p) => p.author))]);
  const names = await tao.objGet([...new Set(all.map((p) => p.author))]);
  const visible = (p) => p && !p.deleted && canSee({ viewer, author: p.author, audience: p.audience, ...rel(p.author) });
  return posts.map((p) => {
    if (!visible(p)) return null;
    const out = { post_id: p.id, author: names.get(p.author)?.handle, type: p.type, text: p.text, audience: p.audience, created_at: p.created_at };
    if (p.parent_id) { const o = parents.get(p.parent_id); out.shared = visible(o) ? { post_id: o.id, author: names.get(o.author)?.handle, type: o.type, text: o.text } : UNAVAILABLE; }
    return out;
  });
}
async function counts(ids) {
  const out = new Map();
  for (const id of ids) out.set(id, { likes: await tao.assocCount(id, 'LIKED_BY'), comments: await tao.assocCount(id, 'HAS_COMMENT'), shares: await tao.assocCount(id, 'SHARED_AS') });
  return out;
}
app.get('/posts/:id', auth, wrap(async (req, res) => {
  const p = await tao.obj(req.params.id);
  const [r] = p?.otype === 'POST' ? await render(req.user.id, [p]) : [null];
  if (!r) throw new ApiError(404, 'NOT_FOUND', "This content isn't available right now");
  res.json({ ...r, ...(await counts([p.id])).get(p.id) });
}));
async function visiblePost(user, id) {
  const p = await tao.obj(id);
  const [r] = p?.otype === 'POST' ? await render(user.id, [p]) : [null];
  if (!r) throw new ApiError(404, 'NOT_FOUND', "This content isn't available right now");
  return p;
}
app.delete('/posts/:id', auth, wrap(async (req, res) => {
  const p = await tao.obj(req.params.id);
  if (!p || p.by !== req.user.id) throw new ApiError(404, 'NOT_FOUND', 'no such post');
  await tao.write((w) => w.objUpdate(p.id, {}, true)); // shares keep pointing at it and now render as unavailable
  res.json({ deleted: true });
}));
app.post('/posts/:id/share', auth, wrap(async (req, res) => {
  const orig = await visiblePost(req.user, req.params.id);
  const root = orig.parent_id ?? orig.id; // sharing a share points at the ORIGINAL
  const s = await createPost(req.user, { type: 'SHARE', text: req.body?.text ?? '', audience: req.body?.audience ?? 'FRIENDS', parent_id: root });
  await redis.hincrby(`aff:${req.user.id}`, orig.author, 4);
  if (orig.author !== req.user.id) await emit(root, { type: 'SHARE', target: orig.author, actor: req.user.id, actor_name: req.user.handle, post_id: root });
  res.status(201).json({ post_id: s.id, parent_id: root });
}));
app.post('/posts/:id/like', auth, wrap(async (req, res) => {
  const p = await visiblePost(req.user, req.params.id);
  const added = await tao.write((w) => w.assocAdd(req.user.id, 'LIKES', p.id)); // LIKED_BY count: sharded rows
  if (added) {
    await redis.hincrby(`aff:${req.user.id}`, p.author, 1);
    const isFriend = await tao.assocExists(p.author, 'FRIEND', req.user.id);
    await emit(p.id, { type: 'LIKE', target: p.author, actor: req.user.id, actor_name: req.user.handle, post_id: p.id, actorIsFriend: isFriend,
      postAgeDays: (Date.now() - p.created_at) / 86_400_000, what: `your ${p.type === 'PHOTO' ? 'photo' : 'post'}${(Date.now() - p.created_at) / 86_400_000 > 365 ? ` from ${new Date(p.created_at).getFullYear()}` : ''}` });
  }
  res.json({ liked: true, changed: added });
}));
app.post('/posts/:id/comments', auth, wrap(async (req, res) => {
  const p = await visiblePost(req.user, req.params.id);
  const c = await tao.write(async (w) => {
    const o = await w.objAdd('COMMENT', { by: req.user.id, text: String(req.body?.text ?? '') });
    await w.assocAdd(p.id, 'HAS_COMMENT', o.id);
    await w.assocAdd(p.id, 'SUBSCRIBER', req.user.id); // commenting = observing the post from now on
    return o;
  });
  await redis.hincrby(`aff:${req.user.id}`, p.author, 3);
  await emit(p.id, { type: 'COMMENT', post_id: p.id, post_author: p.author, actor: req.user.id, actor_name: req.user.handle });
  res.status(201).json({ comment_id: c.id });
}));

// ================================================================ feed: candidates (pull) -> privacy -> EdgeRank -> cache
async function buildFeed(me) {
  const t0 = performance.now();
  const sources = [...await tao.assocIds(me.id, 'FRIEND'), ...await tao.assocIds(me.id, 'FOLLOWS')];
  const since = Date.now() - config.feed.windowDays * 86_400_000;
  const authored = await tao.assocRangeMany(sources, 'AUTHORED', { sinceMs: since });
  const aff = Object.fromEntries(Object.entries(await redis.hgetall(`aff:${me.id}`)).map(([k, v]) => [k, Number(v)]));
  // stage 1 (recall): every post in the window from friends + followed pages, cut by a cheap heuristic
  const all = [...authored].flatMap(([author, posts]) => posts.map((p) => ({ id: p.id2, author, time: p.time })));
  const stage1 = all.map((c) => ({ ...c, s: candidateScore({ affinity: aff[c.author] ?? 0, ageMs: Date.now() - c.time }) }))
    .sort((a, b) => b.s - a.s).slice(0, config.feed.candidates);
  const objs = await tao.objGet(stage1.map((c) => c.id));
  const posts = stage1.map((c) => objs.get(c.id)).filter(Boolean);
  const rendered = await render(me.id, posts);
  const ok = posts.filter((_, i) => rendered[i]);
  // stage 2 (ranking): EdgeRank x meaningful interactions on the survivors only
  const cnt = await counts(ok.map((p) => p.id));
  const ranked = ok.map((p) => ({ id: p.id, score: edgeRank({ affinity: aff[p.author] ?? 0, type: p.type, ageMs: Date.now() - p.created_at, ...cnt.get(p.id) }) }))
    .sort((a, b) => b.score - a.score);
  return { ranked, examined: all.length, stage1: stage1.length, private_filtered: posts.length - ok.length, ms: Number((performance.now() - t0).toFixed(1)) };
}
app.get('/feed', auth, wrap(async (req, res) => {
  const key = `feed:${req.user.id}`;
  let feed = JSON.parse((await redis.get(key)) ?? 'null');
  let source = 'cache';
  if (!feed) {
    // feed fallback: no cached feed (new session, evicted, invalidated) -> rebuild by pulling the last N days
    feed = await buildFeed(req.user);
    source = `rebuilt: pulled ${config.feed.windowDays} days`;
    await redis.set(key, JSON.stringify(feed), 'EX', config.feed.cacheTtlS);
  }
  const off = Number(req.query.cursor ?? 0);
  const page = feed.ranked.slice(off, off + config.feed.pageSize);
  const objs = await tao.objGet(page.map((p) => p.id));
  const rendered = await render(req.user.id, page.map((p) => objs.get(p.id)));
  const cnt = await counts(page.map((p) => p.id));
  res.json({
    source, examined: feed.examined, stage1: feed.stage1, private_filtered: feed.private_filtered, build_ms: feed.ms,
    posts: page.map((p, i) => rendered[i] && { ...rendered[i], ...cnt.get(p.id), score: p.score }).filter(Boolean),
    next_cursor: off + config.feed.pageSize < feed.ranked.length ? String(off + config.feed.pageSize) : null,
  });
}));

app.get('/notifications', auth, wrap(async (req, res) => {
  res.json((await pool.query('SELECT id, kind, priority, text, created_at FROM notifications WHERE user_id = $1 ORDER BY id DESC LIMIT 200', [req.user.id])).rows);
}));
app.get('/admin/stats', wrap(async (_req, res) => {
  res.json({ tao: await redis.hgetall('stats:tao'), queue: await redis.zcard('pq'), notify: await redis.hgetall('stats:notify') });
}));

// eslint-disable-next-line no-unused-vars
app.use((err, _req, res, _next) => {
  const status = err.status ?? (err.type === 'entity.parse.failed' ? 400 : 500);
  if (status >= 500) console.error('[api]', err);
  res.status(status).json({ code: err.code ?? 'INTERNAL', error: status >= 500 ? 'internal error' : err.message });
});
app.listen(config.port, () => console.log(`[api] :${config.port}`));
