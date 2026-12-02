// API: profiles, connections (state machine), degrees, PYMK, posts + pull-based ranked feed, search,
// companies/jobs/applications + recommendations, messaging (REST + WebSocket), notifications.
//
//   POST /users  PATCH /users/me  GET /users/:id
//   POST /connections/:id {action: request|accept|reject|withdraw|remove|block|unblock}
//   GET  /connections  GET /invitations  GET /degree/:id[?compare=1]  GET /mutuals/:id  GET /pymk
//   POST /posts  POST /posts/:id/react  POST /posts/:id/comments  GET /feed[?refresh=1&cursor=]
//   GET  /search?type=people|jobs|companies&q=
//   POST /companies  POST /jobs  POST /jobs/:id/apply  GET /jobs/recommended
//   POST /conversations {members, title}  GET /conversations  POST /conversations/:id/messages {text, client_msg_id}
//   GET  /conversations/:id/messages?after=  POST /conversations/:id/read {seq}
//   GET  /notifications       WS /ws?token=  (messages + notifications; client acks {type:'ack', conv_id, seq})
import express from 'express';
import http from 'node:http';
import { randomBytes } from 'node:crypto';
import { WebSocketServer } from 'ws';
import { issueToken, verifyToken } from '../shared/auth.js';
import { createPg, createProducer, createRedis, es, retry, withTx } from '../shared/clients.js';
import { config } from '../shared/config.js';
import { Graph } from '../shared/graph.js';
import { TransitionError, feedScore, jobScore, pair, transition } from '../shared/rules.js';

const pool = createPg(30);
await retry('postgres', () => pool.query('SELECT 1 FROM users LIMIT 1'));
const redis = createRedis();
const sub = createRedis('redis-sub');
const producer = await createProducer();
const graph = new Graph(pool, redis);
const id = (p) => `${p}_${randomBytes(6).toString('hex')}`;
const app = express();
app.use(express.json());
class ApiError extends Error { constructor(status, code, message) { super(message); Object.assign(this, { status, code }); } }
const wrap = (fn) => (req, res, next) => Promise.resolve(fn(req, res)).catch(next);
async function auth(req, _res, next) {
  try {
    const uid = verifyToken((req.get('authorization') ?? '').replace(/^Bearer /i, ''), config.authSecret);
    req.user = uid && (await pool.query('SELECT * FROM users WHERE user_id = $1', [uid])).rows[0];
    if (!req.user) throw new ApiError(401, 'UNAUTHORIZED', 'token required');
    next();
  } catch (e) { next(e); }
}
app.get('/health', (_req, res) => res.json({ ok: true }));
const PROFILE = ['name', 'headline', 'company', 'school', 'industry', 'location', 'years', 'skills'];
const profileEvent = (u) => producer.send(config.topics.profiles, u.user_id, { type: 'PROFILE_UPSERTED', ...u });

// ================================================================ profiles
app.post('/users', wrap(async (req, res) => {
  const b = req.body ?? {};
  const handle = String(b.handle ?? '').toLowerCase();
  if (!/^[a-z0-9_-]{2,40}$/.test(handle)) throw new ApiError(400, 'BAD_HANDLE', 'bad handle');
  const u = (await pool.query(`INSERT INTO users (user_id, handle, name, headline, company, school, industry, location, years, skills)
    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10) RETURNING *`,
  [id('u'), handle, b.name ?? handle, b.headline ?? '', b.company ?? null, b.school ?? null, b.industry ?? null, b.location ?? null, b.years ?? 0, b.skills ?? []])).rows[0];
  await profileEvent(u);
  res.status(201).json({ user_id: u.user_id, handle, token: issueToken(u.user_id, config.authSecret) });
}));
app.patch('/users/me', auth, wrap(async (req, res) => {
  const set = PROFILE.filter((k) => k in (req.body ?? {}));
  if (!set.length) throw new ApiError(400, 'NOTHING', 'nothing to update');
  const u = (await pool.query(`UPDATE users SET ${set.map((k, i) => `${k} = $${i + 2}`).join(', ')} WHERE user_id = $1 RETURNING *`, [req.user.user_id, ...set.map((k) => req.body[k])])).rows[0];
  await profileEvent(u);
  res.json(u);
}));
app.get('/users/:id', auth, wrap(async (req, res) => {
  const u = (await pool.query('SELECT user_id, handle, name, headline, company, school, industry, location FROM users WHERE user_id = $1', [req.params.id])).rows[0];
  if (!u) throw new ApiError(404, 'NOT_FOUND', 'no such member');
  const d = await graph.degree(req.user.user_id, u.user_id);
  res.json({ ...u, degree: d.degree, mutuals: (await graph.mutuals(req.user.user_id, u.user_id)).length });
}));

// ================================================================ connections (ACID state machine)
app.post('/connections/:id', auth, wrap(async (req, res) => {
  const me = req.user.user_id; const other = req.params.id;
  if (me === other) throw new ApiError(400, 'SELF', 'cannot connect to yourself');
  const [lo, hi] = pair(me, other);
  const action = String(req.body?.action ?? 'request');
  let out;
  for (let attempt = 0; ; attempt++) {
    try {
      out = await withTx(pool, async (c) => {
        // the row lock serializes every transition on this pair: two simultaneous accepts, or A and B
        // requesting each other at the same millisecond, are applied one after the other
        const row = (await c.query('SELECT status, requester FROM connections WHERE user_lo = $1 AND user_hi = $2 FOR UPDATE', [lo, hi])).rows[0] ?? null;
        const next = transition(row, action, me);
        const changed = next.status !== (row?.status ?? null) || next.requester !== (row?.requester ?? null);
        if (!changed) return { ...next, changed };
        if (!row) {
          const ins = await c.query('INSERT INTO connections (user_lo, user_hi, status, requester) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING', [lo, hi, next.status, next.requester]);
          if (!ins.rowCount) throw Object.assign(new Error('raced'), { raced: true }); // the other side inserted first: re-read and re-apply
        } else if (next.status === null) await c.query('DELETE FROM connections WHERE user_lo = $1 AND user_hi = $2', [lo, hi]);
        else await c.query('UPDATE connections SET status = $3, requester = $4, updated_at = now() WHERE user_lo = $1 AND user_hi = $2', [lo, hi, next.status, next.requester]);
        return { ...next, changed, was: row?.status ?? null };
      });
      break;
    } catch (e) {
      if (e.raced && attempt < 3) continue;
      if (e instanceof TransitionError) throw new ApiError(409, e.code, e.message);
      if (e.code === '23503') throw new ApiError(404, 'NOT_FOUND', 'no such member');
      throw e;
    }
  }
  if (out.changed) {
    if (out.status === 'ACCEPTED') await graph.edgeChanged(me, other, true);
    if (out.was === 'ACCEPTED') await graph.edgeChanged(me, other, false);
    if (out.event) {
      const target = out.event === 'CONNECTION_REQUESTED' ? other : out.event === 'CONNECTION_ACCEPTED' ? out.requester : other;
      await producer.send(config.topics.graph, lo, { type: out.event, actor: me, actor_handle: req.user.handle, target, users: [me, other], at: Date.now() });
    }
  }
  res.json({ status: out.status, changed: out.changed });
}));
app.get('/connections', auth, wrap(async (req, res) => {
  const ids = await graph.connections(req.user.user_id);
  res.json((await pool.query('SELECT user_id, handle, headline, company FROM users WHERE user_id = ANY($1) ORDER BY handle', [ids])).rows);
}));
app.get('/invitations', auth, wrap(async (req, res) => {
  res.json((await pool.query(`SELECT u.user_id, u.handle, u.headline, c.created_at FROM connections c JOIN users u ON u.user_id = c.requester
    WHERE (c.user_lo = $1 OR c.user_hi = $1) AND c.status = 'PENDING' AND c.requester <> $1 ORDER BY c.created_at DESC`, [req.user.user_id])).rows);
}));
const handles = async (ids) => new Map((await pool.query('SELECT user_id, handle FROM users WHERE user_id = ANY($1)', [ids])).rows.map((r) => [r.user_id, r.handle]));
app.get('/degree/:id', auth, wrap(async (req, res) => {
  const t0 = performance.now();
  const d = await graph.degree(req.user.user_id, req.params.id, { compare: req.query.compare === '1' });
  const h = await handles(d.path ?? []);
  res.json({ ...d, label: d.degree === null ? 'out of network' : ['you', '1st', '2nd', '3rd'][d.degree], path: d.path?.map((x) => h.get(x)), ms: Number((performance.now() - t0).toFixed(1)) });
}));
app.get('/mutuals/:id', auth, wrap(async (req, res) => {
  const m = await graph.mutuals(req.user.user_id, req.params.id);
  const h = await handles(m);
  res.json({ count: m.length, mutuals: m.map((x) => h.get(x)) });
}));
app.get('/pymk', auth, wrap(async (req, res) => {
  let cached = JSON.parse((await redis.get(`pymk:${req.user.user_id}`)) ?? 'null');
  if (!cached) { cached = { computed_at: new Date().toISOString(), source: 'inline (cold)', list: await graph.computePymk(req.user.user_id) }; }
  const h = await handles(cached.list.flatMap((s) => [s.user_id, ...s.via]));
  res.json({ computed_at: cached.computed_at, source: cached.source ?? 'pymk worker', people: cached.list.map((s) => ({ ...s, handle: h.get(s.user_id), via: s.via.map((v) => h.get(v)) })) });
}));

// ================================================================ posts + feed (pull + relevance ranking)
app.post('/posts', auth, wrap(async (req, res) => {
  const p = (await pool.query('INSERT INTO posts (user_id, text) VALUES ($1, $2) RETURNING post_id, created_at', [req.user.user_id, String(req.body?.text ?? '').slice(0, 3000)])).rows[0];
  res.status(201).json(p);
}));
app.post('/posts/:id/react', auth, wrap(async (req, res) => {
  const r = await pool.query(`INSERT INTO reactions (post_id, user_id, kind) VALUES ($1, $2, $3) ON CONFLICT (post_id, user_id) DO UPDATE SET kind = EXCLUDED.kind`, [req.params.id, req.user.user_id, req.body?.kind ?? 'LIKE']);
  res.json({ reacted: r.rowCount > 0 });
}));
app.post('/posts/:id/comments', auth, wrap(async (req, res) => {
  res.status(201).json((await pool.query('INSERT INTO comments (post_id, user_id, text) VALUES ($1, $2, $3) RETURNING id', [req.params.id, req.user.user_id, String(req.body?.text ?? '')])).rows[0]);
}));

async function buildFeed(me) {
  const first = await graph.connections(me.user_id);
  const firstSet = new Set(first);
  // candidates, pulled at read time: (1) posts BY my connections, (2) posts my connections reacted to /
  // commented on ("Bob likes this") - that's how 2nd/3rd-degree content enters a LinkedIn feed
  const own = (await pool.query(`SELECT post_id, user_id, NULL AS via FROM posts WHERE user_id = ANY($1) AND created_at > now() - make_interval(days => $2) ORDER BY created_at DESC LIMIT 300`, [first, config.feed.days])).rows;
  const activity = (await pool.query(`SELECT DISTINCT ON (p.post_id) p.post_id, p.user_id, a.user_id AS via, a.what FROM (
      SELECT post_id, user_id, 'likes this' AS what, created_at FROM reactions WHERE user_id = ANY($1) AND created_at > now() - make_interval(days => $2)
      UNION ALL SELECT post_id, user_id, 'commented on this', created_at FROM comments WHERE user_id = ANY($1) AND created_at > now() - make_interval(days => $2)) a
    JOIN posts p USING (post_id) WHERE p.user_id <> $3 AND NOT p.user_id = ANY($1) ORDER BY p.post_id, a.created_at DESC LIMIT 300`, [first, config.feed.days, me.user_id])).rows;
  const cands = [...own, ...activity];
  if (!cands.length) return [];
  const ids = cands.map((c) => c.post_id);
  const posts = new Map((await pool.query(`SELECT p.post_id, p.user_id, p.text, p.created_at, u.handle, u.company, u.school,
      (SELECT count(*)::int FROM reactions r WHERE r.post_id = p.post_id) AS reactions, (SELECT count(*)::int FROM comments c WHERE c.post_id = p.post_id) AS comments
    FROM posts p JOIN users u USING (user_id) WHERE p.post_id = ANY($1)`, [ids])).rows.map((r) => [r.post_id, r]));
  const authors = [...new Set(cands.map((c) => c.user_id))];
  const adj = await graph.neighbors(authors);
  const deg2 = (await graph.secondDegree(me.user_id)).set;
  const via = await handles(activity.map((a) => a.via));
  return cands.map((c) => {
    const p = posts.get(c.post_id);
    const degree = firstSet.has(p.user_id) ? 1 : deg2.has(p.user_id) ? 2 : 3;
    const mutuals = (adj.get(p.user_id) ?? []).filter((x) => firstSet.has(x)).length;
    const sameCompany = !!me.company && p.company === me.company; const sameSchool = !!me.school && p.school === me.school;
    const score = feedScore({ degree, mutuals, sameCompany, sameSchool, reactions: p.reactions, comments: p.comments, ageMs: Date.now() - new Date(p.created_at).getTime() });
    const why = [c.via ? `${via.get(c.via)} ${c.what}` : null, sameCompany ? `works at ${p.company}` : null, sameSchool ? `${p.school} alum` : null].filter(Boolean);
    return { post_id: String(p.post_id), handle: p.handle, text: p.text, degree: ['', '1st', '2nd', '3rd+'][degree], mutuals, reactions: p.reactions, comments: p.comments, created_at: p.created_at, why, score };
  }).sort((a, b) => b.score - a.score);
}
app.get('/feed', auth, wrap(async (req, res) => {
  const key = `feed:${req.user.user_id}`;
  let feed = req.query.refresh === '1' ? null : JSON.parse((await redis.get(key)) ?? 'null');
  const cached = !!feed;
  if (!feed) {
    feed = await buildFeed(req.user);
    await redis.set(key, JSON.stringify(feed), 'EX', config.feed.cacheTtlS); // pull is expensive: serve the ranked result for a while
  }
  const off = Number(req.query.cursor ?? 0);
  res.json({ cached, posts: feed.slice(off, off + config.feed.pageSize), next_cursor: off + config.feed.pageSize < feed.length ? String(off + config.feed.pageSize) : null });
}));

// ================================================================ search
app.get('/search', auth, wrap(async (req, res) => {
  const q = String(req.query.q ?? '');
  const type = String(req.query.type ?? 'people');
  if (type === 'people') {
    const r = await es('POST', '/people/_search', { size: 50, query: { multi_match: { query: q, fields: ['name^3', 'headline^2', 'company^2', 'skills', 'school'], fuzziness: 'AUTO' } } });
    const me = req.user.user_id;
    const first = new Set(await graph.connections(me));
    const deg2 = (await graph.secondDegree(me)).set;
    // the same text match ranks higher the closer the person is to you
    const boost = (x) => (first.has(x) ? 2 : deg2.has(x) ? 1.5 : 1);
    const hits = r.hits.hits.filter((h) => h._id !== me).map((h) => ({ user_id: h._id, handle: h._source.handle, headline: h._source.headline, company: h._source.company,
      degree: first.has(h._id) ? '1st' : deg2.has(h._id) ? '2nd' : '3rd+', text_score: Number(h._score.toFixed(3)), score: Number((h._score * boost(h._id)).toFixed(3)) }));
    return res.json(hits.sort((a, b) => b.score - a.score).slice(0, 20));
  }
  if (type === 'jobs') {
    const filter = []; if (req.query.location) filter.push({ bool: { should: [{ term: { location: req.query.location } }, { term: { remote: true } }] } });
    const r = await es('POST', '/jobs/_search', { size: 20, query: { bool: { must: [{ multi_match: { query: q, fields: ['title^3', 'skills^2', 'description', 'company'], fuzziness: 'AUTO' } }], filter } } });
    return res.json(r.hits.hits.map((h) => ({ job_id: h._id, ...h._source, score: h._score })));
  }
  if (type === 'companies') {
    const r = await es('POST', '/companies/_search', { size: 20, query: { multi_match: { query: q, fields: ['name^3', 'industry'], fuzziness: 'AUTO' } } });
    return res.json(r.hits.hits.map((h) => ({ company_id: h._id, ...h._source })));
  }
  throw new ApiError(400, 'BAD_TYPE', 'type must be people, jobs or companies');
}));

// ================================================================ jobs
app.post('/companies', auth, wrap(async (req, res) => {
  const c = (await pool.query('INSERT INTO companies (company_id, name, industry) VALUES ($1, $2, $3) RETURNING *', [id('c'), req.body?.name, req.body?.industry ?? null])).rows[0];
  await producer.send(config.topics.jobs, c.company_id, { type: 'COMPANY_CREATED', ...c });
  res.status(201).json(c);
}));
app.post('/jobs', auth, wrap(async (req, res) => {
  const b = req.body ?? {};
  const j = (await pool.query(`INSERT INTO jobs (job_id, company_id, title, description, skills, min_years, location, remote) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING *`,
    [id('j'), b.company_id, b.title, b.description ?? '', (b.skills ?? []).map((s) => s.toLowerCase()), b.min_years ?? 0, b.location ?? null, !!b.remote])).rows[0];
  const company = (await pool.query('SELECT name FROM companies WHERE company_id = $1', [j.company_id])).rows[0].name;
  await producer.send(config.topics.jobs, j.job_id, { type: 'JOB_POSTED', ...j, company });
  res.status(201).json(j);
}));
app.post('/jobs/:id/apply', auth, wrap(async (req, res) => {
  const r = await pool.query('INSERT INTO applications (job_id, user_id) VALUES ($1, $2) ON CONFLICT DO NOTHING', [req.params.id, req.user.user_id]);
  res.status(r.rowCount ? 201 : 200).json({ applied: true });
}));
app.get('/jobs/recommended', auth, wrap(async (req, res) => {
  const me = req.user;
  const applied = (await pool.query('SELECT j.job_id, j.title FROM applications a JOIN jobs j USING (job_id) WHERE a.user_id = $1', [me.user_id])).rows;
  // stage 1: candidate retrieval from the search index (skills / headline / titles applied to)
  const r = await es('POST', '/jobs/_search', { size: 100, query: { bool: {
    should: [{ match: { skills: me.skills.join(' ') } }, { match: { title: me.headline } }, ...applied.map((a) => ({ match: { title: a.title } }))],
    must_not: [{ ids: { values: applied.map((a) => a.job_id) } }], minimum_should_match: 1 } } });
  // stage 2: rank with the match model
  const ranked = r.hits.hits.map((h) => ({ job_id: h._id, title: h._source.title, company: h._source.company, ...jobScore(me, h._source, applied.map((a) => a.title)) }))
    .sort((a, b) => b.score - a.score).slice(0, 10);
  res.json({ jobs: ranked, based_on: { skills: me.skills, applied: applied.map((a) => a.title) } });
}));

// ================================================================ messaging
app.post('/conversations', auth, wrap(async (req, res) => {
  const me = req.user.user_id;
  const others = [...new Set((req.body?.members ?? []).filter((m) => m !== me))];
  if (!others.length) throw new ApiError(400, 'NO_MEMBERS', 'members required');
  const conns = new Set(await graph.connections(me));
  const strangers = others.filter((o) => !conns.has(o));
  if (strangers.length) throw new ApiError(403, 'NOT_CONNECTED', 'you can only message your 1st-degree connections (InMail is a premium feature)');
  const conv = await withTx(pool, async (c) => {
    const direct = others.length === 1 ? pair(me, others[0]).join(':') : null;
    if (direct) {
      const existing = (await c.query('SELECT * FROM conversations WHERE direct_key = $1', [direct])).rows[0];
      if (existing) return existing;
    }
    const cv = (await c.query('INSERT INTO conversations (conv_id, kind, title, direct_key) VALUES ($1, $2, $3, $4) RETURNING *', [id('cv'), direct ? 'DIRECT' : 'GROUP', req.body?.title ?? null, direct])).rows[0];
    await c.query('INSERT INTO members (conv_id, user_id) SELECT $1, unnest($2::text[])', [cv.conv_id, [me, ...others]]);
    return cv;
  });
  res.status(201).json(conv);
}));
async function member(conv, uid) {
  const m = (await pool.query('SELECT * FROM members WHERE conv_id = $1 AND user_id = $2', [conv, uid])).rows[0];
  if (!m) throw new ApiError(404, 'NOT_FOUND', 'no such conversation');
  return m;
}
app.post('/conversations/:id/messages', auth, wrap(async (req, res) => {
  const me = req.user.user_id; const conv = req.params.id;
  const clientId = String(req.body?.client_msg_id ?? '');
  if (!clientId) throw new ApiError(400, 'CLIENT_MSG_ID', 'client_msg_id required (makes retries safe)');
  await member(conv, me);
  const { msg, dup } = await withTx(pool, async (c) => {
    const old = (await c.query('SELECT * FROM messages WHERE conv_id = $1 AND sender_id = $2 AND client_msg_id = $3', [conv, me, clientId])).rows[0];
    if (old) return { msg: old, dup: true }; // a retried send returns the original, never a duplicate
    const { last_seq: seq } = (await c.query('UPDATE conversations SET last_seq = last_seq + 1 WHERE conv_id = $1 RETURNING last_seq', [conv])).rows[0]; // row lock = total order
    const m = (await c.query('INSERT INTO messages (conv_id, seq, sender_id, client_msg_id, text) VALUES ($1, $2, $3, $4, $5) RETURNING *', [conv, seq, me, clientId, String(req.body?.text ?? '')])).rows[0];
    await c.query('UPDATE members SET delivered_seq = $3, read_seq = $3 WHERE conv_id = $1 AND user_id = $2', [conv, me, seq]);
    return { msg: m, dup: false };
  });
  if (!dup) {
    const payload = JSON.stringify({ type: 'message', conv_id: conv, seq: Number(msg.seq), from: req.user.handle, text: msg.text, at: msg.created_at });
    for (const { user_id: u } of (await pool.query('SELECT user_id FROM members WHERE conv_id = $1 AND user_id <> $2', [conv, me])).rows) {
      await redis.publish(`msg:${u}`, payload);
      if (!Number(await redis.get(`online:${u}`))) await producer.send(config.topics.messages, u, { type: 'MESSAGE', target: u, actor_handle: req.user.handle, conv_id: conv });
    }
  }
  res.status(dup ? 200 : 201).json({ conv_id: conv, seq: Number(msg.seq), duplicate: dup });
}));
app.get('/conversations', auth, wrap(async (req, res) => {
  res.json((await pool.query(`SELECT c.conv_id, c.kind, c.title, c.last_seq, c.last_seq - m.read_seq AS unread, c.last_seq - m.delivered_seq AS undelivered
    FROM members m JOIN conversations c USING (conv_id) WHERE m.user_id = $1 ORDER BY c.conv_id`, [req.user.user_id])).rows);
}));
app.get('/conversations/:id/messages', auth, wrap(async (req, res) => {
  await member(req.params.id, req.user.user_id);
  res.json((await pool.query(`SELECT m.seq, u.handle AS sender, m.text, m.created_at FROM messages m JOIN users u ON u.user_id = m.sender_id WHERE conv_id = $1 AND seq > $2 ORDER BY seq LIMIT 200`,
    [req.params.id, Number(req.query.after ?? 0)])).rows);
}));
app.post('/conversations/:id/read', auth, wrap(async (req, res) => {
  await member(req.params.id, req.user.user_id);
  await pool.query('UPDATE members SET read_seq = GREATEST(read_seq, $3), delivered_seq = GREATEST(delivered_seq, $3) WHERE conv_id = $1 AND user_id = $2', [req.params.id, req.user.user_id, Number(req.body?.seq ?? 0)]);
  res.json({ ok: true });
}));
app.get('/notifications', auth, wrap(async (req, res) => {
  res.json((await pool.query('SELECT kind, priority, text, created_at FROM notifications WHERE user_id = $1 ORDER BY id DESC LIMIT 50', [req.user.user_id])).rows);
}));

// eslint-disable-next-line no-unused-vars
app.use((err, _req, res, _next) => {
  const status = err.status ?? (err.type === 'entity.parse.failed' ? 400 : 500);
  if (status >= 500) console.error('[api]', err);
  res.status(status).json({ code: err.code ?? 'INTERNAL', error: status >= 500 ? 'internal error' : err.message });
});

// ================================================================ WebSocket: live delivery + backlog redelivery
// At-least-once: a message counts as delivered only when the client ACKs its seq. On (re)connect the
// server replays everything after delivered_seq, so a message pushed while the app was dying is not lost;
// the client de-duplicates by (conv_id, seq).
const server = http.createServer(app);
const sockets = new Map();
new WebSocketServer({ server, path: '/ws' }).on('connection', async (ws, req) => {
  const uid = verifyToken(new URL(req.url, 'http://x').searchParams.get('token'), config.authSecret);
  if (!uid) return ws.close(4001);
  if (!sockets.has(uid)) sockets.set(uid, new Set());
  sockets.get(uid).add(ws);
  await redis.incr(`online:${uid}`);
  ws.on('close', () => { sockets.get(uid)?.delete(ws); redis.decr(`online:${uid}`).catch(() => {}); });
  ws.on('message', (raw) => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m.type === 'ack') pool.query('UPDATE members SET delivered_seq = GREATEST(delivered_seq, $3) WHERE conv_id = $1 AND user_id = $2', [m.conv_id, uid, Number(m.seq)]).catch(() => {});
  });
  const backlog = (await pool.query(`SELECT msg.conv_id, msg.seq, u.handle AS sender, msg.text, msg.created_at FROM members m
    JOIN messages msg ON msg.conv_id = m.conv_id AND msg.seq > m.delivered_seq JOIN users u ON u.user_id = msg.sender_id
    WHERE m.user_id = $1 ORDER BY msg.conv_id, msg.seq LIMIT 500`, [uid])).rows;
  for (const b of backlog) ws.send(JSON.stringify({ type: 'message', conv_id: b.conv_id, seq: Number(b.seq), from: b.sender, text: b.text, at: b.created_at, replay: true }));
  ws.send(JSON.stringify({ type: 'ready', replayed: backlog.length }));
  return undefined;
});
await sub.psubscribe('msg:*', 'notify:*');
sub.on('pmessage', (_p, ch, msg) => { for (const ws of sockets.get(ch.slice(ch.indexOf(':') + 1)) ?? []) ws.send(msg); });
server.listen(config.port, () => console.log(`[api] :${config.port}`));
