// API service = the control plane the apps talk to (behind the "Zuul" edge gateway).
//
//   auth & profiles  POST /signup  POST /login  GET|POST /profiles  POST /profiles/:id/select
//   catalog          GET /videos/:id  (Redis cache-aside, "EVCache")   GET /videos/:id/related
//   search           GET /search?q&language&genre   GET /search/suggest?q
//   browse           GET /browse   rows: Continue Watching (Cassandra) + recommendation rows from the
//                    Recommendation service behind a CIRCUIT BREAKER (fallback: popular titles)
//   progress         POST /progress  GET /progress/:videoId  GET /me/continue-watching
//   admin            POST /admin/videos  PATCH /admin/videos/:id  GET /admin/media/:id
//                    POST /admin/prefill/:videoId  POST /admin/chaos/encoder-crash  GET /admin/qoe
// The backend never touches video bytes: playback URLs come from the Playback service, bytes from the CDN.
import express from 'express';
import { randomBytes, scrypt as scryptCb, timingSafeEqual } from 'node:crypto';
import { promisify } from 'node:util';
import { issueToken, verifyToken } from '../shared/auth.js';
import { CircuitBreaker } from '../shared/breaker.js';
import { INDEX, loadVideo, searchBody, suggestBody } from '../shared/catalog.js';
import { createCassandra, createPg, createProducer, createRedis, es, outbox, retry, withTx } from '../shared/clients.js';
import { config, MATURITY } from '../shared/config.js';
import { isAvailable, maturityAllowed, signCdnPath } from '../shared/rules.js';

const scrypt = promisify(scryptCb);
const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1 FROM videos LIMIT 1'));
const redis = createRedis();
const cass = createCassandra();
await retry('cassandra', () => cass.connect());
const producer = await createProducer();
const recsBreaker = new CircuitBreaker('recommendations', { threshold: 3, openMs: Number(process.env.BREAKER_OPEN_MS ?? 10_000), timeoutMs: 500 });
const app = express();
app.use(express.json({ limit: '256kb' }));
const id = (p) => `${p}_${randomBytes(6).toString('hex')}`;

class ApiError extends Error {
  constructor(status, code, message, extra = {}) { super(message); Object.assign(this, { status, code, extra }); }
}
const wrap = (fn) => (req, res, next) => Promise.resolve(fn(req, res)).catch(next);
app.use((req, _res, next) => { req.traceId = req.get('x-request-id') ?? randomBytes(8).toString('hex'); req.country = (req.get('x-country') ?? 'IN').toUpperCase(); next(); });
app.get('/health', (_req, res) => res.json({ ok: true }));

// ================================================================ auth
async function hashPassword(pw) {
  const salt = randomBytes(16);
  return `${salt.toString('hex')}:${(await scrypt(pw, salt, 32)).toString('hex')}`;
}
async function checkPassword(pw, stored) {
  const [salt, hash] = stored.split(':');
  const got = await scrypt(pw, Buffer.from(salt, 'hex'), 32);
  return timingSafeEqual(got, Buffer.from(hash, 'hex'));
}
/** Tokens: "acct:<id>" after login, "prof:<id>" after picking a profile (what playback needs). */
function principal(req) {
  const sub = verifyToken((req.get('authorization') ?? '').replace(/^Bearer /i, ''), config.authSecret);
  if (!sub) throw new ApiError(401, 'UNAUTHORIZED', 'valid token required');
  return sub;
}
async function account(req, _res, next) {
  try {
    const sub = principal(req);
    if (!sub.startsWith('acct:')) throw new ApiError(403, 'ACCOUNT_TOKEN', 'account token required');
    req.account = (await pool.query('SELECT * FROM accounts WHERE account_id = $1', [sub.slice(5)])).rows[0];
    if (!req.account) throw new ApiError(401, 'UNAUTHORIZED', 'unknown account');
    next();
  } catch (err) { next(err); }
}
/** Profile context, cached in Redis (session data): {profile, account}. */
async function profileCtx(req) {
  const sub = principal(req);
  if (!sub.startsWith('prof:')) throw new ApiError(403, 'PICK_PROFILE', 'select a profile first');
  const pid = sub.slice(5);
  const cached = await redis.get(`session:${pid}`);
  if (cached) return JSON.parse(cached);
  const row = (await pool.query('SELECT p.*, a.plan, a.country AS home_country FROM profiles p JOIN accounts a USING (account_id) WHERE p.profile_id = $1', [pid])).rows[0];
  if (!row) throw new ApiError(401, 'UNAUTHORIZED', 'unknown profile');
  await redis.set(`session:${pid}`, JSON.stringify(row), 'EX', 300);
  return row;
}
const profile = (fn) => wrap(async (req, res) => { req.profile = await profileCtx(req); return fn(req, res); });
const admin = (req, _res, next) => next(req.get('x-admin-key') === config.adminKey ? undefined : new ApiError(403, 'FORBIDDEN', 'admin only'));

app.post('/signup', wrap(async (req, res) => {
  const { email, password, plan = 'STANDARD', country = req.country, name = 'Me', languages = ['en'] } = req.body ?? {};
  if (!/^[^@\s]+@[^@\s]+$/.test(email ?? '') || String(password ?? '').length < 8) throw new ApiError(400, 'BAD_SIGNUP', 'email and a password of 8+ characters required');
  if (!config.plans[plan]) throw new ApiError(400, 'BAD_PLAN', 'plan is BASIC, STANDARD or PREMIUM');
  const aid = id('acc'); const pid = id('prf');
  try {
    await withTx(pool, async (c) => {
      await c.query('INSERT INTO accounts (account_id, email, password_hash, plan, country) VALUES ($1, $2, $3, $4, $5)', [aid, email.toLowerCase(), await hashPassword(password), plan, country]);
      await c.query('INSERT INTO profiles (profile_id, account_id, name, languages) VALUES ($1, $2, $3, $4)', [pid, aid, name, languages]);
    });
  } catch (err) {
    if (err.code === '23505') throw new ApiError(409, 'EMAIL_TAKEN', 'email already registered');
    throw err;
  }
  res.status(201).json({ account_id: aid, plan, token: issueToken(`acct:${aid}`, config.authSecret), profiles: [{ profile_id: pid, name }] });
}));
app.post('/login', wrap(async (req, res) => {
  const a = (await pool.query('SELECT * FROM accounts WHERE email = $1', [String(req.body?.email ?? '').toLowerCase()])).rows[0];
  if (!a || !(await checkPassword(String(req.body?.password ?? ''), a.password_hash))) throw new ApiError(401, 'BAD_CREDENTIALS', 'wrong email or password');
  res.json({ account_id: a.account_id, token: issueToken(`acct:${a.account_id}`, config.authSecret) });
}));
app.get('/profiles', account, wrap(async (req, res) => {
  res.json((await pool.query('SELECT profile_id, name, maturity, languages FROM profiles WHERE account_id = $1 ORDER BY created_at', [req.account.account_id])).rows);
}));
app.post('/profiles', account, wrap(async (req, res) => {
  const { name, maturity = 'ADULT', languages = ['en'] } = req.body ?? {};
  if (!name || !MATURITY.includes(maturity)) throw new ApiError(400, 'BAD_PROFILE', 'name and maturity (KIDS|TEEN|ADULT) required');
  const pid = id('prf');
  await withTx(pool, async (c) => {
    await c.query('SELECT 1 FROM accounts WHERE account_id = $1 FOR UPDATE', [req.account.account_id]); // serialise the count check
    const n = (await c.query('SELECT count(*)::int AS n FROM profiles WHERE account_id = $1', [req.account.account_id])).rows[0].n;
    if (n >= 5) throw new ApiError(409, 'TOO_MANY_PROFILES', 'an account has at most 5 profiles');
    await c.query('INSERT INTO profiles (profile_id, account_id, name, maturity, languages) VALUES ($1, $2, $3, $4, $5)', [pid, req.account.account_id, name, maturity, languages]);
  });
  res.status(201).json({ profile_id: pid, name, maturity, languages });
}));
app.post('/profiles/:id/select', account, wrap(async (req, res) => {
  const p = (await pool.query('SELECT * FROM profiles WHERE profile_id = $1 AND account_id = $2', [req.params.id, req.account.account_id])).rows[0];
  if (!p) throw new ApiError(404, 'NOT_FOUND', 'profile not found');
  res.json({ profile_id: p.profile_id, token: issueToken(`prof:${p.profile_id}`, config.authSecret) });
}));

// ================================================================ catalog
const imageUrl = (mediaId, file) => {
  const edge = config.edges[0];
  const exp = Math.floor(Date.now() / 1000 / 86400) * 86400 + 2 * 86400; // day-aligned expiry: the same URL all day (cacheable)
  return `${edge.public}${signCdnPath(`/media/${mediaId}/img/${file}`, exp, config.cdnSecret)}`;
};
async function videoCached(videoId) {
  const hit = await redis.get(`video:${videoId}`);
  if (hit) return { v: JSON.parse(hit), cache: 'HIT' };
  const v = await loadVideo(pool, videoId);
  if (!v) return { v: null, cache: 'MISS' };
  await redis.set(`video:${videoId}`, JSON.stringify(v), 'EX', 300);
  return { v, cache: 'MISS' };
}
app.get('/videos/:id', profile(async (req, res) => {
  const { v, cache } = await videoCached(req.params.id);
  if (!v || !maturityAllowed(req.profile.maturity, v.maturity)) throw new ApiError(404, 'NOT_FOUND', 'title not found');
  res.set('X-Cache', cache).json({
    video_id: v.video_id, title: v.title, synopsis: v.synopsis, genres: v.genres, language: v.language, maturity: v.maturity, release_year: v.release_year,
    duration_s: Number(v.duration_s ?? 0), status: v.media_status, available: v.media_status === 'READY' && isAvailable(v.windows, req.country),
    audio: (v.audio_tracks ?? []).map((a) => a.lang), subtitles: v.subtitle_langs ?? [],
    images: v.media_id && v.media_status === 'READY' ? { poster: imageUrl(v.media_id, 'poster.jpg'), sprite: imageUrl(v.media_id, 'sprite.jpg') } : null,
  });
}));
app.get('/videos/:id/related', profile(async (req, res) => {
  const r = await es('POST', `/${INDEX}/_search`, {
    size: 10, _source: ['video_id', 'title', 'genres'],
    query: { bool: {
      must: [{ more_like_this: { fields: ['genres', 'tags', 'synopsis'], like: [{ _index: INDEX, _id: req.params.id }], min_term_freq: 1, min_doc_freq: 1 } }],
      filter: [{ term: { countries: req.country } }, { terms: { maturity: MATURITY.slice(0, MATURITY.indexOf(req.profile.maturity) + 1) } }] } },
  });
  res.json(r.hits.hits.map((h) => h._source));
}));

async function tasteGenres(pid) {
  return (await redis.zrevrange(`aff:${pid}`, 0, 2)) ?? [];
}
app.get('/search', profile(async (req, res) => {
  const q = String(req.query.q ?? '').slice(0, 100);
  const page = Math.max(1, Number(req.query.page ?? 1));
  const t0 = Date.now();
  const r = await es('POST', `/${INDEX}/_search`, searchBody({ q, country: req.country, maturity: req.profile.maturity, language: req.query.language, genre: req.query.genre,
    tasteGenres: req.query.personalize === 'false' ? [] : await tasteGenres(req.profile.profile_id), from: (page - 1) * 20 }));
  res.json({ took_ms: Date.now() - t0, total: r.hits.total.value, results: r.hits.hits.map((h) => ({ ...h._source, score: Number(h._score.toFixed(3)) })) });
}));
app.get('/search/suggest', profile(async (req, res) => {
  const r = await es('POST', `/${INDEX}/_search`, suggestBody({ prefix: String(req.query.q ?? '').slice(0, 50), country: req.country, maturity: req.profile.maturity }));
  res.json(r.hits.hits.map((h) => h._source.title));
}));

// ================================================================ browse (rows) with a circuit breaker around recommendations
async function continueWatching(p, country) {
  const rows = (await cass.execute('SELECT video_id, position_s, duration_s, updated_at, device FROM viewing_state WHERE profile_id = ?', [p.profile_id])).rows
    .filter((r) => r.duration_s > 0 && r.position_s < r.duration_s * 0.95 && r.position_s > 5)
    .sort((a, b) => b.updated_at - a.updated_at).slice(0, 10);
  const out = [];
  for (const r of rows) {
    const { v } = await videoCached(r.video_id);
    if (v && isAvailable(v.windows, country)) out.push({ video_id: r.video_id, title: v.title, position_s: r.position_s, duration_s: r.duration_s, device: r.device, updated_at: r.updated_at });
  }
  return out;
}
async function popularFallback(country, maturity) {
  const key = `fallback:popular:${country}:${maturity}`;
  const hit = await redis.get(key);
  if (hit) return JSON.parse(hit);
  const rows = (await pool.query(`SELECT v.video_id, v.title FROM videos v JOIN media m USING (media_id) JOIN content_availability a USING (video_id)
     WHERE m.status = 'READY' AND a.country = $1 AND (a.available_from IS NULL OR a.available_from <= now()) AND (a.available_to IS NULL OR a.available_to > now())
       AND v.maturity = ANY($2) ORDER BY v.popularity DESC LIMIT 20`, [country, MATURITY.slice(0, MATURITY.indexOf(maturity) + 1)])).rows;
  const row = [{ title: 'Popular on Netflix', reason: 'fallback (editorial / popularity)', items: rows }];
  await redis.set(key, JSON.stringify(row), 'EX', 60);
  return row;
}
app.get('/browse', profile(async (req, res) => {
  const p = req.profile;
  const [cw, recs] = await Promise.all([
    continueWatching(p, req.country),
    recsBreaker.call(async () => {
      const r = await fetch(`${config.recommendationsUrl}/rows?profile=${p.profile_id}&country=${req.country}&maturity=${p.maturity}`);
      if (!r.ok) throw new Error(`recommendations HTTP ${r.status}`);
      return r.json();
    }, () => popularFallback(req.country, p.maturity)),
  ]);
  const rows = [];
  if (cw.length) rows.push({ title: 'Continue Watching', items: cw });
  rows.push(...recs.value);
  res.set({ 'X-Recs-Source': recs.source, 'X-Recs-Breaker': recs.state }).json({ rows, recommendations: { source: recs.source, breaker: recs.state, stats: recsBreaker.stats } });
}));

// ================================================================ progress / resume (Cassandra, last-write-wins by client time)
app.post('/progress', profile(async (req, res) => {
  const { video_id: vid, position_s: pos, duration_s: dur, device = 'web', client_ts: ts = Date.now() } = req.body ?? {};
  if (!vid || !Number.isFinite(pos)) throw new ApiError(400, 'BAD_PROGRESS', 'video_id and position_s required');
  await producer.send(config.topics.playback, req.profile.profile_id, { type: 'PROGRESS', profile_id: req.profile.profile_id, video_id: vid, position_s: Math.round(pos), duration_s: Math.round(dur ?? 0), device, client_ts: ts, country: req.country });
  res.status(202).json({ accepted: true });
}));
app.get('/progress/:videoId', profile(async (req, res) => {
  const r = (await cass.execute('SELECT position_s, duration_s, device, updated_at FROM viewing_state WHERE profile_id = ? AND video_id = ?', [req.profile.profile_id, req.params.videoId])).rows[0];
  res.json(r ?? { position_s: 0 });
}));
app.get('/me/continue-watching', profile(async (req, res) => res.json(await continueWatching(req.profile, req.country))));

// ================================================================ admin / content ops
app.post('/admin/videos', admin, wrap(async (req, res) => {
  const b = req.body ?? {};
  if (!b.title) throw new ApiError(400, 'BAD_VIDEO', 'title required');
  const vid = id('vid');
  await withTx(pool, async (c) => {
    await c.query(`INSERT INTO videos (video_id, title, synopsis, genres, tags, language, maturity, release_year, media_id, popularity, prefill)
                   VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)`,
    [vid, b.title, b.synopsis ?? '', b.genres ?? [], b.tags ?? [], b.language ?? 'en', b.maturity ?? 'TEEN', b.release_year ?? 2026, b.media_id ?? null, b.popularity ?? 0.1, Boolean(b.prefill)]);
    for (const w of b.availability ?? []) {
      await c.query('INSERT INTO content_availability (video_id, country, available_from, available_to) VALUES ($1, $2, $3, $4)', [vid, w.country, w.from ?? null, w.to ?? null]);
    }
    await outbox(c, config.topics.catalog, vid, { type: 'VIDEO_UPSERTED', video_id: vid });
  });
  res.status(201).json({ video_id: vid });
}));
app.patch('/admin/videos/:id', admin, wrap(async (req, res) => {
  const allowed = ['title', 'synopsis', 'genres', 'tags', 'popularity', 'maturity', 'media_id', 'prefill'];
  const sets = Object.entries(req.body ?? {}).filter(([k]) => allowed.includes(k));
  await withTx(pool, async (c) => {
    if (sets.length) await c.query(`UPDATE videos SET ${sets.map(([k], i) => `${k} = $${i + 2}`).join(', ')}, version = version + 1 WHERE video_id = $1`, [req.params.id, ...sets.map(([, v]) => v)]);
    if (req.body?.availability) {
      await c.query('DELETE FROM content_availability WHERE video_id = $1', [req.params.id]);
      for (const w of req.body.availability) await c.query('INSERT INTO content_availability (video_id, country, available_from, available_to) VALUES ($1, $2, $3, $4)', [req.params.id, w.country, w.from ?? null, w.to ?? null]);
      await c.query('UPDATE videos SET version = version + 1 WHERE video_id = $1', [req.params.id]);
    }
    await outbox(c, config.topics.catalog, req.params.id, { type: 'VIDEO_UPSERTED', video_id: req.params.id });
  });
  res.json({ video_id: req.params.id });
}));
app.get('/admin/media/:id', admin, wrap(async (req, res) => {
  const m = (await pool.query('SELECT media_id, status, duration_s, source_height, audio_tracks, subtitle_langs, renditions, chunks, error, processing_started_at, ready_at FROM media WHERE media_id = $1', [req.params.id])).rows[0];
  if (!m) throw new ApiError(404, 'NOT_FOUND', 'media not found');
  const tasks = (await pool.query('SELECT task_id, kind, chunk, rendition, lang, status, attempts, worker, encode_ms, error FROM encode_tasks WHERE media_id = $1 ORDER BY kind, chunk, rendition', [req.params.id])).rows;
  const tracks = (await pool.query('SELECT track, count(*)::int AS segments, sum(duration)::float AS seconds, sum(bytes)::bigint AS bytes FROM media_segments WHERE media_id = $1 GROUP BY track ORDER BY track', [req.params.id])).rows;
  res.json({ ...m, tasks, tracks });
}));
app.post('/admin/prefill/:videoId', admin, wrap(async (req, res) => {
  await withTx(pool, (c) => outbox(c, config.topics.catalog, req.params.videoId, { type: 'PREFILL_REQUESTED', video_id: req.params.videoId }));
  res.status(202).json({ queued: true });
}));
app.post('/admin/chaos/encoder-crash', admin, wrap(async (_req, res) => { await redis.set('chaos:encoder:crash_next', '1', 'EX', 300); res.json({ armed: true }); }));
app.get('/admin/qoe', admin, wrap(async (_req, res) => {
  const out = {};
  for (const e of config.edges) out[e.id] = { ...(await redis.hgetall(`qoe:${e.id}`)), degraded: Boolean(await redis.exists(`edge:degraded:${e.id}`)), down: Boolean(await redis.exists(`edge:down:${e.id}`)) };
  res.json(out);
}));
app.get('/traces/:id', wrap(async (req, res) => {
  const spans = (await redis.lrange(`trace:${req.params.id}`, 0, -1)).map((x) => JSON.parse(x)).sort((a, b) => a.at - b.at);
  res.json(spans.map((s) => ({ ...s, t_ms: s.at - (spans[0]?.at ?? 0) })));
}));

// eslint-disable-next-line no-unused-vars
app.use((err, _req, res, _next) => {
  if (err.type === 'entity.parse.failed') return res.status(400).json({ code: 'BAD_JSON' });
  const status = err.status ?? 500;
  if (status >= 500) console.error('[api]', err);
  return res.status(status).json({ code: err.code ?? 'INTERNAL', error: status >= 500 ? 'internal error' : err.message, ...err.extra });
});
app.listen(config.port, () => console.log(`[api] :${config.port}`));
