// Playback service: decides WHO may play WHAT, WHERE FROM, in which QUALITY - never serves video bytes.
//
//   GET    /play/:videoId?device&max_height  entitlement checks -> playback session:
//            maturity, licensing window for the viewer's country (451 if not licensed there),
//            plan's concurrent-stream limit (409), plan max resolution x device capability,
//            CDN edge for the viewer's region, steered away from DOWN / QoE-degraded edges,
//            resume position (Cassandra)
//   GET    /manifest/:sid/master.m3u8?t     DYNAMIC master playlist: only entitled renditions, audio and
//                                           subtitle tracks with the profile's languages first
//   GET    /manifest/:sid/{v|a|s}/:x.m3u8?t media playlists: segment URLs SIGNED for the chosen edge
//                                           (nginx secure_link, expire with the session), key URI ->
//   GET    /license/:sid?t                  license server: the AES-128 content key, only for a live
//                                           session (rate-limited); keys are envelope-encrypted at rest
//   POST   /sessions/:sid/heartbeat?t       keeps the stream slot, carries QoE + progress -> Kafka
//   DELETE /sessions/:sid?t                 frees the stream slot
import express from 'express';
import { randomBytes } from 'node:crypto';
import { verifyToken } from '../shared/auth.js';
import { loadVideo } from '../shared/catalog.js';
import { createCassandra, createPg, createProducer, createRedis, retry, tracer } from '../shared/clients.js';
import { config } from '../shared/config.js';
import { allowedRenditions, isAvailable, masterPlaylist, maturityAllowed, mediaPlaylist, pickEdge, signCdnPath, signSession, unwrapKey, verifySession } from '../shared/rules.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1 FROM media LIMIT 1'));
const redis = createRedis();
const cass = createCassandra();
await retry('cassandra', () => cass.connect());
const producer = await createProducer();
const trace = tracer(redis, 'playback');
const P = config.playback;
const app = express();
app.use(express.json({ limit: '64kb' }));
const wrap = (fn) => (req, res, next) => Promise.resolve(fn(req, res)).catch(next);
class HttpError extends Error { constructor(status, code, message, extra = {}) { super(message); Object.assign(this, { status, code, extra }); } }
app.use((req, _res, next) => { req.traceId = req.get('x-request-id') ?? randomBytes(8).toString('hex'); next(); });
app.get('/health', (_req, res) => res.json({ ok: true }));

// ---------------------------------------------------------------- edge health (DOWN detection)
setInterval(async () => {
  for (const e of config.edges) {
    const ok = await fetch(`${e.internal}/health`, { signal: AbortSignal.timeout(1500) }).then((r) => r.ok).catch(() => false);
    if (ok) await redis.del(`edge:down:${e.id}`); else await redis.set(`edge:down:${e.id}`, '1', 'EX', 15);
  }
}, 3000).unref();

async function profileCtx(req) {
  const sub = verifyToken((req.get('authorization') ?? '').replace(/^Bearer /i, ''), config.authSecret);
  if (!sub?.startsWith('prof:')) throw new HttpError(401, 'UNAUTHORIZED', 'profile token required');
  const pid = sub.slice(5);
  const cached = await redis.get(`session:${pid}`);
  if (cached) return JSON.parse(cached);
  const row = (await pool.query('SELECT p.*, a.plan, a.country AS home_country FROM profiles p JOIN accounts a USING (account_id) WHERE p.profile_id = $1', [pid])).rows[0];
  if (!row) throw new HttpError(401, 'UNAUTHORIZED', 'unknown profile');
  await redis.set(`session:${pid}`, JSON.stringify(row), 'EX', 300);
  return row;
}
async function mediaInfo(mediaId) {
  const k = `mediainfo:${mediaId}`;
  const hit = await redis.get(k);
  if (hit) return JSON.parse(hit);
  const m = (await pool.query('SELECT m.*, c.iv FROM media m JOIN content_keys c USING (key_id) WHERE media_id = $1', [mediaId])).rows[0];
  const segs = (await pool.query('SELECT track, duration, path FROM media_segments WHERE media_id = $1 ORDER BY track, seq', [mediaId])).rows;
  const tracks = {};
  for (const s of segs) (tracks[s.track] ??= []).push({ duration: Number(s.duration), path: s.path });
  const info = { media_id: mediaId, duration_s: Number(m.duration_s), renditions: m.renditions, audio: m.audio_tracks.map((a) => a.lang), subtitles: m.subtitle_langs, iv: m.iv.toString('hex'), key_id: m.key_id, tracks };
  await redis.set(k, JSON.stringify(info), 'EX', 3600);
  return info;
}

// Concurrent streams per account: ZSET streams:{account} = session -> last heartbeat. Atomic check-and-add.
const CLAIM = `
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', ARGV[1])
if redis.call('ZSCORE', KEYS[1], ARGV[3]) then redis.call('ZADD', KEYS[1], ARGV[2], ARGV[3]) return 1 end
if redis.call('ZCARD', KEYS[1]) >= tonumber(ARGV[4]) then return 0 end
redis.call('ZADD', KEYS[1], ARGV[2], ARGV[3]) redis.call('EXPIRE', KEYS[1], 86400) return 1`;
const claimStream = (account, sid, limit) => redis.eval(CLAIM, 1, `streams:${account}`, Date.now() - P.heartbeatTimeoutS * 1000, Date.now(), sid, limit);

app.get('/play/:videoId', wrap(async (req, res) => {
  const p = await profileCtx(req);
  const country = (req.get('x-country') ?? p.home_country).toUpperCase();
  const region = req.get('x-region') ?? 'south';
  const v = await loadVideo(pool, req.params.videoId);
  if (!v || !maturityAllowed(p.maturity, v.maturity)) throw new HttpError(404, 'NOT_FOUND', 'title not found');
  if (v.media_status !== 'READY') throw new HttpError(409, 'NOT_READY', 'title is still being processed');
  if (!isAvailable(v.windows, country)) throw new HttpError(451, 'GEO_BLOCKED', `not available in ${country}`);
  const plan = config.plans[p.plan];
  const sid = `ps_${randomBytes(9).toString('hex')}`;
  if (!(await claimStream(p.account_id, sid, plan.streams))) {
    const active = await redis.zrange(`streams:${p.account_id}`, 0, -1);
    const devices = await Promise.all(active.map(async (s) => JSON.parse((await redis.get(`psess:${s}`)) ?? '{}').device));
    throw new HttpError(409, 'TOO_MANY_STREAMS', `your ${p.plan} plan allows ${plan.streams} screen(s) at a time`, { active_devices: devices });
  }
  const [down, degraded] = await Promise.all(config.edges.map(async (e) => [e.id, await redis.exists(`edge:down:${e.id}`), await redis.exists(`edge:degraded:${e.id}`)]))
    .then((rows) => [new Set(rows.filter((r) => r[1]).map((r) => r[0])), new Set(rows.filter((r) => r[2]).map((r) => r[0]))]);
  const edge = pickEdge(config.edges, region, { down, degraded });
  const exp = Math.floor(Date.now() / 1000) + P.sessionTtlS;
  const deviceMax = Number(req.query.max_height ?? 1080);
  const session = { sid, profile_id: p.profile_id, account_id: p.account_id, video_id: v.video_id, media_id: v.media_id, plan_max: plan.maxHeight,
    device_max: deviceMax, langs: p.languages, edge: edge.id, country, device: String(req.query.device ?? 'web'), exp, trace_id: req.traceId };
  await redis.set(`psess:${sid}`, JSON.stringify(session), 'EX', P.sessionTtlS);
  const resume = (await cass.execute('SELECT position_s, duration_s FROM viewing_state WHERE profile_id = ? AND video_id = ?', [p.profile_id, v.video_id])).rows[0];
  const t = signSession(sid, exp, config.manifestSecret);
  const base = `${config.publicGatewayUrl}/playback`;
  await producer.send(config.topics.playback, p.profile_id, { type: 'PLAY_START', profile_id: p.profile_id, video_id: v.video_id, country, edge: edge.id, device: session.device, client_ts: Date.now() }, req.traceId);
  await trace(req.traceId, 'play.authorized', { video_id: v.video_id, edge: edge.id, steered: edge.region !== region, plan: p.plan });
  res.json({
    session_id: sid, manifest_url: `${base}/manifest/${sid}/master.m3u8?t=${t}`, license_url: `${base}/license/${sid}?t=${t}`,
    heartbeat_url: `${base}/sessions/${sid}/heartbeat?t=${t}`, heartbeat_interval_s: 10,
    edge: edge.id, steered_away_from: edge.region !== region ? config.edges.find((e) => e.region === region)?.id : undefined,
    max_resolution: `${Math.min(plan.maxHeight, deviceMax)}p`, resume_position_s: resume && resume.position_s < resume.duration_s * 0.95 ? resume.position_s : 0,
    expires_at: new Date(exp * 1000).toISOString(),
  });
}));

/** Session check for manifest / license calls: valid signature, session exists, stream slot still held. */
async function liveSession(req) {
  const sid = req.params.sid;
  if (!verifySession(sid, req.query.t, config.manifestSecret)) throw new HttpError(403, 'BAD_TOKEN', 'invalid or expired playback token');
  const s = JSON.parse((await redis.get(`psess:${sid}`)) ?? 'null');
  if (!s) throw new HttpError(410, 'SESSION_GONE', 'playback session ended');
  if ((await redis.zscore(`streams:${s.account_id}`, sid)) === null) throw new HttpError(410, 'STREAM_RELEASED', 'this stream no longer holds a screen');
  return s;
}
const playlist = (res, body) => res.type('application/vnd.apple.mpegurl').set('Cache-Control', 'private, no-store').send(body);

app.get('/manifest/:sid/master.m3u8', wrap(async (req, res) => {
  const s = await liveSession(req);
  const m = await mediaInfo(s.media_id);
  const rends = allowedRenditions(m.renditions, { planMaxHeight: s.plan_max, deviceMaxHeight: s.device_max });
  const uri = (p) => `${config.publicGatewayUrl}/playback/manifest/${s.sid}/${p}.m3u8?t=${req.query.t}`;
  playlist(res, masterPlaylist({ renditions: rends, audio: m.audio, subtitles: m.subtitles, preferredLangs: s.langs, uri }));
}));
app.get('/manifest/:sid/:kind/:name.m3u8', wrap(async (req, res) => {
  const s = await liveSession(req);
  const m = await mediaInfo(s.media_id);
  const edge = config.edges.find((e) => e.id === s.edge);
  const segmentUrl = (path) => `${edge.public}${signCdnPath(`/media/${path}`, s.exp, config.cdnSecret)}`;
  const { kind, name } = req.params;
  if (kind === 's') {
    if (!m.subtitles.includes(name)) throw new HttpError(404, 'NOT_FOUND', 'no such subtitle track');
    return playlist(res, mediaPlaylist({ segments: [{ duration: m.duration_s, path: `${s.media_id}/subs/${name}.vtt` }], segmentUrl }));
  }
  let segs;
  if (kind === 'v') {
    // Enforced here too: editing the master playlist URL must not unlock a higher rendition.
    if (!allowedRenditions(m.renditions, { planMaxHeight: s.plan_max, deviceMaxHeight: s.device_max }).some((r) => r.name === name)) {
      throw new HttpError(403, 'RENDITION_NOT_ENTITLED', `${name} is not included in this plan/device`);
    }
    segs = m.tracks[`v:${name}`];
  } else if (kind === 'a') segs = m.tracks[`a:${name}`];
  if (!segs) throw new HttpError(404, 'NOT_FOUND', 'no such track');
  return playlist(res, mediaPlaylist({ segments: segs, keyUri: `${config.publicGatewayUrl}/playback/license/${s.sid}?t=${req.query.t}`, iv: Buffer.from(m.iv, 'hex'), segmentUrl }));
}));

app.get('/license/:sid', wrap(async (req, res) => {
  const s = await liveSession(req);
  const minute = Math.floor(Date.now() / 60_000);
  const n = await redis.incr(`lic:${s.sid}:${minute}`);
  await redis.expire(`lic:${s.sid}:${minute}`, 120);
  if (n > P.licensePerMinute) throw new HttpError(429, 'LICENSE_RATE', 'too many license requests');
  const m = await mediaInfo(s.media_id);
  const k = (await pool.query('SELECT wrapped FROM content_keys WHERE key_id = $1', [m.key_id])).rows[0];
  await trace(s.trace_id, 'license.issued', { sid: s.sid });
  res.type('application/octet-stream').set('Cache-Control', 'no-store').send(unwrapKey(k.wrapped, config.kek));
}));

app.post('/sessions/:sid/heartbeat', wrap(async (req, res) => {
  const s = await liveSession(req);
  await redis.zadd(`streams:${s.account_id}`, Date.now(), s.sid);
  const b = req.body ?? {};
  await producer.send(config.topics.playback, s.profile_id, {
    type: 'HEARTBEAT', profile_id: s.profile_id, video_id: s.video_id, edge: s.edge, country: s.country, device: s.device,
    position_s: Math.round(b.position_s ?? 0), duration_s: Math.round(b.duration_s ?? 0), bitrate_kbps: b.bitrate_kbps ?? 0,
    rebuffer_ms: b.rebuffer_ms ?? 0, played_ms: b.played_ms ?? 0, startup_ms: b.startup_ms, client_ts: b.client_ts ?? Date.now(),
  });
  res.json({ ok: true });
}));
app.delete('/sessions/:sid', wrap(async (req, res) => {
  const s = await liveSession(req);
  await redis.multi().zrem(`streams:${s.account_id}`, s.sid).del(`psess:${s.sid}`).exec();
  res.json({ released: true });
}));

// eslint-disable-next-line no-unused-vars
app.use((err, _req, res, _next) => {
  const status = err.status ?? 500;
  if (status >= 500) console.error('[playback]', err);
  res.status(status).json({ code: err.code ?? 'INTERNAL', error: status >= 500 ? 'internal error' : err.message, ...err.extra });
});
app.listen(config.port, () => console.log(`[playback] :${config.port}`));
