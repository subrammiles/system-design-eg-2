// Signaling server: everything EXCEPT media. (HTTPS + WebSocket; media never passes through here.)
//
//   REST  POST /meetings {topic, passcode, e2ee}         create (host token)
//         POST /meetings/:id/join {name, passcode}       passcode check -> join token
//         GET  /meetings/:id/chat                        persisted chat history
//         POST /meetings/:id/recording/start|stop        server-side recording (refused for E2EE meetings)
//         GET  /meetings/:id/recordings  GET /recordings/:meeting/:file
//   WS    join      offer {codecs, simulcast, region, publicKey} -> answer: negotiated codecs, the SFU for the
//                   client's region (geo routing), ICE credentials, SSRCs, STUN/TURN servers, roster, chat
//         chat / mute / screen / leave, E2EE key relay (sealed blobs only)
//   SFU events (Redis): active speaker, participant lost; SFU heartbeats -> dead SFU = MIGRATE its
//         participants to a live SFU (clients redo ICE; the meeting continues)
import express from 'express';
import { randomBytes, randomInt, scrypt as scryptCb, timingSafeEqual } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { readdir, stat } from 'node:fs/promises';
import http from 'node:http';
import { join } from 'node:path';
import { promisify } from 'node:util';
import Redis from 'ioredis';
import pg from 'pg';
import { WebSocketServer } from 'ws';
import { issueToken, verifyToken } from '../shared/auth.js';
import { config, sfuById } from '../shared/config.js';

const scrypt = promisify(scryptCb);
const pool = new pg.Pool({ connectionString: config.databaseUrl, max: 10 });
const redis = new Redis(config.redisUrl);
const sub = new Redis(config.redisUrl);
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), '[signaling]', ...a);
const SUPPORTED = { video: ['VP8'], audio: ['opus'] };
const sockets = new Map(); // pid -> ws (this instance)

// ---------------------------------------------------------------- helpers
const token = (claims) => issueToken(JSON.stringify(claims), config.authSecret);
const claimsOf = (t) => { const s = verifyToken(t, config.authSecret); try { return s ? JSON.parse(s) : null; } catch { return null; } };
async function aliveSfus() {
  const all = Object.values(await redis.hgetall('sfu:nodes')).map((x) => JSON.parse(x));
  return all.filter((s) => Date.now() - s.at < config.sfuDeadMs);
}
async function pickSfu(region) {
  const alive = await aliveSfus();
  if (!alive.length) throw Object.assign(new Error('no media servers available'), { status: 503 });
  return (alive.filter((s) => s.region === region).sort((a, b) => a.sessions - b.sessions)[0] ?? alive.sort((a, b) => a.sessions - b.sessions)[0]).id;
}
async function newSsrc() {
  for (;;) { const s = randomInt(1, 2 ** 31); if (await redis.sadd('ssrcs', s)) return s; }
}
const roster = async (room) => Object.values(await redis.hgetall(`room:${room}`)).map((x) => JSON.parse(x));
async function publishRoster(room) {
  await redis.publish('rooms', JSON.stringify({ type: 'roster', room, participants: await roster(room) }));
}
const visible = (p) => ({ pid: p.pid, name: p.name, sfu: p.sfu, region: p.region, ssrcs: p.ssrcs, muted: p.muted, sharing: p.sharing, publicKey: p.publicKey });
/** Fan-out to everyone in a room, across signaling instances (Redis pub/sub). */
const toRoom = (room, msg) => redis.publish('room-ws', JSON.stringify({ room, msg }));
const toPid = (pid, msg) => redis.publish('room-ws', JSON.stringify({ pid, msg }));

async function assignMedia(room, p) {
  const sfu = await pickSfu(p.region);
  const ice = { ufrag: randomBytes(4).toString('hex'), pwd: randomBytes(16).toString('hex') };
  Object.assign(p, { sfu });
  await redis.hset(`room:${room}`, p.pid, JSON.stringify(p));
  await redis.publish(`sfu:${sfu}`, JSON.stringify({ type: 'join', room, ufrag: ice.ufrag, pwd: ice.pwd, participant: p }));
  await publishRoster(room);
  const s = sfuById(sfu);
  return { sfu: { id: sfu, region: s.region, host: s.public.host, port: s.public.port, internal: s.internal, ufrag: ice.ufrag, pwd: ice.pwd } };
}

// ---------------------------------------------------------------- REST
const app = express();
app.use(express.json());
const wrap = (fn) => (req, res, next) => Promise.resolve(fn(req, res)).catch(next);
app.get('/health', (_req, res) => res.json({ ok: true }));
app.post('/meetings', wrap(async (req, res) => {
  const { topic = 'Meeting', passcode, e2ee = false, host_name: host = 'Host' } = req.body ?? {};
  if (!/^\w{4,20}$/.test(passcode ?? '')) return res.status(400).json({ code: 'BAD_PASSCODE', error: 'passcode: 4-20 letters/digits' });
  const id = String(randomInt(100_000_000, 999_999_999));
  const salt = randomBytes(16);
  await pool.query('INSERT INTO meetings (meeting_id, topic, host_name, passcode_hash, e2ee) VALUES ($1, $2, $3, $4, $5)',
    [id, topic, host, `${salt.toString('hex')}:${(await scrypt(passcode, salt, 32)).toString('hex')}`, Boolean(e2ee)]);
  return res.status(201).json({ meeting_id: id, e2ee: Boolean(e2ee), host_token: token({ m: id, host: true }) });
}));
app.post('/meetings/:id/join', wrap(async (req, res) => {
  const m = (await pool.query('SELECT * FROM meetings WHERE meeting_id = $1', [req.params.id])).rows[0];
  if (!m) return res.status(404).json({ code: 'NO_MEETING' });
  const [salt, hash] = m.passcode_hash.split(':');
  const ok = timingSafeEqual(await scrypt(String(req.body?.passcode ?? ''), Buffer.from(salt, 'hex'), 32), Buffer.from(hash, 'hex'));
  if (!ok) return res.status(403).json({ code: 'WRONG_PASSCODE', error: 'wrong meeting passcode' });
  const host = claimsOf(req.get('x-host-token'))?.host && claimsOf(req.get('x-host-token')).m === m.meeting_id;
  const pid = `p_${randomBytes(4).toString('hex')}`;
  return res.json({ token: token({ m: m.meeting_id, pid, name: String(req.body?.name ?? 'Guest').slice(0, 40), role: host ? 'host' : 'guest' }), pid, e2ee: m.e2ee });
}));
app.post('/meetings/:id/recorder-token', wrap(async (req, res) => {
  if (req.get('x-service-token') !== config.serviceToken) return res.status(403).json({ code: 'FORBIDDEN' });
  res.json({ token: token({ m: req.params.id, pid: `rec_${randomBytes(3).toString('hex')}`, name: 'Cloud recorder', role: 'recorder' }) });
}));
app.get('/meetings/:id/chat', wrap(async (req, res) => {
  res.json((await pool.query('SELECT name, text, created_at FROM chat_messages WHERE meeting_id = $1 ORDER BY id', [req.params.id])).rows);
}));
app.post('/meetings/:id/recording/:action', wrap(async (req, res) => {
  const c = claimsOf(req.get('x-host-token'));
  if (!c?.host || c.m !== req.params.id) return res.status(403).json({ code: 'HOST_ONLY' });
  const m = (await pool.query('SELECT e2ee FROM meetings WHERE meeting_id = $1', [req.params.id])).rows[0];
  if (m.e2ee) return res.status(409).json({ code: 'E2EE_NO_CLOUD_RECORDING', error: 'end-to-end encrypted meetings cannot be recorded in the cloud: the servers cannot see the media' });
  await redis.publish('recorder', JSON.stringify({ meeting: req.params.id, action: req.params.action }));
  return res.status(202).json({ recording: req.params.action === 'start' });
}));
app.get('/meetings/:id/recordings', wrap(async (req, res) => {
  const dir = join(config.recordingsDir, req.params.id.replace(/\D/g, ''));
  const files = await readdir(dir).catch(() => []);
  res.json(await Promise.all(files.filter((f) => f.endsWith('.webm')).map(async (f) => ({ file: f, bytes: (await stat(join(dir, f))).size, url: `/recordings/${req.params.id}/${f}` }))));
}));
app.get('/recordings/:id/:file', (req, res) => {
  res.type('video/webm');
  createReadStream(join(config.recordingsDir, req.params.id.replace(/\D/g, ''), req.params.file.replace(/[^\w.-]/g, ''))).on('error', () => res.status(404).end()).pipe(res);
});
app.get('/admin/rooms/:id', wrap(async (req, res) => res.json({ roster: await roster(req.params.id), sfus: await aliveSfus() })));
// eslint-disable-next-line no-unused-vars
app.use((err, _req, res, _next) => { if ((err.status ?? 500) >= 500) console.error(err); res.status(err.status ?? 500).json({ code: 'ERROR', error: err.message }); });

// ---------------------------------------------------------------- WebSocket
const server = http.createServer(app);
const wss = new WebSocketServer({ server, path: '/ws' });
wss.on('connection', (ws, req) => {
  const c = claimsOf(new URL(req.url, 'http://x').searchParams.get('token'));
  if (!c?.pid) return ws.close(4001, 'unauthorized');
  let me = null;
  const reply = (m) => ws.readyState === ws.OPEN && ws.send(JSON.stringify(m));
  ws.on('message', async (raw) => {
    try {
      const m = JSON.parse(raw);
      if (m.type === 'join' && !me) {
        // "SDP offer/answer", reduced to what matters: codecs, simulcast, network path.
        const video = SUPPORTED.video.find((x) => m.codecs?.video?.includes(x));
        const audio = SUPPORTED.audio.find((x) => m.codecs?.audio?.includes(x));
        if (!video || !audio) return reply({ type: 'error', code: 'NO_COMMON_CODEC', error: `server supports ${SUPPORTED.video}/${SUPPORTED.audio}` });
        const meeting = (await pool.query('SELECT * FROM meetings WHERE meeting_id = $1', [c.m])).rows[0];
        me = { pid: c.pid, name: c.name, role: c.role, region: m.region ?? 'asia', publicKey: m.publicKey ?? null, muted: false, sharing: false,
          ssrcs: { audio: await newSsrc(), video: [await newSsrc(), await newSsrc(), await newSsrc()], screen: await newSsrc() } };
        sockets.set(me.pid, ws);
        await redis.sadd(`room-members:${c.m}`, me.pid);
        const media = await assignMedia(c.m, me);
        await pool.query('INSERT INTO participants (meeting_id, pid, name, role, region, sfu) VALUES ($1, $2, $3, $4, $5, $6)', [c.m, me.pid, me.name, me.role, me.region, me.sfu]);
        const others = (await roster(c.m)).filter((p) => p.pid !== me.pid && p.role !== 'recorder');
        reply({ type: 'joined', pid: me.pid, role: me.role, codecs: { video, audio }, simulcast: true, ssrcs: me.ssrcs, ...media,
          stun: config.stun, turn: config.turn, participants: others.map(visible), e2ee: meeting.e2ee,
          chat: (await pool.query('SELECT name, text, created_at FROM chat_messages WHERE meeting_id = $1 ORDER BY id DESC LIMIT 50', [c.m])).rows.reverse() });
        if (me.role !== 'recorder') await toRoom(c.m, { type: 'participant_joined', participant: visible(me) });
        if (meeting.e2ee && me.role !== 'host') {
          const host = (await roster(c.m)).find((p) => p.role === 'host');
          if (host) await toPid(host.pid, { type: 'key_request', from: me.pid, publicKey: me.publicKey });
        }
        log(`${me.name} (${me.role}, ${me.region}) joined ${c.m} on ${me.sfu}`);
        return undefined;
      }
      if (!me) return reply({ type: 'error', error: 'join first' });
      if (m.type === 'chat') {
        const text = String(m.text ?? '').slice(0, 2000);
        await pool.query('INSERT INTO chat_messages (meeting_id, pid, name, text) VALUES ($1, $2, $3, $4)', [c.m, me.pid, me.name, text]);
        await toRoom(c.m, { type: 'chat', from: me.name, pid: me.pid, text, at: Date.now() });
      } else if (m.type === 'mute' || m.type === 'screen') {
        if (m.type === 'mute') me.muted = Boolean(m.on); else me.sharing = Boolean(m.on);
        await redis.hset(`room:${c.m}`, me.pid, JSON.stringify(me));
        await toRoom(c.m, { type: m.type, pid: me.pid, on: Boolean(m.on) });
      } else if (m.type === 'key_grant' && me.role === 'host') {
        await toPid(m.to, { type: 'key_grant', sealed: m.sealed, hostPublicKey: me.publicKey }); // opaque to the server
      }
    } catch (err) { reply({ type: 'error', error: err.message }); }
    return undefined;
  });
  ws.on('close', async () => {
    if (!me) return;
    sockets.delete(me.pid);
    await leave(c.m, me.pid);
  });
  return undefined;
});
async function leave(room, pid) {
  const raw = await redis.hget(`room:${room}`, pid);
  if (!raw) return;
  const p = JSON.parse(raw);
  await redis.hdel(`room:${room}`, pid);
  await redis.srem(`room-members:${room}`, pid);
  await redis.publish(`sfu:${p.sfu}`, JSON.stringify({ type: 'leave', room, pid }));
  await publishRoster(room);
  await pool.query('UPDATE participants SET left_at = now() WHERE meeting_id = $1 AND pid = $2 AND left_at IS NULL', [room, pid]);
  if (p.role !== 'recorder') await toRoom(room, { type: 'participant_left', pid });
}

await sub.subscribe('room-ws', 'signal');
const lastSpeaker = new Map();
sub.on('message', async (ch, raw) => {
  const e = JSON.parse(raw);
  if (ch === 'room-ws') {
    if (e.pid) { const ws = sockets.get(e.pid); if (ws?.readyState === ws.OPEN) ws.send(JSON.stringify(e.msg)); return; }
    for (const pid of await redis.smembers(`room-members:${e.room}`)) { const ws = sockets.get(pid); if (ws?.readyState === ws.OPEN) ws.send(JSON.stringify(e.msg)); }
    return;
  }
  if (e.type === 'active_speaker' && lastSpeaker.get(e.room) !== e.pid) { lastSpeaker.set(e.room, e.pid); await toRoom(e.room, { type: 'active_speaker', pid: e.pid }); }
});

// ---------------------------------------------------------------- SFU failure -> migrate
setInterval(async () => {
  try {
    const alive = new Set((await aliveSfus()).map((s) => s.id));
    if (!alive.size) return;
    for (const k of await redis.keys('room:*')) {
      const room = k.slice(5);
      for (const p of await roster(room)) {
        if (alive.has(p.sfu)) continue;
        const dead = p.sfu;
        const media = await assignMedia(room, p);
        await toPid(p.pid, { type: 'migrate', reason: `${dead} is down`, ...media });
        log(`${p.name}: ${dead} is down -> migrated to ${media.sfu.id}`);
      }
    }
  } catch (err) { console.error('[signaling] failover', err.message); }
}, 1000).unref();

server.listen(config.port, () => log(`:${config.port} (REST + /ws)`));
