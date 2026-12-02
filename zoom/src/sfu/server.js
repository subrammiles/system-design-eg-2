// SFU media server (Selective Forwarding Unit) - one per region. Everything on ONE UDP port
// (demuxed by first byte, RFC 7983), ICE-lite (it answers connectivity checks, never initiates).
//
//   STUN  binding requests signed with the session's ICE password -> learn/refresh the client address
//         (the address the packets really come from: the client's NAT mapping)
//   RTP   from a publisher: NEVER decoded or re-encoded - only routed:
//           audio   forwarded to everyone in small rooms; in big rooms only the 3 loudest speakers
//           video   3 simulcast layers come in; each subscriber gets ONE, chosen from its bandwidth
//                   estimate (REMB); a layer switch waits for a key frame of the new layer; SSRC /
//                   sequence / timestamp are rewritten so each subscriber sees one continuous stream
//           big rooms: only the last-N active speakers' video is forwarded; screen share always
//           cascade: a publisher's packets cross to another region's SFU ONCE, whatever the number
//                   of viewers there
//   RTCP  NACK -> retransmit from the per-subscriber packet cache;  PLI -> to the publisher;
//         REMB -> subscriber bandwidth estimate;  RR -> loss stats
// Control: Redis (room rosters and session credentials from signaling, heartbeats, events back).
import dgram from 'node:dgram';
import dns from 'node:dns/promises';
import http from 'node:http';
import Redis from 'ioredis';
import { startsVp8Keyframe } from '../shared/codec.js';
import { config, sfuById } from '../shared/config.js';
import { buildNack, buildPli, packetKind, parseRtcp, parseRtp, rewriteRtp, seqDiff } from '../shared/rtp.js';
import { StreamRewriter, chooseLayer, forwardingPlan, speakerOrder, videosThatFit } from '../shared/sfu-rules.js';
import { bindingSuccess, checkIntegrity, parseStun } from '../shared/stun.js';

const self = sfuById(config.sfuId);
const redis = new Redis(config.redisUrl);
const sub = new Redis(config.redisUrl);
const sock = dgram.createSocket('udp4');
const L = config.media.layers;
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), `[${self.id}]`, ...a);

const sessions = new Map();   // ICE ufrag -> session (local participants)
const byAddr = new Map();     // "ip:port" -> session
const pubs = new Map();       // ssrc -> {pid, room, kind, layer, local}
const rooms = new Map();      // room -> {participants: Map pid -> info, lastSpokeAt, dominant, plans}
const peers = new Map();      // "ip:port" -> peer SFU id (cascade)
const inCache = new Map();    // ssrc -> Map seq -> packet (to serve cascade NACKs)
const inSeq = new Map();      // ssrc -> highest seq seen (upstream loss detection)
const stats = { in_pkts: 0, in_bytes: 0, out_pkts: 0, out_bytes: 0, retransmits: 0, nack_misses: 0, plis: 0, upstream_nacks: 0, cascade_out: 0, cascade_in: 0, layer_switches: 0, stun: 0 };
const key = (a) => `${a.address}:${a.port}`;

function send(buf, addr) { sock.send(buf, addr.port, addr.address); }
function sendTo(s, buf) { if (!s.addr) return; send(buf, s.addr); s.sentBytes += buf.length; stats.out_pkts++; stats.out_bytes += buf.length; }

// ---------------------------------------------------------------- control plane (from signaling)
function room(id) {
  if (!rooms.has(id)) rooms.set(id, { participants: new Map(), lastSpokeAt: new Map(), dominant: null, plans: new Map() });
  return rooms.get(id);
}
function applyRoster(r, participants) {
  const R = room(r);
  for (const [pid] of R.participants) if (!participants.some((p) => p.pid === pid)) R.participants.delete(pid);
  for (const ssrc of [...pubs.keys()]) if (pubs.get(ssrc).room === r && !participants.some((p) => p.pid === pubs.get(ssrc).pid)) pubs.delete(ssrc);
  for (const p of participants) {
    R.participants.set(p.pid, p);
    const local = p.sfu === self.id;
    pubs.set(p.ssrcs.audio, { pid: p.pid, room: r, kind: 'audio', layer: 0, local, canonical: p.ssrcs.audio });
    p.ssrcs.video.forEach((s, layer) => pubs.set(s, { pid: p.pid, room: r, kind: 'video', layer, local, canonical: p.ssrcs.video[0] }));
    pubs.set(p.ssrcs.screen, { pid: p.pid, room: r, kind: 'screen', layer: 0, local, canonical: p.ssrcs.screen });
  }
  if (![...R.participants.values()].some((p) => p.sfu === self.id)) rooms.delete(r); // nobody here: forget the room
}
await sub.subscribe(`sfu:${self.id}`, 'rooms');
sub.on('message', (ch, raw) => {
  const m = JSON.parse(raw);
  if (ch === 'rooms' && m.type === 'roster') {
    if (rooms.has(m.room) || m.participants.some((p) => p.sfu === self.id)) applyRoster(m.room, m.participants);
    return;
  }
  if (m.type === 'join') {
    for (const [u, s] of sessions) if (s.pid === m.participant.pid) { sessions.delete(u); if (s.addr) byAddr.delete(key(s.addr)); }
    sessions.set(m.ufrag, { ...m.participant, room: m.room, ufrag: m.ufrag, pwd: m.pwd, addr: null, lastConsent: Date.now(), estimate: 1_500_000,
      targetLayer: 1, out: new Map(), outBySsrc: new Map(), sentBytes: 0, lastPli: 0, rr: {} });
    log(`session ${m.participant.name} (${m.participant.role}) in ${m.room}`);
  }
  if (m.type === 'leave') {
    for (const [u, s] of sessions) if (s.pid === m.pid) { sessions.delete(u); if (s.addr) byAddr.delete(key(s.addr)); }
  }
});

// ---------------------------------------------------------------- media plane
function outStream(s, pub) {
  const k = `${pub.pid}:${pub.kind}`;
  let o = s.out.get(k);
  if (!o) {
    o = { ssrc: pub.canonical, kind: pub.kind, pid: pub.pid, seq: 0, rewriter: new StreamRewriter(pub.kind === 'screen' ? 0 : s.targetLayer), cache: new Map(), paused: false, retransmits: 0, lastKeyWanted: 0 };
    s.out.set(k, o);
    s.outBySsrc.set(pub.canonical, o);
  }
  return o;
}
function cache(map, seq, pkt, max = 600) {
  map.set(seq, pkt);
  if (map.size > max) map.delete(map.keys().next().value);
}
/** The best layer <= wanted that the publisher is really sending (a phone may send only 180p). */
function availableLayer(pub, want) {
  const p = rooms.get(pub.room)?.participants.get(pub.pid);
  if (!p) return want;
  const live = p.ssrcs.video.map((ssrc) => Date.now() - (pubs.get(ssrc)?.lastSeen ?? 0) < 1500);
  for (let l = want; l >= 0; l--) if (live[l]) return l;
  const up = live.findIndex(Boolean);
  return up >= 0 ? up : want;
}
function requestKeyframe(pub) {
  const R = rooms.get(pub.room);
  const p = R?.participants.get(pub.pid);
  if (!p) return;
  const ssrc = pub.kind === 'screen' ? p.ssrcs.screen : p.ssrcs.video[pub.layer ?? 0];
  stats.plis++;
  if (pub.local) {
    const s = [...sessions.values()].find((x) => x.pid === pub.pid);
    if (s?.addr) send(buildPli(0, ssrc), s.addr);
  } else {
    const peer = config.sfus.find((x) => x.id === p.sfu);
    for (const [addr, id] of peers) if (id === peer?.id) { const [h, port] = addr.split(':'); send(buildPli(0, ssrc), { address: h, port: Number(port) }); }
  }
}
function plan(R, roomId, s) {
  const cached = R.plans.get(s.pid);
  if (cached && Date.now() - cached.at < 300) return cached;
  const members = [...R.participants.values()].filter((p) => p.role !== 'recorder').map((p) => p.pid);
  const order = speakerOrder(members, R.lastSpokeAt);
  const p = { ...forwardingPlan(s.pid, members, order, config.media), at: Date.now() };
  // not even the lowest layer of every video fits this subscriber's link: keep the most relevant ones
  const fit = s.role === 'recorder' ? p.video.size : videosThatFit(s.estimate, p.video.size, L);
  if (fit < p.video.size) p.video = new Set(order.filter((x) => p.video.has(x)).slice(0, fit));
  R.plans.set(s.pid, p);
  return p;
}

function onMedia(buf, fromPeer) {
  const r = parseRtp(buf);
  const pub = pubs.get(r.ssrc);
  if (!pub) return;
  stats.in_pkts++; stats.in_bytes += buf.length;
  const R = rooms.get(pub.room);
  if (!R) return;
  pub.lastSeen = Date.now(); // which simulcast layers is this publisher actually sending?
  if (!inCache.has(r.ssrc)) inCache.set(r.ssrc, new Map());
  cache(inCache.get(r.ssrc), r.seq, buf);
  // upstream loss: NACK the publisher (or the peer SFU) for gaps in video
  const hi = inSeq.get(r.ssrc);
  if (hi !== undefined && pub.kind !== 'audio' && seqDiff(r.seq, hi) > 1 && seqDiff(r.seq, hi) < 50) {
    const lost = []; for (let q = (hi + 1) & 0xffff; q !== r.seq; q = (q + 1) & 0xffff) lost.push(q);
    const src = pub.local ? [...sessions.values()].find((x) => x.pid === pub.pid)?.addr : fromPeer;
    if (src) { send(buildNack(0, r.ssrc, lost), src); stats.upstream_nacks++; }
  }
  if (hi === undefined || seqDiff(r.seq, hi) > 0) inSeq.set(r.ssrc, r.seq);
  if (pub.kind === 'audio' && r.ext.voice && r.ext.level < 50) R.lastSpokeAt.set(pub.pid, Date.now());

  // cascade: one copy per remote SFU that hosts someone in this room
  if (pub.local) {
    const remote = new Set([...R.participants.values()].map((p) => p.sfu).filter((id) => id !== self.id));
    for (const [addr, id] of peers) if (remote.has(id)) { const [h, port] = addr.split(':'); send(buf, { address: h, port: Number(port) }); stats.cascade_out++; }
  } else stats.cascade_in++;

  const isKey = pub.kind !== 'audio' && startsVp8Keyframe(r.payload);
  for (const s of sessions.values()) {
    if (s.room !== pub.room || s.pid === pub.pid || !s.addr) continue;
    const recorder = s.role === 'recorder';
    const p = plan(R, pub.room, s);
    const o = outStream(s, pub);
    if (pub.kind === 'audio') {
      if (!recorder && !p.audio.has(pub.pid)) continue;
      const pkt = rewriteRtp(buf, { ssrc: o.ssrc, seq: o.seq++, ts: r.ts }); // consecutive: skipped audio is not "loss"
      sendTo(s, pkt);
      continue;
    }
    const allowed = recorder || pub.kind === 'screen' || p.video.has(pub.pid);
    if (!allowed) { if (!o.paused) { o.paused = true; o.rewriter.current = null; } continue; }
    if (o.paused) { o.paused = false; requestKeyframe({ ...pub, layer: o.rewriter.target }); }
    const want = pub.kind === 'screen' ? 0 : recorder ? L.length - 1 : s.targetLayer;
    o.rewriter.target = pub.kind === 'screen' ? 0 : availableLayer(pub, want);
    const m = o.rewriter.map(pub.layer, r.seq, r.ts, isKey);
    if (!m) {
      // waiting for a key frame of the target layer: ask for one (at most once a second)
      if (pub.layer === o.rewriter.target && Date.now() - o.lastKeyWanted > 1000) { o.lastKeyWanted = Date.now(); requestKeyframe(pub); }
      continue;
    }
    if (o.rewriter.switches !== o.lastSwitches) { stats.layer_switches += o.rewriter.switches - (o.lastSwitches ?? 0); o.lastSwitches = o.rewriter.switches; }
    const pkt = rewriteRtp(buf, { ssrc: o.ssrc, ...m });
    cache(o.cache, m.seq, pkt);
    sendTo(s, pkt);
  }
}

function onFeedback(buf, s, fromPeer) {
  for (const f of parseRtcp(buf)) {
    if (f.type === 'remb' && s) s.estimate = f.bitrate;
    else if (f.type === 'rr' && s) s.rr[f.ssrc] = f;
    else if (f.type === 'nack') {
      if (s) {
        const o = s.outBySsrc.get(f.media);
        for (const q of f.lost) { const pkt = o?.cache.get(q); if (pkt) { sendTo(s, pkt); stats.retransmits++; o.retransmits++; } else stats.nack_misses++; }
      } else if (fromPeer) {
        for (const q of f.lost) { const pkt = inCache.get(f.media)?.get(q); if (pkt) { send(pkt, fromPeer); stats.retransmits++; } }
      }
    } else if (f.type === 'pli') {
      const pub = pubs.get(f.media) ?? [...pubs.values()].find((x) => x.canonical === f.media);
      if (pub) requestKeyframe(pub);
    }
  }
}

sock.on('message', (buf, rinfo) => {
  const kind = packetKind(buf);
  const a = key(rinfo);
  if (kind === 'stun') {
    const m = parseStun(buf);
    if (!m?.isRequest || !m.attrs.username) return;
    stats.stun++;
    const [mine, theirs] = m.attrs.username.split(':');
    if (mine === 'cascade') { peers.set(a, theirs); send(bindingSuccess(m.tid, { ip: rinfo.address, port: rinfo.port }), rinfo); return; }
    const s = sessions.get(mine);
    if (!s || !checkIntegrity(buf, m, s.pwd)) return; // unknown or forged: silently ignored
    if (s.addr && key(s.addr) !== a) byAddr.delete(key(s.addr));
    s.addr = { address: rinfo.address, port: rinfo.port };
    s.lastConsent = Date.now();
    byAddr.set(a, s);
    send(bindingSuccess(m.tid, { ip: rinfo.address, port: rinfo.port }, s.pwd), rinfo);
    return;
  }
  const peer = peers.has(a) ? rinfo : null;
  const s = byAddr.get(a);
  if (kind === 'rtp' && (s || peer)) onMedia(buf, peer);
  else if (kind === 'rtcp') onFeedback(buf, s, peer);
});

// ---------------------------------------------------------------- control loops
setInterval(() => {
  // subscriber layer choice from its bandwidth estimate and how many videos it is getting
  for (const s of sessions.values()) {
    const R = rooms.get(s.room);
    if (!R) continue;
    const n = plan(R, s.room, s).video.size;
    s.targetLayer = chooseLayer(s.estimate, Math.max(1, n), L);
  }
  // active speaker per room -> signaling
  for (const [id, R] of rooms) {
    const recent = [...R.lastSpokeAt].filter(([, t]) => Date.now() - t < 1500).sort((x, y) => y[1] - x[1]);
    const dom = recent[0]?.[0] ?? R.dominant;
    if (dom && dom !== R.dominant && R.participants.get(dom)?.sfu === self.id) {
      R.dominant = dom;
      redis.publish('signal', JSON.stringify({ type: 'active_speaker', room: id, pid: dom })).catch(() => {});
    } else if (dom) R.dominant = dom;
  }
}, 250).unref();

setInterval(async () => {
  // consent freshness: a client that stopped answering is gone
  for (const [u, s] of sessions) {
    if (s.addr && Date.now() - s.lastConsent > config.consentTimeoutMs) {
      sessions.delete(u); byAddr.delete(key(s.addr));
      log(`${s.name} lost (no consent for ${config.consentTimeoutMs / 1000} s)`);
      redis.publish('signal', JSON.stringify({ type: 'participant_lost', room: s.room, pid: s.pid })).catch(() => {});
    }
  }
  await redis.hset('sfu:nodes', self.id, JSON.stringify({ id: self.id, region: self.region, sessions: sessions.size, rooms: rooms.size, at: Date.now() }));
  // cascade peers: resolve the other SFUs and say hello (they learn our address)
  for (const p of config.sfus.filter((x) => x.id !== self.id)) {
    try {
      const ip = (await dns.lookup(p.internal.host)).address;
      peers.set(`${ip}:${p.internal.port}`, p.id);
      const { bindingRequest } = await import('../shared/stun.js');
      send(bindingRequest({ username: `cascade:${self.id}`, password: 'cascade' }).buf, { address: ip, port: p.internal.port });
    } catch { /* peer down */ }
  }
}, config.sfuHeartbeatMs).unref();

http.createServer((req, res) => {
  const body = {
    id: self.id, region: self.region, stats,
    sessions: [...sessions.values()].map((s) => ({ pid: s.pid, name: s.name, room: s.room, role: s.role, addr: s.addr && key(s.addr), estimate: Math.round(s.estimate), targetLayer: s.targetLayer,
      sent_bytes: s.sentBytes, streams: [...s.out.values()].map((o) => ({ from: o.pid, kind: o.kind, layer: o.rewriter.current, switches: o.rewriter.switches, retransmits: o.retransmits, paused: o.paused })) })),
    rooms: [...rooms].map(([id, R]) => ({ id, participants: [...R.participants.values()].map((p) => ({ pid: p.pid, sfu: p.sfu })), dominant: R.dominant })),
    peers: Object.fromEntries(peers),
  };
  res.writeHead(200, { 'content-type': 'application/json' });
  res.end(JSON.stringify(body));
}).listen(Number(process.env.HTTP_PORT ?? 8291));

sock.bind(self.internal.port, '0.0.0.0', () => {
  // media servers live on big socket buffers: a burst (3 simulcast layers of a key frame) must not overflow while JS is busy
  sock.setRecvBufferSize(8 * 1024 * 1024); sock.setSendBufferSize(8 * 1024 * 1024);
  log(`media on udp :${self.internal.port}, region ${self.region} (rcvbuf ${sock.getRecvBufferSize()})`);
});
