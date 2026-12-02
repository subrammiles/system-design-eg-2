// Headless meeting client (what the Zoom app does, minus camera and screen):
//   join (signaling) -> STUN (learn the public address) -> ICE connectivity check to the SFU over UDP,
//   or TURN-over-TCP when UDP is blocked -> publish real VP8 simulcast (3 layers) + Opus over RTP ->
//   receive: jitter buffer per stream, frame reassembly, NACK for lost video packets (never audio),
//   PLI when a picture can't be decoded, REMB bandwidth estimate + receiver reports every 500 ms.
// A built-in NETWORK EMULATOR adds delay / jitter / loss / a downlink bandwidth cap / blocked UDP, like
// netem on a real link. All timing uses the same wall clock as the SFU, so latency is end to end.
import dgram from 'node:dgram';
import net from 'node:net';
import WebSocket from 'ws';
import { packetizeVp8, readIvf, readOggOpus, startsVp8Keyframe, vp8Descriptor, writeIvf } from './codec.js';
import { decryptPayload, encryptPayload, keyPair, newRoomKey, openKey, sealKey } from './e2ee.js';
import { PT, buildNack, buildPli, buildRemb, buildRr, buildRtp, packetKind, parseRtcp, parseRtp, seqDiff } from './rtp.js';
import { JitterBuffer, nextEstimate } from './sfu-rules.js';
import { bindingRequest, parseStun } from './stun.js';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const pct = (arr, p) => (arr.length ? [...arr].sort((a, b) => a - b)[Math.min(arr.length - 1, Math.floor(arr.length * p))] : null);

/** Load the pre-encoded media a "camera" produces: 3 VP8 layers, screen, Opus. */
export async function loadAssets(files, readFile) {
  return {
    layers: await Promise.all(files.layers.map(async (f) => readIvf(await readFile(f)))),
    screen: readIvf(await readFile(files.screen)),
    opus: readOggOpus(await readFile(files.opus)),
  };
}

export class MeetingClient {
  constructor({ signaling = 'http://localhost:8290', name, region = 'asia', assets, net = {}, layers = [0, 1, 2], video = true, audio = true, inside }) {
    // inside: {stun, turn} - a client running inside the data centre (the recorder) uses internal addresses
    Object.assign(this, { signaling, name, region, assets, net: { delayMs: 0, jitterMs: 0, loss: 0, downKbps: 0, blockUdp: false, ...net }, layers, video, audio, inside });
    this.keys = keyPair();
    this.speaking = false; this.sharing = false;
    this.events = []; this.chat = []; this.peers = new Map(); this.streams = new Map();
    this.seq = new Map(); this.sendCache = new Map();
    this.sent = { packets: 0, bytes: 0, retransmits: 0, pliReceived: 0 };
    this.recv = { bytes: 0, windowBytes: 0, windowExpected: 0, windowReceived: 0 };
    this.estimate = 1_500_000;
    this.downQueueFreeAt = 0;
    this.timers = [];
    this.waiters = [];
  }

  // ---------------------------------------------------------------- signaling
  async join(meetingId, passcode, { hostToken, recorderToken } = {}) {
    let tok = recorderToken;
    if (!tok) {
      const r = await fetch(`${this.signaling}/meetings/${meetingId}/join`, { method: 'POST', headers: { 'content-type': 'application/json', ...(hostToken && { 'x-host-token': hostToken }) }, body: JSON.stringify({ name: this.name, passcode }) });
      const j = await r.json();
      if (!r.ok) throw Object.assign(new Error(j.error ?? r.status), { status: r.status, code: j.code });
      tok = j.token;
    }
    this.token = tok;
    this.meetingId = meetingId;
    this.ws = new WebSocket(`${this.signaling.replace(/^http/, 'ws')}/ws?token=${encodeURIComponent(tok)}`);
    this.ws.on('message', (raw) => this.onSignal(JSON.parse(raw)));
    await new Promise((res, rej) => { this.ws.once('open', res); this.ws.once('error', rej); });
    const t0 = Date.now();
    this.ws.send(JSON.stringify({ type: 'join', codecs: { video: ['VP9', 'VP8', 'H264'], audio: ['opus'] }, simulcast: true, region: this.region, publicKey: this.keys.publicKey }));
    const j = await this.waitFor((m) => m.type === 'joined' || m.type === 'error', 5000);
    if (j.type === 'error') throw new Error(j.error);
    Object.assign(this, { pid: j.pid, role: j.role, ssrcs: j.ssrcs, sfu: this.addr(j.sfu), codecs: j.codecs, e2ee: j.e2ee, stunServer: this.inside?.stun ?? j.stun, turnServer: this.inside?.turn ?? j.turn });
    for (const p of j.participants) this.peers.set(p.pid, p);
    this.chat.push(...j.chat);
    if (this.e2ee && this.role === 'host') this.roomKey = newRoomKey();
    this.srflx = await this.stunProbe().catch(() => null);
    await this.connectMedia();
    this.joinMs = Date.now() - t0;
    this.startLoops();
    return this;
  }
  waitFor(pred, ms = 10_000) {
    const seen = this.events.find(pred);
    if (seen) return Promise.resolve(seen);
    return new Promise((res, rej) => {
      const w = { pred, res };
      this.waiters.push(w);
      setTimeout(() => { if (this.waiters.includes(w)) { this.waiters.splice(this.waiters.indexOf(w), 1); rej(new Error(`${this.name}: timeout waiting for signal`)); } }, ms);
    });
  }
  onSignal(m) {
    this.events.push({ ...m, at: Date.now() });
    for (const w of [...this.waiters]) if (w.pred(m)) { this.waiters.splice(this.waiters.indexOf(w), 1); w.res(m); }
    if (m.type === 'participant_joined') this.peers.set(m.participant.pid, m.participant);
    if (m.type === 'participant_left') this.peers.delete(m.pid);
    if (m.type === 'chat') this.chat.push({ name: m.from, text: m.text });
    if (m.type === 'key_request' && this.role === 'host' && this.roomKey) {
      this.ws.send(JSON.stringify({ type: 'key_grant', to: m.from, sealed: sealKey(this.roomKey, this.keys.privateKey, m.publicKey) }));
    }
    if (m.type === 'key_grant') this.roomKey = openKey(m.sealed, this.keys.privateKey, m.hostPublicKey);
    if (m.type === 'migrate') {
      this.sfu = this.addr(m.sfu);
      this.migratedAt = Date.now();
      // a new SFU = new sequence-number spaces for every forwarded stream: restart reception (keep counters)
      for (const st of this.streams.values()) {
        st.jb = new JitterBuffer({ minDelayMs: st.kind === 'audio' ? 20 : 10, maxWaitMs: st.kind === 'audio' ? 60 : 250 });
        st.lastSeq = undefined; st.cur = []; st.decodable = false; st.nacked.clear(); st.gapSince?.clear(); st.highest = null; st.windowFirst = null;
        st.needPli = st.kind !== 'audio';
      }
      this.connectMedia().then(() => { this.migrationMs = Date.now() - this.migratedAt; }).catch((e) => { this.migrationError = e.message; });
    }
  }
  addr(sfu) { return this.inside ? { ...sfu, host: sfu.internal.host, port: sfu.internal.port } : sfu; }
  sendChat(text) { this.ws.send(JSON.stringify({ type: 'chat', text })); }
  shareScreen(on) { this.sharing = on; this.ws.send(JSON.stringify({ type: 'screen', on })); }

  // ---------------------------------------------------------------- network path
  async stunProbe() {
    if (this.net.blockUdp) return null;
    const s = dgram.createSocket('udp4');
    const { tid, buf } = bindingRequest();
    const p = new Promise((res, rej) => {
      s.on('message', (b) => { const m = parseStun(b); if (m?.isSuccess && m.tid.equals(tid)) res(m.attrs.mapped); });
      setTimeout(() => rej(new Error('stun timeout')), 1500);
    });
    s.send(buf, this.stunServer.port, this.stunServer.host);
    try { return await p; } finally { s.close(); }
  }
  async connectMedia() {
    this.closeTransport();
    const check = () => bindingRequest({ username: `${this.sfu.ufrag}:${this.pid}`, password: this.sfu.pwd });
    if (!this.net.blockUdp) {
      this.udp = dgram.createSocket('udp4');
      this.udp.on('message', (b) => this.ingress(b));
      this.udp.bind(0);
      await new Promise((r) => this.udp.once('listening', r));
      this.udp.setRecvBufferSize(4 * 1024 * 1024); this.udp.setSendBufferSize(4 * 1024 * 1024);
      this.rawSend = (b) => this.udp.send(b, this.sfu.port, this.sfu.host);
      if (await this.iceCheck(check)) { this.transport = 'udp'; return; }
      this.closeTransport();
    }
    // ICE failed (UDP blocked): relay through TURN over TCP
    const tcp = net.connect(this.turnServer.port, this.turnServer.host);
    await new Promise((res, rej) => { tcp.once('connect', res); tcp.once('error', rej); });
    tcp.write(`${JSON.stringify({ token: this.token, sfu: this.sfu.id })}\n`);
    let buf = Buffer.alloc(0); let ready = false;
    let allocated;
    const allocation = new Promise((r) => { allocated = r; });
    tcp.on('data', (d) => {
      buf = Buffer.concat([buf, d]);
      if (!ready) { const nl = buf.indexOf(10); if (nl < 0) return; ready = true; buf = buf.subarray(nl + 1); allocated(); }
      while (buf.length >= 2 && buf.length >= 2 + buf.readUInt16BE(0)) { this.ingress(buf.subarray(2, 2 + buf.readUInt16BE(0))); buf = buf.subarray(2 + buf.readUInt16BE(0)); }
    });
    await Promise.race([allocation, sleep(3000)]); // use the relay only once it has allocated
    this.tcp = tcp;
    this.rawSend = (b) => { if (!tcp.destroyed) { const h = Buffer.alloc(2); h.writeUInt16BE(b.length); tcp.write(Buffer.concat([h, b])); } };
    if (!(await this.iceCheck(check))) throw new Error('ICE failed over TURN too');
    this.transport = 'turn-tcp';
  }
  async iceCheck(make) {
    for (let i = 0; i < 8; i++) {
      const { tid, buf } = make();
      this.pendingCheck = tid;
      this.checkOk = false;
      this.egress(buf);
      await sleep(250);
      if (this.checkOk) return true;
    }
    return false;
  }
  closeTransport() { try { this.udp?.close(); } catch { /* closed */ } this.udp = null; this.tcp?.destroy(); this.tcp = null; }
  setNet(n) { Object.assign(this.net, n); }

  /**
   * Jitter like a real path: queueing delay varies in steps (re-drawn every 20 ms, as with netem's
   * correlation) - packets get delayed and sometimes reordered at a step, not shuffled independently.
   */
  jitter() {
    if (!this.net.jitterMs) return 0;
    const now = Date.now();
    if (!this.jit || now - this.jit.at > 20) this.jit = { at: now, v: Math.random() * this.net.jitterMs };
    return this.jit.v;
  }
  /** Uplink emulation: delay + jitter + loss. */
  egress(buf) {
    if (!this.rawSend) return;
    if (this.net.upLoss && Math.random() < this.net.upLoss) return;
    const d = this.net.delayMs + this.jitter();
    this.sent.packets++; this.sent.bytes += buf.length;
    if (d <= 0) this.rawSend(buf); else setTimeout(() => this.rawSend?.(buf), d);
  }
  /** Downlink emulation: loss, a bottleneck queue (bandwidth cap, tail drop at 300 ms), delay + jitter. */
  ingress(buf) {
    if (this.net.loss && Math.random() < this.net.loss) return;
    let d = this.net.delayMs + this.jitter();
    if (this.net.downKbps) {
      const now = Date.now();
      const start = Math.max(now, this.downQueueFreeAt);
      if (start - now > 300) return; // bottleneck queue full
      this.downQueueFreeAt = start + (buf.length * 8) / this.net.downKbps;
      d += this.downQueueFreeAt - now;
    }
    if (d <= 0) this.onPacket(buf); else setTimeout(() => this.onPacket(buf), d);
  }

  // ---------------------------------------------------------------- receive
  ownerOf(ssrc) {
    for (const p of this.peers.values()) {
      if (p.ssrcs.audio === ssrc) return { p, kind: 'audio' };
      if (p.ssrcs.video[0] === ssrc) return { p, kind: 'video' };
      if (p.ssrcs.screen === ssrc) return { p, kind: 'screen' };
    }
    return null;
  }
  onPacket(buf) {
    const kind = packetKind(buf);
    if (kind === 'stun') { const m = parseStun(buf); if (m?.isSuccess && this.pendingCheck && m.tid.equals(this.pendingCheck)) this.checkOk = true; return; }
    if (kind === 'rtcp') { this.onRtcp(buf); return; }
    if (kind !== 'rtp') return;
    const r = parseRtp(buf);
    this.recv.bytes += buf.length; this.recv.windowBytes += buf.length;
    this.onRawRtp?.(buf, r);
    const o = this.ownerOf(r.ssrc);
    if (!o) return;
    const k = `${o.p.pid}:${o.kind}`;
    let st = this.streams.get(k);
    if (!st) {
      st = { pid: o.p.pid, name: o.p.name, kind: o.kind, ssrc: r.ssrc, jb: new JitterBuffer({ minDelayMs: o.kind === 'audio' ? 20 : 10, maxWaitMs: o.kind === 'audio' ? 60 : 250 }),
        packets: 0, latency: [], frames: [], frameCount: 0, keyframes: 0, layers: {}, layerSwitches: 0, lastLayer: null, cur: [], decodable: false,
        nacked: new Map(), recovered: 0, nacksSent: 0, plisSent: 0, freezes: 0, decryptErrors: 0, payloadSamples: [], highest: null, windowFirst: null };
      this.streams.set(k, st);
      if (o.kind !== 'audio') this.sendPli(r.ssrc, st);
    }
    st.packets++;
    if (st.needPli) { st.needPli = false; this.sendPli(r.ssrc, st); }
    const retransmitted = st.nacked.has(r.seq);
    if (retransmitted) { st.recovered++; st.nacked.delete(r.seq); }
    if (r.ext.captureMs && !retransmitted) st.latency.push(Date.now() - r.ext.captureMs); // a retransmission carries the old capture time
    if (st.latency.length > 4000) st.latency.splice(0, 2000);
    st.windowCount = (st.windowCount ?? 0) + 1;
    if (st.highest === null || seqDiff(r.seq, st.highest) > 0) st.highest = r.seq;
    st.jb.push(r.seq, Date.now(), r.ext.captureMs ?? Date.now(), { r });
  }
  onRtcp(buf) {
    for (const f of parseRtcp(buf)) {
      if (f.type === 'nack') for (const q of f.lost) { const pkt = this.sendCache.get(`${f.media}:${q}`); if (pkt) { this.egress(pkt); this.sent.retransmits++; } }
      if (f.type === 'pli') { this.sent.pliReceived++; this.keyframeWanted = true; }
    }
  }
  sendPli(ssrc, st) { if (st) st.plisSent++; this.egress(buildPli(this.ssrcs?.audio ?? 0, ssrc)); }
  /** Jitter buffer -> in-order packets -> frames ("decoder" input). */
  drain(st) {
    for (const { r } of st.jb.pop(Date.now())) {
      const gap = st.lastSeq !== undefined && r.seq !== ((st.lastSeq + 1) & 0xffff); // a packet was given up
      st.lastSeq = r.seq;
      let payload = r.payload;
      if (this.e2ee) {
        if (!this.roomKey) { st.decryptErrors++; continue; } // ciphertext only: no key, no picture
        try { payload = decryptPayload(payload, this.roomKey, st.kind === 'audio' ? 'audio' : 'video'); } catch { st.decryptErrors++; continue; }
      }
      if (st.kind === 'audio') { st.frameCount++; continue; }
      if (gap) { st.cur = []; if (st.decodable) { st.decodable = false; st.freezes++; this.sendPli(st.ssrc, st); } }
      const d = vp8Descriptor(payload);
      if (d.start) st.cur = [];
      st.cur.push(payload.subarray(d.headerLen));
      if (r.marker && st.cur.length) {
        const frame = Buffer.concat(st.cur);
        st.cur = [];
        const key = (frame[0] & 1) === 0;
        if (key) { st.keyframes++; st.decodable = true; }
        if (!st.decodable) continue;            // delta frame without its reference: undecodable, skip
        st.frameCount++;
        st.frames.push(frame);
        if (st.frames.length > 3000) st.frames.shift();
        if (r.ext.layer !== undefined) {
          st.layers[r.ext.layer] = (st.layers[r.ext.layer] ?? 0) + 1;
          if (st.lastLayer !== null && st.lastLayer !== r.ext.layer) st.layerSwitches++;
          st.lastLayer = r.ext.layer;
          (st.layerTimeline ??= []).push([Date.now(), r.ext.layer]);
        }
      }
    }
  }
  ivf(pid, kind = 'video') {
    const st = this.streams.get(`${pid}:${kind}`);
    const src = kind === 'screen' ? this.assets.screen : this.assets.layers[st.lastLayer ?? 0];
    return writeIvf(st.frames, { width: src.width, height: src.height, fps: 30 });
  }

  // ---------------------------------------------------------------- send
  rtp(ssrc, pt, ts, payload, marker, ext) {
    const seq = this.seq.get(ssrc) ?? Math.floor(Math.random() * 30000);
    this.seq.set(ssrc, (seq + 1) & 0xffff);
    if (this.e2ee && this.roomKey) payload = encryptPayload(payload, this.roomKey, pt === PT.OPUS ? 'audio' : 'video');
    else if (this.e2ee && !this.roomKey) return; // no key yet: don't leak plaintext
    const pkt = buildRtp({ pt, seq, ts, ssrc, marker, payload, ext });
    if (pt !== PT.OPUS) {
      this.sendCache.set(`${ssrc}:${seq}`, pkt);
      if (this.sendCache.size > 3000) this.sendCache.delete(this.sendCache.keys().next().value);
    }
    this.egress(pkt);
  }
  startLoops() {
    const t0 = Date.now();
    let vf = 0; let af = 0; let sf = 0; let skip = 0;
    const A = this.assets;
    this.timers.push(setInterval(() => {   // video 30 fps, every layer encodes the same picture
      if (!this.video) return;
      const due = Math.floor((Date.now() - t0) / (1000 / 30));
      while (vf <= due) {
        const n = A.layers[0].frames.length;
        // PLI: a real encoder emits a key frame now; ours jumps to the next pre-encoded key frame (timing unchanged)
        if (this.keyframeWanted) { skip += (30 - ((vf + skip) % 30)) % 30; this.keyframeWanted = false; }
        const now = Date.now();
        for (const l of this.layers) {
          const f = A.layers[l].frames[(vf + skip) % n];
          const parts = packetizeVp8(f.data);
          parts.forEach((p, k) => this.rtp(this.ssrcs.video[l], PT.VP8, vf * 3000, p, k === parts.length - 1, { captureMs: now, layer: l }));
        }
        vf++;
      }
    }, 10));
    this.timers.push(setInterval(() => {   // audio: one Opus packet every 20 ms
      if (!this.audio) return;
      const due = Math.floor((Date.now() - t0) / 20);
      while (af <= due) {
        this.rtp(this.ssrcs.audio, PT.OPUS, af * 960, A.opus[af % A.opus.length], false, { level: this.speaking ? 20 : 127, voice: this.speaking, captureMs: Date.now() });
        af++;
      }
    }, 10));
    this.timers.push(setInterval(() => {   // screen share: 5 fps
      if (!this.sharing) return;
      const f = A.screen.frames[sf % A.screen.frames.length];
      const parts = packetizeVp8(f.data);
      parts.forEach((p, k) => this.rtp(this.ssrcs.screen, PT.VP8, sf * 18000, p, k === parts.length - 1, { captureMs: Date.now(), layer: 0 }));
      sf++;
    }, 200));
    this.timers.push(setInterval(() => {   // jitter buffers -> frames; NACK missing video packets
      for (const st of this.streams.values()) {
        this.drain(st);
        if (st.kind === 'audio') continue;          // audio: a late retransmission is useless - conceal instead
        // a gap may just be reordering: NACK only what is still missing after a short grace period
        const now = Date.now();
        st.gapSince ??= new Map();
        const missing = st.jb.missing();
        for (const q of st.gapSince.keys()) if (!missing.includes(q)) st.gapSince.delete(q);
        for (const q of missing) if (!st.gapSince.has(q)) st.gapSince.set(q, now);
        const lost = missing.filter((q) => !st.nacked.has(q) && now - st.gapSince.get(q) > Math.max(15, 2 * st.jb.jitter));
        if (lost.length) { for (const q of lost) st.nacked.set(q, now); st.nacksSent += lost.length; this.egress(buildNack(this.ssrcs.audio, st.ssrc, lost)); }
        for (const [q, t] of st.nacked) if (Date.now() - t > 1000) st.nacked.delete(q);
      }
    }, 10));
    this.timers.push(setInterval(() => {   // RTCP: receiver reports + REMB bandwidth estimate
      let expected = 0; let received = 0;
      for (const st of this.streams.values()) {
        if (st.windowFirst !== null && st.highest !== null) { const e = seqDiff(st.highest, st.windowFirst); if (e > 0) { expected += e; received += st.windowCount ?? 0; } }
        st.windowFirst = st.highest; st.windowCount = 0;
        if (st.highest !== null) this.egress(buildRr(this.ssrcs.audio, { ssrc: st.ssrc, fractionLost: 0, cumulativeLost: st.jb.lost, highestSeq: st.highest, jitter: st.jb.jitter }));
      }
      const loss = expected > 0 ? Math.max(0, 1 - received / expected) : 0;
      const bps = (this.recv.windowBytes * 8) / 0.5;
      this.recv.windowBytes = 0;
      // delay-based overuse signal (GCC watches the delay TREND): this half second's average one-way
      // delay vs. the lowest half-second average of the last 5 s. Random jitter keeps the averages flat;
      // a filling bottleneck queue makes them climb.
      const lat = [...this.streams.values()].flatMap((st) => st.latency.slice(-30));
      const recent = lat.length ? lat.reduce((x, y) => x + y, 0) / lat.length : null;
      this.delayHistory = [...(this.delayHistory ?? []), recent].filter((x) => x !== null).slice(-10);
      const queueDelayMs = recent !== null && this.delayHistory.length > 2 ? recent - Math.min(...this.delayHistory) : 0;
      const next = nextEstimate(this.estimate, { receivedBps: bps, lossFraction: loss, queueDelayMs,
        sinceDecreaseMs: Date.now() - (this.lastDecrease ?? 0), capacity: this.capacity });
      if (next.decreased) this.lastDecrease = Date.now();
      this.capacity = next.capacity;
      this.estimate = next.estimate;
      this.lastLoss = loss;
      this.egress(buildRemb(this.ssrcs.audio, this.estimate));
    }, 500));
    this.timers.push(setInterval(() => {   // ICE consent freshness
      const { buf } = bindingRequest({ username: `${this.sfu.ufrag}:${this.pid}`, password: this.sfu.pwd });
      this.egress(buf);
    }, 2000));
  }

  // ---------------------------------------------------------------- stats
  stats() {
    const out = {};
    for (const st of this.streams.values()) {
      const s = out[st.name] ??= {};
      s[st.kind] = { packets: st.packets, frames: st.frameCount, keyframes: st.keyframes, layers: st.layers, layerSwitches: st.layerSwitches, lastLayer: st.lastLayer,
        latencyP50: pct(st.latency, 0.5), latencyP95: pct(st.latency, 0.95), lost: st.jb.lost, reordered: st.jb.reordered, jitterMs: Number(st.jb.jitter.toFixed(1)),
        playoutDelayMs: Math.round(st.jb.delayMs), nacksSent: st.nacksSent, recovered: st.recovered, freezes: st.freezes, plisSent: st.plisSent, decryptErrors: st.decryptErrors };
    }
    return { transport: this.transport, srflx: this.srflx, sfu: this.sfu?.id, estimate: Math.round(this.estimate), sent: this.sent, recvBytes: this.recv.bytes, peers: out };
  }
  async leave() {
    for (const t of this.timers) clearInterval(t);
    this.timers = [];
    this.ws?.close();
    this.closeTransport();
    this.rawSend = null;
  }
}
