// End-to-end scenario: real VP8/Opus RTP over UDP through the SFUs, under emulated network conditions.
// Every step asserts.   node scripts/demo.js     (needs ffmpeg locally: media assets + decoding checks)
import assert from 'node:assert/strict';
import { execSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdtemp, readFile, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { MeetingClient, loadAssets } from '../src/shared/client.js';
import { makeAssets } from './assets.js';

const SIG = process.env.SIGNALING ?? 'http://localhost:8290';
const SFU_HTTP = { 'sfu-asia': 'http://127.0.0.1:8291', 'sfu-us': 'http://127.0.0.1:8292' };
const COMPOSE_DIR = new URL('..', import.meta.url).pathname;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const step = (t) => console.log(`\n\x1b[1m▶ ${t}\x1b[0m`);
const info = (t) => console.log(`    ${t}`);
let checks = 0;
const check = (cond, msg) => { assert.ok(cond, msg); checks++; console.log(`  \x1b[32m✔\x1b[0m ${msg}`); };
const docker = (args) => execSync(`docker compose ${args}`, { cwd: COMPOSE_DIR, stdio: 'pipe' }).toString();
const sfuStats = async (id) => (await fetch(`${SFU_HTTP[id]}/stats`)).json();
const post = async (path, body, headers = {}) => { const r = await fetch(`${SIG}${path}`, { method: 'POST', headers: { 'content-type': 'application/json', ...headers }, body: JSON.stringify(body ?? {}) }); return { status: r.status, json: await r.json().catch(() => null) }; };
const meeting = async (opts = {}) => (await post('/meetings', { topic: 'demo', passcode: 'zoom123', ...opts })).json;
async function waitFor(what, fn, ms = 20_000, every = 250) {
  const t0 = Date.now();
  for (;;) { const v = await fn(); if (v) return v; if (Date.now() - t0 > ms) throw new Error(`timed out waiting for ${what}`); await sleep(every); }
}
const frames = (c, other, kind = 'video') => c.streams.get(`${other.pid}:${kind}`)?.frameCount ?? 0;

async function main() {
  const dir = await mkdtemp(join(tmpdir(), 'zoom-demo-'));
  const files = await makeAssets(join(dir, 'assets'));
  const assets = await loadAssets(files, readFile);
  const sourceFrames = new Set(assets.layers.flatMap((l) => l.frames.map((f) => createHash('sha1').update(f.data).digest('hex'))));
  const clients = [];
  const client = (o) => { const c = new MeetingClient({ signaling: SIG, assets, ...o }); clients.push(c); return c; };
  const restore = [];
  try {
    // ================================================================ join
    step('Join: passcode, codec negotiation ("offer/answer"), STUN, ICE connectivity check');
    const m1 = await meeting();
    check((await post(`/meetings/${m1.meeting_id}/join`, { name: 'Mallory', passcode: 'guess' })).status === 403, 'wrong meeting passcode -> 403');
    const h264 = client({ name: 'OldPhone' });
    h264.join = h264.join.bind(h264);
    const tok = (await post(`/meetings/${m1.meeting_id}/join`, { name: 'OldPhone', passcode: 'zoom123' })).json.token;
    const { default: WebSocket } = await import('ws');
    const ws = new WebSocket(`${SIG.replace('http', 'ws')}/ws?token=${tok}`);
    await new Promise((r) => ws.once('open', r));
    ws.send(JSON.stringify({ type: 'join', codecs: { video: ['H264'], audio: ['opus'] } }));
    const neg = await new Promise((r) => ws.once('message', (d) => r(JSON.parse(d))));
    ws.close();
    check(neg.code === 'NO_COMMON_CODEC', `client offering only H.264 -> "${neg.error}"`);
    const net = { delayMs: 40, jitterMs: 10 };       // a decent home connection, each way
    const alice = await client({ name: 'Alice', net }).join(m1.meeting_id, 'zoom123', { hostToken: m1.host_token });
    const bob = await client({ name: 'Bob', net }).join(m1.meeting_id, 'zoom123');
    check(alice.srflx && alice.srflx.ip !== '127.0.0.1', `STUN: Alice bound to 127.0.0.1 but the internet sees her as ${alice.srflx.ip}:${alice.srflx.port} (NAT) - server-reflexive candidate`);
    check(alice.transport === 'udp' && alice.sfu.id === 'sfu-asia', `ICE check with MESSAGE-INTEGRITY answered by ${alice.sfu.id} -> media over UDP; join took ${alice.joinMs} ms`);
    alice.speaking = true;

    // ================================================================ 1:1
    step('1:1 call: VP8 simulcast + Opus over RTP/UDP through the SFU (40 ms +-10 ms each way)');
    await sleep(6000);
    const sb = bob.stats().peers.Alice;
    info(`Bob <- Alice  video: ${sb.video.frames} frames, ${sb.video.keyframes} key frames, layers ${JSON.stringify(sb.video.layers)}; audio: ${sb.audio.packets} packets`);
    const mouthToEar = sb.audio.latencyP95 + sb.audio.playoutDelayMs;
    check(sb.audio.latencyP95 < 150 && mouthToEar < 300, `audio latency p50 ${sb.audio.latencyP50} ms / p95 ${sb.audio.latencyP95} ms + ${sb.audio.playoutDelayMs} ms jitter buffer = ${mouthToEar} ms mouth-to-ear (< 300 ms)`);
    check(sb.audio.packets > 250 && sb.audio.lost === 0, `Opus: ${sb.audio.packets} packets in 6 s (one per 20 ms), none lost`);
    await writeFile(join(dir, 'bob.ivf'), bob.ivf(alice.pid));
    const decoded = Number(execSync(`ffprobe -v quiet -count_frames -select_streams v -show_entries stream=nb_read_frames -of csv=p=0 ${join(dir, 'bob.ivf')}`).toString().trim());
    const exact = bob.streams.get(`${alice.pid}:video`).frames.every((f) => sourceFrames.has(createHash('sha1').update(f).digest('hex')));
    check(decoded === sb.video.frames && decoded > 120 && exact, `Bob's ${decoded} received frames decode with FFmpeg, and each is BIT-IDENTICAL to an encoded source frame: the SFU forwards, it never transcodes`);

    // ================================================================ simulcast / ABR
    step('Simulcast: each subscriber gets the layer its downlink can carry (switches at key frames)');
    const carol = await client({ name: 'Carol', net: { ...net, downKbps: 700 } }).join(m1.meeting_id, 'zoom123');
    await sleep(12000);
    const share = (c, other, ms) => {
      const t = (c.streams.get(`${other.pid}:video`).layerTimeline ?? []).filter(([at]) => Date.now() - at < ms).map(([, l]) => l);
      return { n: t.length, low: t.filter((l) => l === 0).length / Math.max(1, t.length), top: t.filter((l) => l === 2).length / Math.max(1, t.length) };
    };
    const ca = share(carol, alice, 5000); const cb = share(carol, bob, 5000); const ba = share(bob, alice, 5000);
    info(`last 5 s - Carol<-Alice: ${(ca.low * 100).toFixed(0)}% 180p, Carol<-Bob: ${(cb.low * 100).toFixed(0)}% 180p, Bob<-Alice: ${(ba.top * 100).toFixed(0)}% 720p`);
    check(ca.low >= 0.8 && cb.low >= 0.8 && ba.top >= 0.8 && ca.n > 100,
      `Carol behind a 700 kbit/s link watches both videos at 180p (estimate ${Math.round(carol.estimate / 1000)} kbit/s, ${ca.n} frames in 5 s); Bob on a good link gets Alice at 720p`);
    const freezesBefore = carol.streams.get(`${alice.pid}:video`).freezes;
    carol.setNet({ downKbps: 0 });
    const up = await waitFor('Carol upgraded', async () => { const s = carol.stats().peers.Alice.video; return s.lastLayer >= 1 && s; }, 25_000, 500);
    const cv = carol.streams.get(`${alice.pid}:video`);
    check(up.lastLayer >= 1 && cv.freezes === freezesBefore, `link improves -> estimate probes up -> SFU switches her to ${['180p', '360p', '720p'][up.lastLayer]} at a key frame (${up.layerSwitches} switch(es), 0 undecodable frames)`);

    // ================================================================ loss & jitter
    step('Packet loss and jitter: NACK + retransmission for video, concealment for audio, jitter buffer');
    const dave = await client({ name: 'Dave', net: { delayMs: 40, jitterMs: 60, loss: 0.05 } }).join(m1.meeting_id, 'zoom123');
    await sleep(8000);
    const dv = dave.stats().peers.Alice;
    const sfuA = await sfuStats('sfu-asia');
    info(`Dave <- Alice video: ${dv.video.frames} frames, ${dv.video.nacksSent} NACKs, ${dv.video.recovered} recovered, ${dv.video.lost} given up, ${dv.video.freezes} freezes; reordered ${dv.video.reordered}`);
    check(dv.video.nacksSent > 0 && dv.video.recovered >= dv.video.nacksSent * 0.6 && sfuA.stats.retransmits > 0,
      `5% loss: ${dv.video.recovered}/${dv.video.nacksSent} lost video packets recovered by NACK from the SFU's packet cache (no round trip to the sender)`);
    check(dv.audio.nacksSent === 0 && dv.audio.packets > 0, `lost audio is NOT retransmitted (${dv.audio.lost} packets concealed): a late voice packet is worse than a missing one`);
    check(dv.video.reordered > 0 && dv.video.playoutDelayMs > bob.stats().peers.Alice.video.playoutDelayMs,
      `60 ms jitter: ${dv.video.reordered} packets arrived out of order; jitter buffer adapted its delay to ${dv.video.playoutDelayMs} ms (Bob: ${bob.stats().peers.Alice.video.playoutDelayMs} ms)`);

    // ================================================================ chat
    step('In-meeting chat (signaling, persisted)');
    alice.sendChat('Welcome everyone!');
    bob.sendChat('Hi Alice');
    await waitFor('chat', () => carol.chat.length >= 2);
    const late = await client({ name: 'Late Larry', video: false, audio: false }).join(m1.meeting_id, 'zoom123');
    check(late.chat.map((x) => x.text).join('|') === 'Welcome everyone!|Hi Alice', 'chat delivered live; a late joiner receives the history on join');

    // ================================================================ recording
    step('Cloud recording: recorder joins hidden, writes each participant (VP8 + Opus) to WebM - no transcoding');
    const rs = await post(`/meetings/${m1.meeting_id}/recording/start`, {}, { 'x-host-token': m1.host_token });
    check(rs.status === 202, 'host starts the recording');
    await sleep(7000);
    await post(`/meetings/${m1.meeting_id}/recording/stop`, {}, { 'x-host-token': m1.host_token });
    const recs = await waitFor('recordings', async () => { const r = await (await fetch(`${SIG}/meetings/${m1.meeting_id}/recordings`)).json(); return r.length >= 3 && r.every((x) => x.bytes > 10_000) && r; }, 20_000, 1000);
    const probe = [];
    for (const r of recs) {
      const f = join(dir, r.file);
      await writeFile(f, Buffer.from(await (await fetch(`${SIG}${r.url}`)).arrayBuffer()));
      const p = execSync(`ffprobe -v error -show_entries stream=codec_name,width:format=duration -of json ${f}`).toString();
      probe.push({ file: r.file, ...JSON.parse(p) });
    }
    for (const p of probe) info(`${p.file}: ${p.streams.map((s) => s.codec_name + (s.width ? ` ${s.width}w` : '')).join(' + ')}, ${Number(p.format.duration).toFixed(1)} s`);
    check(probe.every((p) => p.streams.some((s) => s.codec_name === 'vp8' && s.width === 1280) && p.streams.some((s) => s.codec_name === 'opus') && Number(p.format.duration) > 4),
      `${probe.length} WebM files, each VP8 1280x720 (top simulcast layer, even for Carol's low-bandwidth view) + Opus`);

    // ================================================================ big room: last-N + active speaker + screen
    step('Big meeting (9 people): last-N video, loudest-3 audio, active speaker, screen share');
    const m2 = await meeting();
    const crowd = [];
    for (let i = 0; i < 9; i++) crowd.push(await client({ name: `P${i}`, layers: [0], net: { delayMs: 20 } }).join(m2.meeting_id, 'zoom123', i === 0 ? { hostToken: m2.host_token } : {}));
    for (const i of [1, 2, 3]) crowd[i].speaking = true;
    await sleep(3000);
    for (const i of [1, 2, 3]) crowd[i].speaking = false;
    const viewer = crowd[8];
    const rec0 = () => new Map(crowd.filter((c) => c !== viewer).map((c) => [c.name, frames(viewer, c)]));
    const before = rec0();
    await sleep(3000);
    const after = rec0();
    const videoFrom = [...after].filter(([n, f]) => f - before.get(n) > 20).map(([n]) => n);
    check(videoFrom.length <= 4 && ['P1', 'P2', 'P3'].every((n) => videoFrom.includes(n)),
      `P8 receives video from ${videoFrom.length} of 8 others (last-N = 4: ${videoFrom.join(', ')}) - not all 8`);
    const st = await sfuStats('sfu-asia');
    const mine = st.sessions.find((s) => s.pid === viewer.pid);
    check(mine.streams.filter((s) => s.kind === 'video' && s.paused).length >= 4, `the SFU paused ${mine.streams.filter((s) => s.kind === 'video' && s.paused).length} video streams for P8 instead of sending them`);
    crowd[7].speaking = true;
    const spk = await viewer.waitFor((e) => e.type === 'active_speaker' && e.pid === crowd[7].pid, 8000);
    const f7 = frames(viewer, crowd[7]);
    await waitFor('P7 video', () => frames(viewer, crowd[7]) > f7 + 10, 8000);
    check(spk, 'P7 starts talking -> SFU detects the dominant speaker (RTP audio level) -> signaling announces it -> P7\'s video starts flowing to P8 (key frame on demand)');
    crowd[5].shareScreen(true);
    await waitFor('screen', () => (viewer.streams.get(`${crowd[5].pid}:screen`)?.frameCount ?? 0) > 5, 8000);
    check(true, 'P5 shares the screen -> forwarded to everyone regardless of last-N');
    const n = crowd.length;
    info(`per-publisher upstream: 1 stream (SFU) vs ${n - 1} copies (mesh): the SFU fan-out keeps a 9-person call at 1x upload per client`);

    // ================================================================ TURN
    step('UDP blocked by a firewall: ICE fails -> TURN relay over TCP');
    const erin = await client({ name: 'Erin', net: { blockUdp: true } }).join(m1.meeting_id, 'zoom123');
    await sleep(4000);
    const es = erin.stats();
    check(es.transport === 'turn-tcp' && es.peers.Alice.video.frames > 60 && es.peers.Alice.audio.packets > 100, `Erin connected via TURN over TCP; receiving Alice: ${es.peers.Alice.video.frames} frames, ${es.peers.Alice.audio.packets} audio packets`);

    // ================================================================ geo + cascade
    step('Global: nearest SFU per region, SFUs cascade streams between them');
    const m3 = await meeting();
    const in1 = await client({ name: 'Priya', region: 'asia', layers: [0, 1] }).join(m3.meeting_id, 'zoom123', { hostToken: m3.host_token });
    const us = [];
    for (const nm of ['Sam', 'Tom', 'Uma']) us.push(await client({ name: nm, region: 'us', layers: [0, 1] }).join(m3.meeting_id, 'zoom123'));
    const sent0 = in1.sent.packets;
    const c0 = (await sfuStats('sfu-asia')).stats.cascade_out;
    const i0 = (await sfuStats('sfu-us')).stats.cascade_in;
    await sleep(5000);
    const crossed = (await sfuStats('sfu-asia')).stats.cascade_out - c0;
    const arrived = (await sfuStats('sfu-us')).stats.cascade_in - i0;
    const published = in1.sent.packets - sent0;
    check(us.every((c) => c.sfu.id === 'sfu-us') && in1.sfu.id === 'sfu-asia', 'Priya (asia) -> sfu-asia; Sam, Tom, Uma (us) -> sfu-us');
    check(us.every((c) => c.stats().peers.Priya?.video.frames > 60) && in1.stats().peers.Sam?.video.frames > 60, 'media flows both ways across the regions');
    check(crossed > 0 && Math.abs(arrived - crossed) <= crossed * 0.05 && crossed <= published * 1.05,
      `cascade: Priya published ${published} packets in 5 s; ${crossed} crossed to sfu-us - once, not once per US viewer (x3) - and fan out there`);

    // ================================================================ E2EE
    step('End-to-end encryption: keys sealed per participant; the servers relay only ciphertext');
    const m4 = await meeting({ e2ee: true });
    const host = await client({ name: 'Hana' }).join(m4.meeting_id, 'zoom123', { hostToken: m4.host_token });
    const guest = await client({ name: 'Gil' }).join(m4.meeting_id, 'zoom123');
    await waitFor('key', () => guest.roomKey);
    const eve = client({ name: 'Eve' });
    eve.onSignal = ((orig) => function (m) { if (m.type === 'key_grant') return; orig.call(this, m); })(eve.onSignal); // never gets the key: what a server sees
    await eve.join(m4.meeting_id, 'zoom123');
    await sleep(5000);
    const g = guest.stats().peers.Hana; const e = eve.stats().peers.Hana;
    check(g.video.frames > 60 && g.video.decryptErrors === 0 && g.audio.frames > 100, `Gil (key received sealed with his X25519 key) decrypts Hana: ${g.video.frames} frames`);
    check(e.video.frames === 0 && e.video.decryptErrors > 0, `a member without the key gets only ciphertext (${e.video.decryptErrors} undecryptable packets) - exactly what the SFU and signaling see`);
    const recE = await post(`/meetings/${m4.meeting_id}/recording/start`, {}, { 'x-host-token': m4.host_token });
    check(recE.status === 409, `cloud recording refused: "${recE.json.error}"`);

    // ================================================================ SFU failure
    step('Media server failure: kill sfu-us mid-call -> participants migrate to another SFU');
    const tKill = Date.now();
    docker('kill sfu-us');
    restore.push(() => docker('start sfu-us'));
    const migrated = await waitFor('migration', () => us.every((c) => c.migrationMs !== undefined && c.sfu.id === 'sfu-asia'), 20_000, 200);
    const fr = us.map((c) => frames(c, in1));
    await waitFor('media resumed', () => us.every((c, k) => frames(c, in1) > fr[k] + 15), 15_000, 200);
    check(migrated, `sfu-us killed -> signaling saw its heartbeat stop -> Sam, Tom, Uma redid ICE with sfu-asia -> video resumed ${((Date.now() - tKill) / 1000).toFixed(1)} s after the crash`);
    docker('start sfu-us');
    restore.pop();

    console.log(`\n\x1b[32mAll ${checks} checks passed.\x1b[0m`);
  } finally {
    for (const c of clients) await c.leave().catch(() => {});
    for (const f of restore) { try { f(); } catch { /* best effort */ } }
  }
}

main().then(() => process.exit(0), (err) => { console.error(`\n\x1b[31m✘ ${err.stack}\x1b[0m`); process.exit(1); });
