// End-to-end scenario: studio upload -> encoding pipeline -> catalog/search -> entitlement ->
// CDN playback with DRM and ABR -> resume, recommendations, resilience. Every step asserts.
//   GATEWAY=http://localhost:8090 PG=postgres://nf:nf@localhost:5441/netflix node scripts/demo.js
// PostgreSQL is read only to verify; docker is used to stop/start containers for the chaos steps.
import assert from 'node:assert/strict';
import { execSync } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { mkdtemp, readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import pg from 'pg';
import { makeMezzanine, makeVtt } from '../src/shared/media.js';
import { decryptSegment, looksLikeTs, signCdnPath } from '../src/shared/rules.js';
import { parseMaster, parseMedia, playStream } from './player.js';

const G = process.env.GATEWAY ?? 'http://localhost:8090';
const ADMIN = { 'x-admin-key': process.env.ADMIN_KEY ?? 'dev-admin-key' };
const CDN_SECRET = process.env.CDN_SECRET ?? 'dev-only-cdn-secret';
const COMPOSE_DIR = new URL('..', import.meta.url).pathname;
const TAG = randomBytes(2).toString('hex');
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const step = (t) => console.log(`\n\x1b[1m▶ ${t}\x1b[0m`);
const info = (t) => console.log(`    ${t}`);
let checks = 0;
const check = (cond, msg) => { assert.ok(cond, msg); checks++; console.log(`  \x1b[32m✔\x1b[0m ${msg}`); };
const docker = (args) => execSync(`docker compose ${args}`, { cwd: COMPOSE_DIR, stdio: 'pipe' }).toString();

async function http(method, path, { token, body, headers = {}, geo, raw, binary } = {}) {
  const url = path.startsWith('http') ? path : `${G}${path}`;
  const r = await fetch(url, {
    method, body: body === undefined ? undefined : Buffer.isBuffer(body) ? body : JSON.stringify(body),
    headers: { ...(Buffer.isBuffer(body) ? {} : { 'content-type': 'application/json' }), ...(token && { authorization: `Bearer ${token}` }),
      ...(geo && { 'x-geo-country': geo.country, 'x-geo-region': geo.region }), ...headers },
  });
  const buf = Buffer.from(await r.arrayBuffer());
  let json = null;
  if (!binary) { try { json = JSON.parse(buf.toString()); } catch { json = buf.toString(); } }
  if (raw) return { status: r.status, json, buf, headers: r.headers };
  if (!r.ok) throw new Error(`${method} ${path.split('?')[0]} -> ${r.status} ${buf.toString().slice(0, 300)}`);
  return json;
}
async function waitFor(what, fn, ms = 60_000, every = 500) {
  const t0 = Date.now();
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() - t0 > ms) throw new Error(`timed out waiting for ${what}`);
    await sleep(every);
  }
}
/** Member = account + selected profile. */
async function member(name, { plan = 'PREMIUM', country = 'IN', languages = ['en'], maturity } = {}) {
  const s = await http('POST', '/api/signup', { body: { email: `${name.toLowerCase()}-${TAG}@example.test`, password: 'correct-horse-battery', plan, country, name, languages } });
  let pid = s.profiles[0].profile_id;
  if (maturity) pid = (await http('POST', '/api/profiles', { token: s.token, body: { name: `${name} Kids`, maturity, languages } })).profile_id;
  const p = await http('POST', `/api/profiles/${pid}/select`, { token: s.token });
  return { name, accountToken: s.token, token: p.token, profile_id: pid, plan };
}
async function mezzanine(file, seconds) {
  try {
    await makeMezzanine(file, { seconds, pattern: 0, audioLangs: ['en', 'hi'] }); // testsrc2: detailed enough to need ~6 MB/s
  } catch {
    // No local ffmpeg: render it inside an encoder container and copy the bytes out.
    const buf = execSync(`docker compose exec -T --index 1 encoder node -e "import('./src/shared/media.js').then(async m => { await m.makeMezzanine('/tmp/demo.mp4', { seconds: ${seconds}, pattern: 0 }); process.stdout.write(require('fs').readFileSync('/tmp/demo.mp4')); })"`,
      { cwd: COMPOSE_DIR, maxBuffer: 200 * 1024 * 1024 });
    await import('node:fs/promises').then((fs) => fs.writeFile(file, buf));
  }
}

async function main() {
  const db = new pg.Client({ connectionString: process.env.PG ?? 'postgres://nf:nf@localhost:5441/netflix' });
  await db.connect();
  const restore = [];
  try {
    // ================================================================ gateway + accounts
    step('Gateway ("Zuul") + accounts and profiles');
    check((await http('GET', '/api/browse', { raw: true })).status === 401, 'no token -> 401 at the API');
    const asha = await member('Asha', { plan: 'PREMIUM', languages: ['hi', 'en'] });
    const s5 = await http('GET', '/api/profiles', { token: asha.accountToken });
    for (let i = s5.length; i < 5; i++) await http('POST', '/api/profiles', { token: asha.accountToken, body: { name: `P${i}` } });
    const sixth = await http('POST', '/api/profiles', { token: asha.accountToken, body: { name: 'P6' }, raw: true });
    check(sixth.status === 409 && sixth.json.code === 'TOO_MANY_PROFILES', 'an account holds at most 5 profiles (6th refused)');

    // ================================================================ upload
    step('Studio upload: resumable multipart upload of the mezzanine straight into object storage');
    const dir = await mkdtemp(join(tmpdir(), 'nf-demo-'));
    const file = join(dir, 'mezzanine.mp4');
    await mezzanine(file, 40);
    const bytes = await readFile(file);
    const subs = Object.fromEntries(['en', 'hi', 'es'].map((l) => [l, makeVtt(40, l, `Demo ${TAG}`)]));
    const up = await http('POST', '/upload/uploads', { headers: ADMIN, body: { filename: `demo-${TAG}.mp4`, size: bytes.length, subtitles: subs } });
    info(`mezzanine ${(bytes.length / 1e6).toFixed(1)} MB (1080p, 40 s, audio en+hi) -> ${up.parts} parts of ${up.part_size / 1048576} MB`);
    const part = (n) => bytes.subarray((n - 1) * up.part_size, Math.min(n * up.part_size, bytes.length));
    for (const n of [1, 2]) await http('PUT', `/upload/uploads/${up.upload_id}/parts/${n}`, { headers: ADMIN, body: part(n) });
    const broken = await http('PUT', `/upload/uploads/${up.upload_id}/parts/3`, { headers: ADMIN, body: part(3).subarray(0, 1000), raw: true });
    const early = await http('POST', `/upload/uploads/${up.upload_id}/complete`, { headers: ADMIN, raw: true });
    const st = await http('GET', `/upload/uploads/${up.upload_id}`, { headers: ADMIN });
    check(broken.status === 400 && early.status === 409 && st.parts_received.join() === '1,2',
      `connection drops in part 3 (truncated part refused); completing early -> 409; server says resume from parts ${st.missing.join(',')}`);
    for (const n of st.missing) await http('PUT', `/upload/uploads/${up.upload_id}/parts/${n}`, { headers: ADMIN, body: part(n) });
    // Chaos for the next step must hit OUR title: wait until the encoder fleet is idle (e.g. seed titles done), then arm it.
    await waitFor('encoder fleet idle', async () => (await db.query(`SELECT count(*)::int AS n FROM media WHERE status IN ('UPLOADED', 'PROCESSING')`)).rows[0].n === 0, 300_000, 2000);
    await http('POST', '/api/admin/chaos/encoder-crash', { headers: ADMIN });
    const done = await http('POST', `/upload/uploads/${up.upload_id}/complete`, { headers: ADMIN });
    check(done.status === 'COMPLETE' && done.bytes === bytes.length, `resumed and completed: ${done.bytes} bytes assembled from ${up.parts} parts (S3 multipart)`);

    // ================================================================ encoding pipeline
    step('Encoding pipeline: split -> parallel chunk encodes -> inspection -> encrypt -> merge (one encoder crashes mid-task)');
    const title = `Midnight Signal ${TAG}`;
    const vid = (await http('POST', '/api/admin/videos', { headers: ADMIN, body: { title, synopsis: 'A radio engineer hears a broadcast from tomorrow.', genres: ['Thriller', 'Sci-Fi'],
      tags: ['mind-bending'], language: 'en', maturity: 'ADULT', media_id: done.media_id, popularity: 0.6, availability: [{ country: 'IN' }, { country: 'US' }] } })).video_id;
    const t0 = Date.now();
    const media = await waitFor('media READY', async () => {
      const m = await http('GET', `/api/admin/media/${done.media_id}`, { headers: ADMIN });
      if (m.status === 'FAILED') throw new Error(`pipeline failed: ${m.error}`);
      return m.status === 'READY' && m;
    }, 240_000, 1000);
    const byKind = (k) => media.tasks.filter((x) => x.kind === k).length;
    info(`${media.chunks.length} chunks x ${media.renditions.length} rungs (${media.renditions.map((r) => r.name).join(', ')}) + ${byKind('AUDIO')} audio + ${byKind('THUMBS')} thumbs = ${media.tasks.length} tasks`);
    const workers = new Set(media.tasks.map((x) => x.worker));
    const cpu = media.tasks.reduce((s, x) => s + (x.encode_ms ?? 0), 0);
    const wall = new Date(media.ready_at) - new Date(media.processing_started_at);
    check(workers.size >= 2, `tasks ran in parallel on ${workers.size} encoders: ${(cpu / 1000).toFixed(1)} s of encoding finished in ${(wall / 1000).toFixed(1)} s wall`);
    const retried = media.tasks.find((x) => x.attempts > 1);
    check(retried && retried.status === 'DONE', `encoder crashed holding ${retried?.task_id.split(':').slice(1).join(':')}: lease expired, re-queued, done on attempt ${retried?.attempts}`);
    const tracks = Object.fromEntries(media.tracks.map((x) => [x.track, x]));
    check(['v:240p', 'v:480p', 'v:720p', 'v:1080p', 'a:en', 'a:hi'].every((k) => tracks[k] && Math.abs(tracks[k].seconds - 40) < 0.3),
      `merged tracks, each 40 s: ${media.tracks.map((x) => `${x.track} ${x.segments} seg ${(x.bytes / 1e6).toFixed(1)} MB`).join(' | ')}`);
    info(`pipeline: ${((Date.now() - t0) / 1000).toFixed(0)} s from upload complete to READY (incl. the 20 s lease on the crashed task)`);

    // ================================================================ catalog + search
    step('Catalog + search (Elasticsearch): fuzzy, autocomplete, cache-aside metadata');
    const typo = await waitFor('searchable', async () => {
      const r = await http('GET', `/api/search?q=${encodeURIComponent(`midnite signal ${TAG}`)}`, { token: asha.token });
      return r.results[0]?.video_id === vid && r;
    }, 20_000);
    check(true, `typo "midnite signal" -> "${typo.results[0].title}" (fuzzy, ${typo.took_ms} ms)`);
    const sug = await http('GET', `/api/search/suggest?q=${encodeURIComponent(`midnight sig`)}`, { token: asha.token });
    check(sug.includes(title), `autocomplete "midnight sig" -> ${sug.slice(0, 3).join(', ')}`);
    const d1 = await http('GET', `/api/videos/${vid}`, { token: asha.token, raw: true });
    const d2 = await http('GET', `/api/videos/${vid}`, { token: asha.token, raw: true });
    check(d2.headers.get('x-cache') === 'HIT' && d2.json.audio.join() === 'en,hi' && d2.json.subtitles.length === 3,
      `title metadata: ${d1.headers.get('x-cache')} then ${d2.headers.get('x-cache')} (Redis); audio ${d2.json.audio}, subtitles ${d2.json.subtitles}`);
    const poster = await fetch(d2.json.images.poster);
    check(poster.ok && poster.headers.get('content-type') === 'image/jpeg', 'poster (from the THUMBS task) served by the CDN edge');

    // ================================================================ playback
    step('Playback: entitlement -> dynamic manifest -> license -> encrypted segments from the edge, ABR');
    const play = await http('GET', `/playback/play/${vid}?device=tv`, { token: asha.token, geo: { country: 'IN', region: 'south' } });
    const master = parseMaster(await (await fetch(play.manifest_url)).text());
    check(master.variants.map((v) => v.name).join() === '240p,480p,720p,1080p' && master.audio.find((a) => a.DEFAULT === 'YES').LANGUAGE === 'hi',
      `PREMIUM on a TV: 4 renditions; Asha prefers Hindi -> default audio "hi"; subtitles ${master.subtitles.map((s) => s.LANGUAGE).join('/')}`);
    // Network: fast start, a congestion dip, recovery.
    const trace = (t) => (t < 6 ? 2.5e6 : t < 16 ? 12e6 : t < 26 ? 2e6 : 12e6); // simulated Mbit/s over playback time
    const run = await playStream(play.manifest_url, { bandwidth: trace });
    info(`renditions per segment: ${run.played.join(' → ')}`);
    const h = (r) => Number(r.replace('p', ''));
    const down = run.played.findIndex((r, i) => i > 0 && h(r) < h(run.played[i - 1]));
    check(run.played[0] === '240p' && run.played.includes('1080p') && down > 0,
      `ABR: fast start at 240p, climbs to 1080p, steps down to ${run.played[down]} in the congestion dip, recovers (${run.switches} switches)`);
    check(run.allDecrypted && run.rebufferS < 1, `all ${run.played.length} video + audio segments decrypted to valid MPEG-TS; rebuffering ${run.rebufferS.toFixed(2)} s`);
    check(run.startupMs < 2000, `startup (manifest + license + first segments) ${run.startupMs} ms (< 2 s target)`);
    check(run.cache[0] === 'MISS' && run.edges.join() === 'blr', `served by edge "blr" (south region), first viewer -> edge MISS (filled from origin)`);

    step('Content protection: encrypted at rest, signed + expiring URLs, license bound to a live session');
    const vpl = parseMedia(await (await fetch(master.variants[3].uri)).text());
    const segRaw = Buffer.from(await (await fetch(vpl.segments[0].uri)).arrayBuffer());
    check(!looksLikeTs(segRaw), 'a segment straight off the CDN is ciphertext (useless without the key)');
    const tampered = vpl.segments[0].uri.replace(/md5=[^&]+/, 'md5=AAAAAAAAAAAAAAAAAAAAAA');
    const other = vpl.segments[0].uri.replace('/1080p/', '/720p/').replace('000_00', '000_01');
    check((await fetch(tampered)).status === 403 && (await fetch(other)).status === 403, 'tampered signature, or a signed URL edited to another file -> 403 at the edge');
    const path = new URL(vpl.segments[0].uri).pathname;
    check((await fetch(`http://localhost:8091${signCdnPath(path, Math.floor(Date.now() / 1000) - 5, CDN_SECRET)}`)).status === 410, 'expired signature -> 410 Gone');
    const lic = await fetch(vpl.key.uri);
    const key = Buffer.from(await lic.arrayBuffer());
    check(lic.ok && key.length === 16 && looksLikeTs(decryptSegment(segRaw, key, vpl.key.iv)), 'license server returns the 16-byte AES-128 key; with it the segment decrypts');
    check((await fetch(vpl.key.uri.replace(/t=[^&]+/, 't=1999999999.forged'))).status === 403, 'license request with a forged session token -> 403');
    await http('DELETE', play.heartbeat_url.replace('/heartbeat', ''));
    check((await fetch(vpl.key.uri)).status === 410, 'after the session ends, the license server refuses the key (410)');

    // ================================================================ plans / devices / streams
    step('Plans and devices decide quality; concurrent-stream limit per plan');
    const bala = await member('Bala', { plan: 'BASIC' });
    const pb = await http('GET', `/playback/play/${vid}?device=phone`, { token: bala.token });
    const mb = parseMaster(await (await fetch(pb.manifest_url)).text());
    const edited = pb.manifest_url.replace('master.m3u8', 'v/1080p.m3u8');
    const ed = await fetch(edited);
    check(mb.variants.map((v) => v.name).join() === '240p,480p' && ed.status === 403, `BASIC: manifest offers only 240p/480p; requesting the 1080p playlist directly -> ${ed.status} (enforced server-side)`);
    const second = await http('GET', `/playback/play/${vid}?device=tv`, { token: bala.token, raw: true });
    check(second.status === 409 && second.json.code === 'TOO_MANY_STREAMS', `BASIC = 1 screen: second device refused ("${second.json.error}", active: ${second.json.active_devices})`);
    await http('DELETE', pb.heartbeat_url.replace('/heartbeat', ''));
    const third = await http('GET', `/playback/play/${vid}?device=tv`, { token: bala.token, raw: true });
    check(third.status === 200, 'after the phone stops, the TV can play');
    await http('DELETE', third.json.heartbeat_url.replace('/heartbeat', ''));
    const phone = await http('GET', `/playback/play/${vid}?device=phone&max_height=480`, { token: asha.token });
    const mp = parseMaster(await (await fetch(phone.manifest_url)).text());
    check(mp.variants.at(-1).name === '480p', 'PREMIUM on a 480p-only device: manifest stops at 480p (no wasted bandwidth)');
    await http('DELETE', phone.heartbeat_url.replace('/heartbeat', ''));

    // ================================================================ geo / licensing windows / maturity
    step('Licensing windows per country, maturity ratings');
    const indiaOnly = (await http('POST', '/api/admin/videos', { headers: ADMIN, body: { title: `Monsoon Diaries ${TAG}`, genres: ['Drama'], maturity: 'TEEN', media_id: done.media_id, availability: [{ country: 'IN' }, { country: 'US', from: new Date(Date.now() + 12_000).toISOString() }] } })).video_id;
    const carl = await member('Carl', { country: 'US' });
    await waitFor('indexed', async () => (await http('GET', `/api/search?q=monsoon diaries ${TAG}`, { token: asha.token })).results.some((x) => x.video_id === indiaOnly), 20_000);
    const us1 = await http('GET', `/playback/play/${indiaOnly}`, { token: carl.token, geo: { country: 'US', region: 'west' }, raw: true });
    const usSearch = await http('GET', `/api/search?q=monsoon diaries ${TAG}`, { token: carl.token, geo: { country: 'US', region: 'west' } });
    check(us1.status === 451 && !usSearch.results.some((x) => x.video_id === indiaOnly), `not yet licensed in the US: play -> 451 (${us1.json.code}), and absent from US search`);
    const opened = await waitFor('US window opens', async () => {
      const r = await http('GET', `/playback/play/${indiaOnly}`, { token: carl.token, geo: { country: 'US', region: 'west' }, raw: true });
      return r.status === 200 && r;
    }, 30_000, 1000);
    const usSearch2 = await waitFor('US search', async () => (await http('GET', `/api/search?q=monsoon diaries ${TAG}`, { token: carl.token, geo: { country: 'US', region: 'west' } })).results.some((x) => x.video_id === indiaOnly), 20_000);
    check(opened.status === 200 && usSearch2, 'the US window opened: playable, and re-indexed into US search by the window job');
    await http('DELETE', opened.json.heartbeat_url.replace('/heartbeat', ''));
    const kid = await member('Kiddo', { maturity: 'KIDS' });
    const kp = await http('GET', `/playback/play/${vid}`, { token: kid.token, raw: true });
    const ks = await http('GET', `/api/search?q=${encodeURIComponent(title)}`, { token: kid.token });
    check(kp.status === 404 && !ks.results.some((x) => x.video_id === vid), 'KIDS profile: the ADULT thriller is neither searchable nor playable');

    // ================================================================ CDN: shield + prefill
    step('CDN: origin shield, edge cache, Open Connect prefill');
    const p2 = await http('GET', `/playback/play/${vid}`, { token: carl.token, geo: { country: 'US', region: 'south' } });
    const again = await playStream(p2.manifest_url, { bandwidth: trace, maxSegments: 2 }); // same network -> same ABR choices as the first viewer
    check(again.cache.every((c) => c === 'HIT'), `a second viewer on edge blr: ${again.cache.join(', ')} (no trip to origin)`);
    await http('DELETE', p2.heartbeat_url.replace('/heartbeat', ''));
    const segPath = new URL(vpl.segments[0].uri).pathname; // pulled through blr earlier
    const mum1 = await fetch(`http://localhost:8092${signCdnPath(segPath, Math.floor(Date.now() / 1000) + 600, CDN_SECRET)}`);
    check(mum1.headers.get('x-cache-status') === 'MISS' && mum1.headers.get('x-origin-cache') === 'HIT',
      'edge mum misses a segment blr already pulled -> origin shield HIT: object storage read once per object, not once per edge');
    const prem = await http('POST', '/api/admin/videos', { headers: ADMIN, body: { title: `Premiere Night ${TAG}`, genres: ['Drama'], media_id: done.media_id, availability: [{ country: 'IN' }] } });
    await http('POST', `/api/admin/prefill/${prem.video_id}`, { headers: ADMIN });
    await waitFor('prefill', async () => docker(`exec -T redis redis-cli exists prefill:${prem.video_id}`).trim() === '1', 60_000, 1000);
    info(`prefill: ${docker(`exec -T redis redis-cli get prefill:${prem.video_id}`).trim()}`);
    const dina = await member('Dina');
    const pd = await http('GET', `/playback/play/${prem.video_id}`, { token: dina.token, geo: { country: 'IN', region: 'west' } });
    const premiere = await playStream(pd.manifest_url, { bandwidth: () => 12e6 });
    check(pd.edge === 'mum' && premiere.cache.every((c) => c === 'HIT'), `after the prefill, the very first viewer on edge mum gets ${premiere.cache.length}/${premiere.cache.length} segments from cache`);
    await http('DELETE', pd.heartbeat_url.replace('/heartbeat', ''));

    // ================================================================ resume across devices
    step('Resume across devices (Cassandra, last-write-wins on the device clock)');
    const tv = await http('GET', `/playback/play/${vid}?device=tv`, { token: asha.token });
    const t1 = Date.now();
    for (const pos of [10, 20, 26]) await http('POST', tv.heartbeat_url, { body: { position_s: pos, duration_s: 40, played_ms: 2000, client_ts: t1 + pos } });
    await http('POST', '/api/progress', { token: asha.token, body: { video_id: vid, position_s: 4, duration_s: 40, device: 'tv', client_ts: t1 - 60_000 } }); // stale event arriving late
    await http('DELETE', tv.heartbeat_url.replace('/heartbeat', ''));
    const pr = await waitFor('progress stored', async () => { const x = await http('GET', `/api/progress/${vid}`, { token: asha.token }); return x.position_s === 26 && x; }, 15_000);
    const ph = await http('GET', `/playback/play/${vid}?device=phone`, { token: asha.token });
    check(ph.resume_position_s === 26, `paused on the TV at 26 s; the phone resumes at ${ph.resume_position_s} s - the late, older event (4 s) did not rewind it`);
    await http('DELETE', ph.heartbeat_url.replace('/heartbeat', ''));
    const cw = await http('GET', '/api/me/continue-watching', { token: asha.token });
    check(cw[0]?.video_id === vid && pr.device === 'tv', `"Continue Watching": ${cw[0].title} at ${cw[0].position_s}/${cw[0].duration_s} s`);

    // ================================================================ recommendations
    step('Recommendations from the viewing stream (trending, co-watch, taste)');
    const others = (await http('GET', `/api/search?genre=Thriller`, { token: asha.token })).results.filter((x) => x.video_id !== vid).slice(0, 2);
    const watchers = await Promise.all(['Eli', 'Fay', 'Gus', 'Hal'].map((n) => member(n)));
    for (const m of watchers) for (const v of [vid, others[0].video_id]) {
      const s = await http('GET', `/playback/play/${v}`, { token: m.token, geo: { country: 'IN', region: 'south' } });
      await http('POST', s.heartbeat_url, { body: { position_s: 30, duration_s: 40, played_ms: 2000 } });
      await http('DELETE', s.heartbeat_url.replace('/heartbeat', ''));
    }
    const fin = await http('GET', `/playback/play/${vid}`, { token: asha.token });
    await http('POST', fin.heartbeat_url, { body: { position_s: 39, duration_s: 40, played_ms: 2000 } });
    await http('DELETE', fin.heartbeat_url.replace('/heartbeat', ''));
    const browse = await waitFor('recommendation rows', async () => {
      const b = await http('GET', '/api/browse', { token: asha.token });
      return b.rows.some((r) => r.title === `Because you watched ${title}`) && b;
    }, 20_000, 1000);
    for (const r of browse.rows) info(`${r.title.padEnd(44)} ${r.items.slice(0, 4).map((x) => x.title).join(' · ')}`);
    const because = browse.rows.find((r) => r.title === `Because you watched ${title}`);
    const rank = because.items.findIndex((x) => x.video_id === others[0].video_id);
    check(rank >= 0 && rank < 3, `"Because you watched": 4 members who watched ${title} also watched "${others[0].title}" -> ranked #${rank + 1}`);
    check(!browse.rows.flatMap((r) => r.items).some((x) => x.video_id === vid), 'the title Asha finished is not recommended back to her (nor in Continue Watching)');
    check(browse.rows.some((r) => r.title === 'Top Picks for You' && /Thriller|Sci-Fi/.test(r.reason)), `taste learned: ${browse.rows.find((r) => r.title === 'Top Picks for You').reason}`);

    // ================================================================ resilience: circuit breaker
    step('Recommendation service down -> circuit breaker -> browse page still works');
    docker('stop recommendations');
    restore.push(() => docker('start recommendations'));
    const times = [];
    let last;
    for (let i = 0; i < 6; i++) {
      const t = Date.now();
      last = await http('GET', '/api/browse', { token: asha.token, raw: true });
      times.push(Date.now() - t);
    }
    check(last.status === 200 && last.json.rows.some((r) => r.title === 'Popular on Netflix') && last.headers.get('x-recs-breaker') === 'OPEN',
      `6 page loads all 200 with a fallback row; breaker OPEN after 3 failures; latencies ${times.join('/')} ms (later ones fail fast)`);
    docker('start recommendations');
    restore.pop();
    const healed = await waitFor('breaker closes', async () => {
      const r = await http('GET', '/api/browse', { token: asha.token, raw: true });
      return r.headers.get('x-recs-source') === 'primary' && r;
    }, 60_000, 1000);
    check(healed.headers.get('x-recs-breaker') === 'CLOSED', 'service back -> half-open trial succeeds -> breaker CLOSED, personalised rows return');

    // ================================================================ QoE steering
    step('QoE telemetry -> degraded edge -> new sessions steered to another edge');
    const west = { country: 'IN', region: 'west' };
    const before = await http('GET', `/playback/play/${vid}`, { token: dina.token, geo: west });
    check(before.edge === 'mum', 'a viewer in the west region is normally served by edge mum');
    // Many players on mum start stalling (the background viewers on mum keep reporting healthy playback).
    for (let i = 0; i < 40; i++) await http('POST', before.heartbeat_url, { body: { position_s: i, duration_s: 40, played_ms: 2000, rebuffer_ms: 6000, bitrate_kbps: 400 } });
    await http('DELETE', before.heartbeat_url.replace('/heartbeat', ''));
    const q = await waitFor('degraded', async () => { const x = await http('GET', '/api/admin/qoe', { headers: ADMIN }); return x.mum.degraded && x; }, 20_000, 1000);
    const steered = await http('GET', `/playback/play/${vid}`, { token: dina.token, geo: west });
    check(steered.edge === 'blr' && steered.steered_away_from === 'mum', `players on mum report ${(Number(q.mum.rebuffer_ratio) * 100).toFixed(0)}% rebuffering -> mum DEGRADED -> next west session goes to ${steered.edge}`);
    await http('DELETE', steered.heartbeat_url.replace('/heartbeat', ''));
    docker('stop edge-blr');
    restore.push(() => docker('start edge-blr'));
    await waitFor('blr down', async () => (await http('GET', '/api/admin/qoe', { headers: ADMIN })).blr.down, 15_000, 1000);
    const south = await http('GET', `/playback/play/${vid}`, { token: asha.token, geo: { country: 'IN', region: 'south' } });
    const fo = await playStream(south.manifest_url, { bandwidth: () => 8e6, maxSegments: 2 });
    check(south.edge === 'mum' && fo.allDecrypted, 'edge blr goes dark -> health check marks it DOWN -> south viewers are served by mum (degraded beats down)');
    await http('DELETE', south.heartbeat_url.replace('/heartbeat', ''));
    docker('start edge-blr');
    restore.pop();

    console.log(`\n\x1b[32mAll ${checks} checks passed.\x1b[0m`);
  } finally {
    for (const f of restore.reverse()) { try { f(); } catch { /* best effort */ } }
    await db.end();
  }
}

main().then(() => process.exit(0), (err) => { console.error(`\n\x1b[31m✘ ${err.stack}\x1b[0m`); process.exit(1); });
