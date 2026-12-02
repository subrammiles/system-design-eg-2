// End-to-end scenario: creator upload (pre-signed, direct to storage) -> pipeline -> dedup -> playback
// tiers -> viral video (distributed counters, hot promotion, edge push, hot metadata) -> engagement ->
// feeds/search/up-next -> RTMP live stream with real-time transcoding -> replay. Every step asserts.
//   GATEWAY=http://localhost:8190 PG=postgres://yt:yt@localhost:5442/youtube node scripts/demo.js
// Needs ffmpeg on the host (test videos + the RTMP "streamer"); PostgreSQL is read only to verify.
import assert from 'node:assert/strict';
import { execSync, spawn } from 'node:child_process';
import { randomBytes, randomInt } from 'node:crypto';
import { mkdtemp, readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import pg from 'pg';
import { ffmpeg, makeMezzanine } from '../src/shared/media.js';
import { signPath } from '../src/shared/rules.js';
import { playVod, watchLive } from './player.js';

const G = process.env.GATEWAY ?? 'http://localhost:8190';
const STORAGE = process.env.STORAGE ?? 'http://localhost:8193';
const COMPOSE_DIR = new URL('..', import.meta.url).pathname;
const docker = (args) => execSync(`docker compose ${args}`, { cwd: COMPOSE_DIR, stdio: 'pipe' }).toString();
const ADMIN = { 'x-admin-key': process.env.ADMIN_KEY ?? 'dev-admin-key' };
const TAG = randomBytes(2).toString('hex');
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const step = (t) => console.log(`\n\x1b[1m▶ ${t}\x1b[0m`);
const info = (t) => console.log(`    ${t}`);
let checks = 0;
const check = (cond, msg) => { assert.ok(cond, msg); checks++; console.log(`  \x1b[32m✔\x1b[0m ${msg}`); };

async function api(method, path, { token, body, headers = {}, region, raw } = {}) {
  const r = await fetch(`${G}/api${path}`, {
    method, body: body && JSON.stringify(body),
    headers: { 'content-type': 'application/json', ...(token && { authorization: `Bearer ${token}` }), ...(region && { 'x-geo-region': region }), ...headers },
  });
  const json = await r.json().catch(() => null);
  if (raw) return { status: r.status, json, headers: r.headers };
  if (!r.ok) throw new Error(`${method} ${path} -> ${r.status} ${JSON.stringify(json)}`);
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
const user = async (h) => api('POST', '/users', { body: { handle: `${h}_${TAG}`, name: h } });
const pool = (n, fn) => Promise.all(Array.from({ length: n }, (_, i) => fn(i)));
async function uploadFile(token, file, title, extra = {}) {
  const up = await api('POST', '/uploads', { token, body: { title, filename: 'clip.mp4', ...extra } });
  const r = await fetch(up.upload_url, { method: 'PUT', body: await readFile(file) });
  if (!r.ok) throw new Error(`PUT -> ${r.status}`);
  return up;
}
const ready = (vid, ms = 180_000) => waitFor(`${vid} READY`, async () => {
  const v = await api('GET', `/admin/videos/${vid}`, { headers: ADMIN });
  if (v.status === 'FAILED') throw new Error(`${vid} failed`);
  return v.status === 'READY' && v;
}, ms, 1000);

async function main() {
  const db = new pg.Client({ connectionString: process.env.PG ?? 'postgres://yt:yt@localhost:5442/youtube' });
  await db.connect();
  const dir = await mkdtemp(join(tmpdir(), 'yt-demo-'));
  const children = [];
  try {
    // ================================================================ upload
    step('Creator upload: pre-signed URL -> straight into object storage -> storage event -> pipeline');
    const tara = await user('tara');
    const subs = await pool(7, (i) => user(`sub${i}`));
    await pool(3, (i) => api('POST', `/channels/${tara.user_id}/subscribe`, { token: subs[i].token })); // before the upload: fan-out on write
    // Three random boxes: unique content per run (otherwise a re-run would be a perceptual duplicate of the last run).
    const boxes = () => Array.from({ length: 3 }, () => ({ x: randomInt(0, 1400), y: randomInt(0, 740), color: `0x${randomBytes(3).toString('hex')}` }));
    const box = boxes();
    const file = join(dir, 'original.mp4');
    await makeMezzanine(file, { seconds: 20, pattern: 0, audioLangs: ['en'], box });
    const bytes = (await readFile(file)).length;
    const up = await api('POST', '/uploads', { token: tara.token, body: { title: `Kubernetes in 20 seconds ${TAG}`, description: 'containers, pods and services, fast', tags: ['kubernetes', 'devops', 'tutorial'], filename: 'k8s.mp4' } });
    const url = new URL(up.upload_url);
    info(`upload URL: ${url.origin}${url.pathname}?md5=…&expires=${url.searchParams.get('expires')} (valid 15 min)`);
    const other = up.upload_url.replace(url.pathname, url.pathname.replace('k8s.mp4', 'evil.mp4'));
    const expired = `${STORAGE}${signPath(url.pathname, Math.floor(Date.now() / 1000) - 10, 'dev-only-upload-secret')}`;
    const [s1, s2, s3] = await Promise.all([fetch(other, { method: 'PUT', body: 'x' }), fetch(expired, { method: 'PUT', body: 'x' }), fetch(up.upload_url)]);
    check(s1.status === 403 && s2.status === 410 && s3.status === 403, 'the signed URL works for exactly one object key, method PUT, until it expires (403 / 410 / 403)');
    const t0 = Date.now();
    const put = await fetch(up.upload_url, { method: 'PUT', body: await readFile(file) });
    check(put.ok, `PUT ${(bytes / 1e6).toFixed(1)} MB directly to storage in ${Date.now() - t0} ms - no API server handled the bytes`);
    const v1 = await ready(up.video_id);
    const tasks = v1.tasks;
    const workers = new Set(tasks.map((t) => t.worker));
    check(tasks.length === 5 && tasks.every((t) => t.status === 'DONE') && workers.size >= 2,
      `storage event -> fingerprint -> ${tasks.filter((t) => t.kind === 'RENDITION').map((t) => t.rendition).join('/')} + storyboard on ${workers.size} encoders in parallel; READY ${((Date.now() - t0) / 1000).toFixed(0)} s after the upload`);

    // ================================================================ dedup
    step('Deduplication: exact re-upload, re-encoded copy ("Content ID"), and a genuinely different video');
    const ravi = await user('ravi');
    const copy = join(dir, 'reencoded.mp4');
    await ffmpeg(['-i', file, '-vf', 'scale=-2:720', '-c:v', 'libx264', '-preset', 'veryfast', '-b:v', '1500k', '-c:a', 'aac', '-b:a', '96k', copy]);
    const diff = join(dir, 'different.mp4');
    await makeMezzanine(diff, { seconds: 20, pattern: 0, audioLangs: ['en'], box: boxes() });
    const exact = await uploadFile(ravi.token, file, `K8s tutorial (reupload) ${TAG}`);
    const reenc = await uploadFile(ravi.token, copy, `kubernetes fast ${TAG} [720p rip]`);
    const fresh = await uploadFile(ravi.token, diff, `My own cluster walkthrough ${TAG}`);
    const [e1, e2] = await Promise.all([ready(exact.video_id), ready(reenc.video_id)]);
    check(e1.asset_id === v1.asset_id && e1.dedup.how === 'exact' && e1.tasks.length === v1.tasks.length && e1.duplicate_of === up.video_id,
      'byte-identical re-upload: SHA-256 match -> points at the existing encodes, nothing transcoded');
    check(e2.asset_id === v1.asset_id && e2.dedup.how === 'perceptual' && e2.dedup.similarity >= 0.9,
      `re-encoded 720p copy (different bytes): perceptual fingerprint similarity ${e2.dedup.similarity} -> reuses the original's encodes`);
    const f1 = await ready(fresh.video_id);
    check(f1.asset_id !== v1.asset_id && !f1.duplicate_of, 'same length, same test pattern, different content -> NOT a duplicate (own asset, encoded)');
    const assets = (await db.query('SELECT count(*)::int AS n FROM assets WHERE asset_id = ANY($1)', [[v1.asset_id, f1.asset_id]])).rows[0].n;
    check(assets === 2, '4 uploads -> 2 encoded assets (storage and CPU saved for the duplicates)');

    // ================================================================ playback: long tail
    step('Playback of a new (long-tail) video: served by the origin tier, not pushed to the edges');
    const p1 = await api('GET', `/play/${up.video_id}`, { region: 'asia' });
    check(p1.tier === 'origin', `GET /play -> ${p1.url.replace(/\/media\/.*/, '/media/…/master.m3u8')} (tier: origin)`);
    const run1 = await playVod(p1.url, { bandwidth: (t) => (t < 4 ? 1.5e6 : 6e6) });
    check(run1.allTs && run1.tiers.join() === 'origin' && Math.abs(run1.seconds - 20) < 0.5,
      `ABR ${run1.played.join(' → ')}; all ${run1.played.length} segments valid MPEG-TS, startup ${run1.startupMs} ms`);
    const vtt = await (await fetch(p1.storyboard.vtt)).text();
    const cues = vtt.split('\n').filter((l) => l.includes('#xywh='));
    const sprites = new Set(cues.map((c) => c.split('#')[0]));
    const sprite = await fetch(p1.storyboard.sprite);
    check(cues.length === 10 && sprites.size === 1 && sprite.headers.get('content-type') === 'image/jpeg',
      `storyboard: ${cues.length} scrub thumbnails = ONE sprite image + offsets (${cues[3]}) -> 1 request instead of ${cues.length}`);

    // ================================================================ viral: counters + hot promotion
    step('Going viral: 400 viewers at once (+ one refreshing 50x) -> distributed counters');
    const s0 = await api('GET', '/admin/stats', { headers: ADMIN });
    const before = (await api('GET', `/videos/${up.video_id}`)).views;
    await pool(400, (i) => api('POST', `/videos/${up.video_id}/view`, { body: { viewer_id: `viewer-${TAG}-${i}` } }));
    const spam = await pool(50, () => api('POST', `/videos/${up.video_id}/view`, { body: { viewer_id: `bot-${TAG}` } }));
    const shown = await waitFor('counts', async () => { const v = await api('GET', `/videos/${up.video_id}`); return v.views - before === 401 && v; }, 15_000, 300);
    check(spam.filter((r) => r.counted).length === 1, 'the refresher is counted once (one view per viewer per video per hour)');
    check(true, `count shown to users (Redis, read-through): ${shown.views} views (+401) within seconds`);
    const dbViews = await waitFor('db flush', async () => { const r = (await db.query('SELECT views FROM videos WHERE video_id = $1', [up.video_id])).rows[0]; return Number(r.views) - before === 401 && r; }, 15_000, 500);
    const s1b = await api('GET', '/admin/stats', { headers: ADMIN });
    const batches = s1b.counters.db_batches - s0.counters.db_batches;
    check(Number(dbViews.views) === shown.views && batches <= 8,
      `PostgreSQL row = ${dbViews.views}: 451 requests reached it as ${batches} batched UPDATE(s) (API pre-aggregation -> Kafka -> aggregator)`);

    step('Hot video: crossed the hot threshold -> pushed to every edge -> served from edges');
    const hot = await waitFor('edge push', async () => {
      const p = await api('GET', `/play/${up.video_id}`, { region: 'america' });
      return p.tier.startsWith('edge') && p;
    }, 30_000, 1000);
    const pushed = await waitFor('push done', async () => { const r = (await fetch(`http://localhost:8192/health`)).ok; return r && (await db.query('SELECT hot FROM videos WHERE video_id = $1', [up.video_id])).rows[0].hot; }, 10_000);
    await sleep(1500);
    const runUs = await playVod(hot.url, { bandwidth: () => 6e6 });
    const runIn = await playVod((await api('GET', `/play/${up.video_id}`, { region: 'asia' })).url, { bandwidth: () => 6e6 });
    check(pushed && hot.tier === 'edge:us' && runUs.cache.every((c) => c === 'HIT') && runIn.tiers.join() === 'edge:in' && runIn.cache.every((c) => c === 'HIT'),
      `>= 300 views/hour -> hot -> pushed to edges in + us; first viewers in America and Asia get ${runUs.cache.length}/${runUs.cache.length} edge HITs`);
    const longTail = await api('GET', `/play/${fresh.video_id}`, { region: 'america' });
    check(longTail.tier === 'origin', 'the long-tail video next to it still comes from the origin (edge caches kept for hot content)');

    step('Hot metadata: 2000 concurrent reads of the viral video right after an edit (CDC invalidation)');
    await api('PATCH', `/videos/${up.video_id}`, { token: tara.token, body: { title: `Kubernetes in 20 seconds ${TAG} (updated!)` } });
    // Wait (without reading the video ourselves) until CDC has dropped every cached replica.
    await waitFor('cache invalidated', async () => docker(`exec -T redis redis-cli exists ${[0, 1, 2, 3].map((r) => `meta:${up.video_id}:${r}`).join(' ')}`).trim() === '0', 10_000, 200);
    await sleep(1100); // and the API instances' 1 s L1 entries have aged out
    const m0 = await pool(4, () => api('GET', '/admin/stats', { headers: ADMIN }));
    const reads = await pool(2000, () => api('GET', `/videos/${up.video_id}`, { raw: true }));
    check(reads.every((r) => r.json.title.endsWith('(updated!)')), 'every one of the 2000 readers sees the edited title (CDC invalidated Redis replicas + both APIs\' L1)');
    const m1 = await pool(4, () => api('GET', '/admin/stats', { headers: ADMIN }));
    const sum = (arr, f) => Object.values(Object.fromEntries(arr.map((st) => [st.instance, f(st)]))).reduce((x, y) => x + y, 0);
    const dbReads = sum(m1, (st) => st.meta_cache.db) - sum(m0, (st) => st.meta_cache.db);
    const src = reads.reduce((acc, r) => { const k = r.headers.get('x-meta-source').replace(/replica\d/, 'replica'); acc[k] = (acc[k] ?? 0) + 1; return acc; }, {});
    check(dbReads >= 1 && dbReads <= 2 && src.L1 >= 1900, `2000 concurrent reads on a cold key -> ${dbReads} PostgreSQL read(s) (single-flight per API instance); ${JSON.stringify(src)}`);
    // Keep reading for a few seconds: every second each API's L1 entry expires and it reads ONE random replica.
    const replicaHits = new Map();
    for (let w = 0; w < 6; w++) {
      await sleep(1100);
      for (const r of await pool(100, () => api('GET', `/videos/${up.video_id}`, { raw: true }))) {
        const k = r.headers.get('x-meta-source');
        if (k.startsWith('L2')) replicaHits.set(k, (replicaHits.get(k) ?? 0) + 1);
      }
    }
    check(replicaHits.size >= 2, `hot key in Redis is replicated x4: L2 reads spread over ${[...replicaHits].map(([k, n]) => `${k.slice(3)}=${n}`).join(', ')} (no single cache node takes it all)`);
    const sr = await waitFor('search updated', async () => (await api('GET', `/search?q=${encodeURIComponent(`kubernetes updated ${TAG}`)}`)).results.find((x) => x.video_id === up.video_id), 15_000);
    check(sr.title.endsWith('(updated!)'), 'the edit reached search too (outbox -> Kafka -> indexer)');

    // ================================================================ engagement
    step('Likes and comments');
    const fans = await pool(30, (i) => user(`fan${i}`));
    await pool(30, (i) => api('POST', `/videos/${up.video_id}/like`, { token: fans[i].token }));
    const twice = await api('POST', `/videos/${up.video_id}/like`, { token: fans[0].token });
    await pool(5, (i) => api('DELETE', `/videos/${up.video_id}/like`, { token: fans[i + 1].token }));
    const liked = await waitFor('likes', async () => { const v = await api('GET', `/videos/${up.video_id}`); return v.likes === 25 && v; }, 10_000, 300);
    check(!twice.changed && liked.likes === 25, '30 likes, one double-tap ignored, 5 unlikes -> 25 (one like per user, counted through the same pipeline)');
    for (let i = 0; i < 45; i++) await api('POST', `/videos/${up.video_id}/comments`, { token: fans[i % 30].token, body: { text: `comment ${i}` } });
    const top = (await api('GET', `/videos/${up.video_id}/comments?limit=20`)).comments[0];
    await api('POST', `/videos/${up.video_id}/comments`, { token: tara.token, body: { text: 'thanks!', parent_id: top.comment_id } });
    const pages = [];
    let cursor = '';
    do { const p = await api('GET', `/videos/${up.video_id}/comments?limit=20${cursor}`); pages.push(p.comments.length); cursor = p.next_cursor ? `&cursor=${p.next_cursor}` : ''; } while (cursor);
    const replies = await api('GET', `/comments/${top.comment_id}/replies`);
    const vc = await api('GET', `/videos/${up.video_id}`);
    check(pages.join() === '20,20,5' && replies[0].text === 'thanks!' && vc.comment_count === 45, `45 comments paged ${pages.join(' + ')} with a keyset cursor; creator reply threaded; comment_count ${vc.comment_count}`);

    // ================================================================ discovery
    step('Search, autocomplete, up next');
    const typo = await api('GET', `/search?q=${encodeURIComponent(`kubernets ${TAG}`)}`);
    check(typo.results[0]?.video_id === up.video_id && !typo.results.some((r) => [exact.video_id, reenc.video_id].includes(r.video_id)),
      `typo "kubernets" -> "${typo.results[0].title}"; the Content-ID duplicates are not listed`);
    const typed = `kubernetes in 20 seconds ${TAG.slice(0, 3)}`;
    const sug = await api('GET', `/search/suggest?q=${encodeURIComponent(typed)}`);
    check(sug[0]?.includes(TAG), `autocomplete while typing "${typed}" -> "${sug[0]}"`);
    await pool(6, async (i) => { for (const v of [up.video_id, fresh.video_id]) await api('POST', `/videos/${v}/view`, { body: { viewer_id: `binge-${TAG}-${i}` } }); });
    const next = await waitFor('co-watch', async () => { const n = await api('GET', `/videos/${up.video_id}/next`); return n[0]?.video_id === fresh.video_id && n; }, 15_000, 500);
    check(true, `up next after "${vc.title.slice(0, 24)}…": "${next[0].title}" (${next[0].why})`);

    // ================================================================ live + feeds
    step('Live streaming: RTMP ingest -> real-time transcode -> sliding-window HLS via the edges');
    const zoe = await user('zoe');
    await pool(7, (i) => api('POST', `/channels/${zoe.user_id}/subscribe`, { token: subs[i].token }));
    const live = await api('POST', '/live/start', { token: zoe.token, body: { title: `Speedrun night ${TAG}` } });
    info(`ingest: ${live.rtmp_url}/<stream key>`);
    await waitFor('ingest armed', async () => (await api('GET', `/live/${live.stream_id}`)).status === 'WAITING', 20_000);
    await sleep(800);
    const push = (key, seconds) => spawn('ffmpeg', ['-hide_banner', '-loglevel', 'error', '-re', '-f', 'lavfi', '-i', 'testsrc2=size=1280x720:rate=25', '-f', 'lavfi', '-i', 'sine=frequency=660',
      '-t', String(seconds), '-c:v', 'libx264', '-preset', 'veryfast', '-g', '50', '-c:a', 'aac', '-f', 'flv', `${live.rtmp_url}/${key}`]);
    const bad = push('sk_wrong_key', 4);
    const badExit = await new Promise((r) => bad.on('exit', r));
    const afterBad = await waitFor('rejected', async () => { const s = await api('GET', `/live/${live.stream_id}`); return s.rejected_publishers >= 1 && s; }, 10_000);
    check(badExit !== 0 && afterBad.status === 'WAITING', 'a publisher with the wrong stream key is cut off at ingest (listener re-armed)');
    await sleep(1000);
    const streamer = push(live.stream_key, 36);
    children.push(streamer);
    const tPush = Date.now();
    const on = await waitFor('LIVE', async () => { const s = await api('GET', `/live/${live.stream_id}`); return s.status === 'LIVE' && s; }, 30_000, 250);
    check(on.status === 'LIVE', `streamer connected; first 2 s segment transcoded and published ${((Date.now() - tPush) / 1000).toFixed(1)} s after the push started`);
    const feed = await waitFor('feed', async () => { const f = await api('GET', '/feed', { token: subs[0].token }); return f.some((x) => x.video_id === live.video_id) && f.some((x) => x.video_id === up.video_id) && f; }, 20_000);
    const viaLive = feed.find((x) => x.video_id === live.video_id).via; const viaTara = feed.find((x) => x.video_id === up.video_id).via;
    const inboxRows = (await db.query('SELECT count(*)::int AS n FROM feed_inbox WHERE video_id = $1', [live.video_id])).rows[0].n;
    check(viaLive.startsWith('pulled') && viaTara.startsWith('inbox') && inboxRows === 0,
      `subscriber feed: Tara's upload via ${viaTara} (3 subscribers); Zoe's live via ${viaLive} (7 > limit 5, no inbox rows written)`);
    const pl = await api('GET', `/play/${live.video_id}`, { region: 'asia' });
    check(pl.live && pl.tier === 'edge:in', 'live streams are always served by the edges');
    await sleep(6000); // let the window fill
    const viewers = await pool(40, () => watchLive(pl.url, { seconds: 10, streamStart: tPush }));
    const v0 = viewers[0];
    const polls = viewers.reduce((s, v) => s + v.polls, 0);
    // Each MISS / EXPIRED / STALE (stale served while ONE background refresh runs) = one trip past the edge.
    const upstream = viewers.flatMap((v) => v.playlistCache).filter((c) => ['MISS', 'EXPIRED', 'STALE'].includes(c)).length;
    const lat = viewers.flatMap((v) => v.latencyS);
    const maxLat = Math.max(...lat);
    check(viewers.every((v) => v.allTs && v.segments >= 4) && v0.sequences.at(-1) > v0.sequences[0] && Math.max(...v0.windowSizes) <= 6,
      `40 viewers, 10 s each: every new segment fetched and valid; window slides (media sequence ${v0.sequences[0]} -> ${v0.sequences.at(-1)}, never more than ${Math.max(...v0.windowSizes)} segments)`);
    check(upstream <= 16, `live playlist micro-caching + request collapsing: ${polls} viewer polls in 10 s -> ${upstream} refreshes past the edge (~1 per second, however many viewers)`);
    check(maxLat < 10, `live latency (newest playable media vs. real time since the streamer started): ${Math.min(...lat).toFixed(1)}-${maxLat.toFixed(1)} s (2 s segments + transcode + 1 s playlist cache)`);
    const ls = await api('GET', `/search?q=${encodeURIComponent(`speedrun ${TAG}`)}`);
    check(ls.results.find((x) => x.video_id === live.video_id)?.live === true, 'search lists the stream, flagged LIVE');
    await api('POST', `/live/${live.stream_id}/stop`, { token: zoe.token });
    const streamed = (Date.now() - tPush) / 1000;
    const replay = await waitFor('replay', async () => { const v = await api('GET', `/videos/${live.video_id}`); return v.status === 'READY' && v; }, 30_000, 500);
    const pr = await api('GET', `/play/${live.video_id}`);
    const rp = await playVod(pr.url, { bandwidth: () => 8e6 });
    check(!pr.live && rp.allTs && Math.abs(rp.seconds - streamed) < 4,
      `stopped -> "${replay.title}" is now an on-demand replay: ${rp.seconds.toFixed(0)} s of video (streamed ${streamed.toFixed(0)} s), every segment kept`);

    console.log(`\n\x1b[32mAll ${checks} checks passed.\x1b[0m`);
  } finally {
    for (const c of children) c.kill('SIGKILL');
    await db.end();
  }
}

main().then(() => process.exit(0), (err) => { console.error(`\n\x1b[31m✘ ${err.stack}\x1b[0m`); process.exit(1); });
