// End-to-end scenario against the running stack. Every step asserts.
//   node scripts/demo.js      (API :8310, CDN :8311; Redis :6401 for verification)
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { crc32, deflateSync } from 'node:zlib';
import Redis from 'ioredis';
import { blurhashAverage, blurhashEncode } from '../src/shared/rules.js';

const API = process.env.API ?? 'http://localhost:8310';
const TAG = randomBytes(2).toString('hex');
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const step = (t) => console.log(`\n\x1b[1m▶ ${t}\x1b[0m`);
const info = (t) => console.log(`    ${t}`);
let checks = 0;
const check = (c, m) => { assert.ok(c, m); checks++; console.log(`  \x1b[32m✔\x1b[0m ${m}`); };
async function api(method, path, { token, body, bytes, type, raw } = {}) {
  const r = await fetch(`${API}${path}`, {
    method,
    headers: { 'content-type': type ?? 'application/json', ...(token && { authorization: `Bearer ${token}` }) },
    body: bytes ?? (body && JSON.stringify(body)),
  });
  const json = await r.json().catch(() => null);
  if (raw) return { status: r.status, json };
  if (!r.ok) throw new Error(`${method} ${path} -> ${r.status} ${JSON.stringify(json)}`);
  return json;
}
async function waitFor(what, fn, ms = 20_000, every = 200) {
  const t0 = Date.now();
  for (;;) { const v = await fn(); if (v) return v; if (Date.now() - t0 > ms) throw new Error(`timed out: ${what}`); await sleep(every); }
}
const pool = (n, fn) => Promise.all(Array.from({ length: n }, (_, i) => fn(i)));

// ---- test images: a hand-rolled PNG encoder (RGB, no filter) so the demo needs no image library
function png(w, h, pixel) {
  const raw = Buffer.alloc((w * 3 + 1) * h);
  const rgb = Buffer.alloc(w * h * 3);
  for (let y = 0; y < h; y++) for (let x = 0; x < w; x++) {
    const [r, g, b] = pixel(x, y);
    raw.set([r, g, b], y * (w * 3 + 1) + 1 + x * 3);
    rgb.set([r, g, b], (y * w + x) * 3);
  }
  const chunk = (t, d) => { const len = Buffer.alloc(4); len.writeUInt32BE(d.length); const td = Buffer.concat([Buffer.from(t), d]); const c = Buffer.alloc(4); c.writeUInt32BE(crc32(td)); return Buffer.concat([len, td, c]); };
  const ihdr = Buffer.alloc(13); ihdr.writeUInt32BE(w, 0); ihdr.writeUInt32BE(h, 4); ihdr.set([8, 2, 0, 0, 0], 8);
  return { bytes: Buffer.concat([Buffer.from([137, 80, 78, 71, 13, 10, 26, 10]), chunk('IHDR', ihdr), chunk('IDAT', deflateSync(raw)), chunk('IEND', Buffer.alloc(0))]), rgb };
}
function jpegSize(buf) { // walk JPEG markers to the SOF frame header
  for (let i = 2; i < buf.length;) {
    const m = buf[i + 1]; const len = buf.readUInt16BE(i + 2);
    if (m >= 0xc0 && m <= 0xc3) return { height: buf.readUInt16BE(i + 5), width: buf.readUInt16BE(i + 7) };
    i += 2 + len;
  }
  return null;
}
const solid = (r, g, b) => png(48, 36, () => [r, g, b]).bytes;

const user = (h) => api('POST', '/users', { body: { handle: `${h}_${TAG}` } });
const follow = (who, whom) => api('POST', `/users/${whom.user_id}/follow`, { token: who.token });
const ready = (mid) => waitFor(`media ${mid} ready`, async () => { const m = await api('GET', `/media/${mid}`); assert.notEqual(m.status, 'FAILED', 'media processing failed'); return m.status === 'READY' && m; });
async function upload(who, bytes, type = 'image/png') { const { media_id: mid } = await api('POST', '/media', { token: who.token, bytes, type }); return ready(mid); }
async function post(who, bytes = solid(120, 120, 120), caption = '') {
  const m = await upload(who, bytes);
  return api('POST', '/posts', { token: who.token, body: { media_id: m.media_id, caption } });
}
const feed = (who, cursor) => api('GET', `/feed${cursor ? `?cursor=${cursor}` : ''}`, { token: who.token });

async function main() {
  const redis = new Redis(process.env.REDIS ?? 'redis://localhost:6401');
  try {
    // ================================================================ upload pipeline
    step('Upload: original -> object storage -> async processing -> 3 sizes + BlurHash -> CDN');
    const [alice, bob, cat, dan] = await Promise.all(['alice', 'bob', 'cat', 'dan'].map(user));
    const big = png(2400, 1600, (x, y) => (y > 1100 && y < 1300 ? [250, 250, 250] : [200 + Math.round(40 * x / 2400), 80, 40]));
    const { media_id: mid, status } = await api('POST', '/media', { token: alice.token, bytes: big.bytes, type: 'image/png' });
    const early = await api('POST', '/posts', { token: alice.token, body: { media_id: mid }, raw: true });
    check(status === 'PROCESSING' && early.status === 409, `upload answered 202 PROCESSING at once (${(big.bytes.length / 1024).toFixed(0)} KB original); posting before processing finishes -> 409 ${early.json.code}`);
    const t0 = Date.now();
    const m = await ready(mid);
    const sizes = {}; let h1;
    for (const [k, url] of Object.entries(m.urls)) {
      const r = await fetch(url);
      if (k === 'medium') h1 = r.headers.get('x-cache-status');
      sizes[k] = jpegSize(Buffer.from(await r.arrayBuffer()));
    }
    check(sizes.thumb.width === 150 && sizes.medium.width === 640 && sizes.full.width === 1080 && sizes.full.height === 720,
      `READY after ~${Date.now() - t0} ms: thumb ${sizes.thumb.width}x${sizes.thumb.height}, medium ${sizes.medium.width}x${sizes.medium.height}, full ${sizes.full.width}x${sizes.full.height} (aspect kept)`);
    const mine = blurhashAverage(blurhashEncode(png(48, 32, (x, y) => (y > 22 && y < 26 ? [250, 250, 250] : [200 + Math.round(40 * x / 48), 80, 40])).rgb, 48, 32));
    const theirs = blurhashAverage(m.blurhash);
    check(m.blurhash.length === 28 && theirs.every((v, i) => Math.abs(v - mine[i]) <= 10),
      `BlurHash "${m.blurhash}" (28 chars, travels inside the feed JSON) decodes to average colour rgb(${theirs}) - the photo's is rgb(${mine})`);
    const h2 = (await fetch(m.urls.medium)).headers.get('x-cache-status');
    const cc = (await fetch(m.urls.medium)).headers.get('cache-control');
    check(h1 === 'MISS' && h2 === 'HIT' && cc.includes('immutable'), `CDN: ${h1} then ${h2}; variants are immutable keys (cache-control: ${cc})`);

    step('Reels: a video upload is transcoded to 720p + 360p with a poster frame');
    const mp4 = execFileSync('ffmpeg', ['-hide_banner', '-loglevel', 'error', '-f', 'lavfi', '-i', 'testsrc2=size=1280x720:rate=25', '-f', 'lavfi', '-i', 'sine=frequency=440',
      '-t', '2', '-c:v', 'libx264', '-preset', 'ultrafast', '-pix_fmt', 'yuv420p', '-c:a', 'aac', '-movflags', 'frag_keyframe+empty_moov', '-f', 'mp4', 'pipe:1'], { maxBuffer: 64 << 20 });
    const reelMedia = await upload(alice, mp4, 'video/mp4');
    const poster = jpegSize(Buffer.from(await (await fetch(reelMedia.urls.thumb)).arrayBuffer()));
    const v360 = (await fetch(reelMedia.urls['360p'])).headers.get('content-type');
    const reel = await api('POST', '/posts', { token: alice.token, body: { media_id: reelMedia.media_id, caption: 'my first reel' } });
    check(reel.kind === 'REEL' && Object.keys(reelMedia.urls).sort().join() === '360p,720p,thumb' && poster.width === 640 && v360 === 'video/mp4' && reelMedia.blurhash,
      `reel ${reelMedia.width}x${reelMedia.height}: 720p + 360p MP4s, a ${poster.width}x${poster.height} poster and a BlurHash`);

    // ================================================================ fan-out
    step('Feed: push for normal accounts, pull for celebrities');
    for (const u of [bob, cat, dan]) await follow(u, alice);
    const s0 = await redis.hgetall('stats:fanout');
    const p1 = await post(alice, solid(30, 160, 90), 'sunset');
    await waitFor('pushed', async () => (await feed(bob)).posts.some((p) => p.post_id === p1.post_id));
    const s1 = await redis.hgetall('stats:fanout');
    check(Number(s1.pushed_writes) - Number(s0.pushed_writes ?? 0) === 4, "alice's post was pushed into 4 precomputed feeds (3 followers + her own)");
    const star = await user('star');
    const fans = await pool(30, (i) => user(`fan${i}`));
    for (const f of fans) await follow(f, star);
    await follow(bob, star);
    const pullsBefore = Number((await redis.hgetall('stats:fanout')).pull ?? 0);
    const sp = await post(star, solid(240, 200, 0), 'big news');
    await waitFor('pull counted', async () => Number((await redis.hget('stats:fanout', 'pull')) ?? 0) > pullsBefore);
    const bf = await feed(bob);
    check(bf.posts.some((p) => p.post_id === sp.post_id) && bf.pulled_from_celebrities === 1 && !(await redis.zscore(`tl:${bob.user_id}`, sp.post_id)),
      'star (31 followers, threshold 30): 0 feed writes; bob still sees the post - pulled at read time');

    // ================================================================ ranking + viewport
    step('Ranked feed + viewport-aware loading');
    const eve = await user('eve'); const [fr, st] = await Promise.all([user('friend'), user('stranger')]);
    await follow(eve, fr); await follow(eve, st);
    const fp = await post(fr, solid(10, 10, 200), 'old but from a close friend');
    await api('POST', `/posts/${fp.post_id}/comments`, { token: eve.token, body: { text: 'love this' } });
    await api('POST', `/posts/${fp.post_id}/like`, { token: eve.token });
    const many = [];
    for (let i = 0; i < 11; i++) many.push(await post(st, solid(20 * i, 100, 100), `stranger ${i}`));
    const ef = await waitFor('eve feed complete', async () => { const f = await feed(eve); return f.candidates === 12 && f; });
    check(ef.posts[0].post_id === fp.post_id, `the friend's older post ranks first (eve commented + liked -> relationship signal), above ${many.length} newer posts from an account she never engages with`);
    const loads = ef.posts.map((p) => p.load);
    const placeholder = ef.posts.find((p) => p.load === 'placeholder');
    check(ef.posts.length === 10 && loads.filter((l) => l === 'full').length === 5 && loads.filter((l) => l === 'prefetch').length === 3
      && placeholder.media.urls === null && placeholder.media.blurhash && ef.posts.find((p) => p.load === 'prefetch').media.urls.thumb && !ef.posts.find((p) => p.load === 'prefetch').media.urls.full,
    `page of 10: ${loads.join(' ')} -> 5 load full images, 3 prefetch only thumbnails, 2 get only a BlurHash`);
    const page2 = await feed(eve, ef.next_cursor);
    const seen = new Set([...ef.posts, ...page2.posts].map((p) => p.post_id));
    check(seen.size === 12 && page2.next_cursor === null, 'cursor page 2 returns the remaining 2; no duplicates');

    // ================================================================ likes
    step('Viral post: likes on a sharded counter');
    const likers = await pool(200, (i) => user(`liker${i}`));
    await pool(200, (i) => api('POST', `/posts/${p1.post_id}/like`, { token: likers[i].token }));
    await api('POST', `/posts/${p1.post_id}/like`, { token: likers[0].token }); // double tap: idempotent
    const shards = (await redis.mget(...Array.from({ length: 16 }, (_, s) => `likes:${p1.post_id}:${s}`))).filter(Boolean).length;
    const pv = await api('GET', `/posts/${p1.post_id}`);
    check(pv.likes === 200 && shards >= 12, `200 concurrent likes (+1 repeat) counted exactly: ${pv.likes}, spread over ${shards}/16 counter keys`);

    // ================================================================ mutuals
    step('Interest graph: directed follows and mutuals');
    const prof = await api('GET', `/users/alice_${TAG}`, { token: eve.token });
    await follow(eve, bob); await follow(eve, cat);
    const prof2 = await api('GET', `/users/alice_${TAG}`, { token: eve.token });
    check(prof.mutuals === 0 && prof2.mutuals === 2 && prof2.followed_by.length === 2 && !prof2.you_follow,
      `eve's view of alice: "Followed by ${prof2.followed_by.join(', ')}" (people eve follows who follow alice); eve herself doesn't follow her`);

    // ================================================================ stories
    step('Stories: ranked tray, then gone after the TTL (12 s in the demo, 24 h in prod)');
    const sv = await user('viewer'); const [sa, sb, sc] = await Promise.all([user('acq'), user('fav'), user('bff')]);
    for (const u of [sa, sb, sc]) await follow(sv, u);
    await api('POST', `/close-friends/${sc.user_id}`, { token: sv.token });
    const sbp = await post(sb, solid(1, 2, 3));
    for (let i = 0; i < 3; i++) await api('POST', `/posts/${sbp.post_id}/comments`, { token: sv.token, body: { text: `nice ${i}` } });
    for (const u of [sc, sb, sa]) await api('POST', '/stories', { token: u.token, body: { media_id: (await upload(u, solid(90, 90, 200))).media_id } });
    const tray = await api('GET', '/stories/tray', { token: sv.token });
    check(tray.map((t) => t.handle.split('_')[0]).join() === 'bff,fav,acq' && tray[0].close_friend,
      `tray: ${tray.map((t) => t.handle.split('_')[0]).join(' > ')} (close friend first, then the one viewer interacts with; acq posted most recently)`);
    await api('GET', `/stories/${sa.user_id}`, { token: sv.token });
    const tray2 = await api('GET', '/stories/tray', { token: sv.token });
    check(tray2.find((t) => t.handle.startsWith('acq')).seen, "after watching acq's story the ring is marked seen");
    await sleep(13_000);
    const gone = await api('GET', `/stories/${sa.user_id}`, { token: sv.token, raw: true });
    check((await api('GET', '/stories/tray', { token: sv.token })).length === 0 && gone.status === 404, 'after the TTL the stories expired by themselves (key TTL + score = expiry)');

    // ================================================================ recommendations
    step('Suggested accounts + Explore: offline matrix factorization, served from Redis');
    const gyms = await pool(4, (i) => user(`gym${i}`)); const chefs = await pool(4, (i) => user(`chef${i}`));
    const fit = await pool(6, (i) => user(`fit${i}`)); const foodies = await pool(6, (i) => user(`foodie${i}`));
    const gymPosts = [];
    for (const g of gyms) gymPosts.push(await post(g, solid(200, 30, 30), 'leg day'));
    for (const c of chefs) await post(c, solid(30, 200, 30), 'pasta');
    for (const [fans2, accts] of [[fit, gyms], [foodies, chefs]]) {
      for (const [i, f] of fans2.entries()) for (const [j, a] of accts.entries()) if ((i + j) % 4 !== 3) await follow(f, a);
    }
    for (const f of fit) await api('POST', `/posts/${gymPosts[3].post_id}/like`, { token: f.token });
    const newbie = await user('newbie');
    await follow(newbie, gyms[0]); await follow(newbie, gyms[1]);
    const before = await redis.get('recs:computed_at');
    await api('POST', '/admin/recs/run');
    await waitFor('recs computed', async () => (await redis.get('recs:computed_at')) !== before, 60_000, 500);
    const sugg = (await api('GET', '/suggested', { token: newbie.token })).accounts.map((a) => a.handle);
    const rank = (h) => { const i = sugg.indexOf(h); return i < 0 ? Infinity : i; };
    const bestChef = Math.min(...chefs.map((c) => rank(`chef${chefs.indexOf(c)}_${TAG}`)));
    check(rank(`gym2_${TAG}`) < bestChef && rank(`gym3_${TAG}`) < bestChef,
      `newbie follows gym0, gym1 -> suggested gym2 (#${rank(`gym2_${TAG}`) + 1}) and gym3 (#${rank(`gym3_${TAG}`) + 1}), ahead of every chef (people with similar follows like them)`);
    const ex = await api('GET', '/explore', { token: newbie.token });
    check(ex.posts.length > 0 && ex.posts.some((p) => p.post_id === gymPosts[3].post_id || p.post_id === gymPosts[2].post_id),
      `Explore for newbie: ${ex.posts.length} posts from suggested accounts, most-liked first (no ML on the request path)`);
    info(`top suggestions: ${sugg.slice(0, 5).join(', ')}`);

    console.log(`\n\x1b[1;32mAll ${checks} checks passed.\x1b[0m`);
  } finally { redis.disconnect(); }
}
main().catch((e) => { console.error('\n\x1b[31m✘', e.message, '\x1b[0m'); process.exit(1); });
