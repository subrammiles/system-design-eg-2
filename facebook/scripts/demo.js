// End-to-end scenario against the running stack. Every step asserts.
//   node scripts/demo.js      (API :8330; PostgreSQL :5453 + Redis :6403 to seed a large graph / backdate posts)
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import Redis from 'ioredis';
import pg from 'pg';
import { issueToken } from '../src/shared/auth.js';

const API = process.env.API ?? 'http://localhost:8330';
const SECRET = process.env.AUTH_SECRET ?? 'dev-only-auth-secret';
const TAG = randomBytes(2).toString('hex');
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const step = (t) => console.log(`\n\x1b[1m▶ ${t}\x1b[0m`);
const info = (t) => console.log(`    ${t}`);
let checks = 0;
const check = (c, m) => { assert.ok(c, m); checks++; console.log(`  \x1b[32m✔\x1b[0m ${m}`); };
async function api(method, path, { token, body, raw } = {}) {
  const r = await fetch(`${API}${path}`, { method, headers: { 'content-type': 'application/json', ...(token && { authorization: `Bearer ${token}` }) }, body: body && JSON.stringify(body) });
  const json = await r.json().catch(() => null);
  if (raw) return { status: r.status, json };
  if (!r.ok) throw new Error(`${method} ${path} -> ${r.status} ${JSON.stringify(json)}`);
  return json;
}
async function waitFor(what, fn, ms = 20_000, every = 200) {
  const t0 = Date.now();
  for (;;) { const v = await fn(); if (v) return v; if (Date.now() - t0 > ms) throw new Error(`timed out: ${what}`); await sleep(every); }
}
const many = (n, fn) => Promise.all(Array.from({ length: n }, (_, i) => fn(i)));
const user = async (h, extra = {}) => ({ ...(await api('POST', '/users', { body: { handle: `${h}_${TAG}`, ...extra } })), h });
const fr = (a, b, action) => api('POST', `/friends/${b.user_id}`, { token: a.token, body: { action } });
const befriend = async (a, b) => { await fr(a, b, 'request'); await fr(b, a, 'accept'); };
const post = (who, body) => api('POST', '/posts', { token: who.token, body: { audience: 'FRIENDS', type: 'STATUS', ...body } });
const feed = (who, q = '') => api('GET', `/feed${q}`, { token: who.token });
const short = (h) => h?.split('_')[0];

async function main() {
  const db = new pg.Pool({ connectionString: process.env.PG ?? 'postgres://fb:fb@localhost:5453/facebook', max: 10 });
  const redis = new Redis(process.env.REDIS ?? 'redis://localhost:6403');
  const stats = async () => (await api('GET', '/admin/stats'));
  /** move a post back in time (database + the cache entries that hold its time) */
  async function backdate(postId, authorId, hours, viewers = []) {
    await db.query(`UPDATE objects SET created_at = now() - make_interval(hours => $2) WHERE id = $1`, [postId, hours]);
    await db.query(`UPDATE assocs SET time = now() - make_interval(hours => $3) WHERE id1 = $1 AND atype = 'AUTHORED' AND id2 = $2`, [authorId, postId, hours]);
    await redis.del(`obj:${postId}`, `al:${authorId}:AUTHORED`, ...viewers.map((v) => `feed:${v.user_id}`));
  }
  try {
    const alice = await user('alice', { city: 'Pune', phone: `+91 98${TAG}0001` });
    const [bob, carol, dan, eve, kate, p1, frank] = await Promise.all(['bob', 'carol', 'dan', 'eve', 'kate', 'p1', 'frank'].map((h) => user(h)));
    const p2 = await user('p2', { city: 'Pune' });
    const zed = await user('zed', { phone: `+91 99${TAG}0002` });

    // ================================================================ friendships + TAO
    step('Friendships: handshake state machine; ACCEPT writes BOTH directed FRIEND edges in one transaction');
    const r1 = await fr(alice, bob, 'request');
    const between = async (a, b) => (await db.query(`SELECT count(*)::int AS n FROM assocs WHERE atype = 'FRIEND' AND ((id1 = $1 AND id2 = $2) OR (id1 = $2 AND id2 = $1))`, [a.user_id, b.user_id])).rows[0].n;
    const e0 = await between(alice, bob);
    await fr(bob, alice, 'accept');
    check(r1.status === 'PENDING' && e0 === 0 && (await between(alice, bob)) === 2, 'PENDING: no edges; ACCEPTED: alice -FRIEND-> bob and bob -FRIEND-> alice (TAO inverse edge, same transaction)');
    await fr(carol, alice, 'request');
    const acc = await many(20, () => fr(alice, carol, 'accept'));
    check(acc.filter((a) => a.changed).length === 1 && (await between(alice, carol)) === 2, '20 concurrent accepts -> 1 transition, still exactly 2 edges');
    await befriend(alice, dan); await befriend(bob, carol); await befriend(bob, p1); await befriend(dan, p2); await befriend(bob, eve); await befriend(alice, kate);
    await api('GET', '/friends', { token: alice.token });
    const s0 = (await stats()).tao;
    await api('GET', '/friends', { token: alice.token });
    const s1 = (await stats()).tao;
    const newFriend = await user('newfriend');
    await befriend(newFriend, alice);
    const list = await api('GET', '/friends', { token: alice.token });
    const s2 = (await stats()).tao;
    check(Number(s1.assoc_hit ?? 0) > Number(s0.assoc_hit ?? 0) && list.some((f) => f.user_id === newFriend.user_id) && Number(s2.assoc_miss ?? 0) === Number(s1.assoc_miss ?? 0),
      "TAO cache: alice's friend list is a cache hit; a new friendship updates the cached list in place after COMMIT (write-through) - visible at once, no miss");

    // ================================================================ PYMK
    step('People You May Know: triadic closure weighted by closeness, + contacts and city');
    const bp = await post(bob, { text: 'bob news', audience: 'PUBLIC' });
    for (let i = 0; i < 5; i++) { await api('POST', `/posts/${bp.post_id}/comments`, { token: alice.token, body: { text: `nice ${i}` } }); }
    await api('POST', `/posts/${bp.post_id}/like`, { token: alice.token });
    await api('POST', '/contacts', { token: alice.token, body: { phones: [`+91 99${TAG}0002`, '+1 555 0000'] } });
    await fr(alice, frank, 'request'); await befriend(bob, frank);
    const pm = await api('GET', '/pymk', { token: alice.token });
    const order = pm.people.map((p) => short(p.handle));
    check(order.indexOf('p1') < order.indexOf('zed') && order.indexOf('zed') < order.indexOf('p2') && order.indexOf('p2') >= 0,
      `alice: ${pm.people.slice(0, 4).map((p) => `${short(p.handle)} (${p.reasons.join(', ') || '-'}; ${p.score})`).join('  ')}`);
    info('p1 and p2 both have 1 mutual friend, but p1 comes through bob (alice commented 5x) and p2 through dan (no interaction)');
    check(!order.includes('frank') && order.includes('eve'), "frank (pending request from alice) is excluded; eve (bob's friend) is suggested");

    // ================================================================ mutual friends + Bloom
    step('Mutual friends: Bloom-filter prefilter before the database join');
    const hub = `hub_${TAG}`; const POOL = 20000; const FRIENDS = 400; const CANDS = 1500; const PER = 15;
    let seed = 7; const rnd = () => (seed = (seed * 16807) % 2147483647) / 2147483647;
    const poolIds = Array.from({ length: POOL }, (_, i) => `pool${i}_${TAG}`);
    const cands = Array.from({ length: CANDS }, (_, i) => `cand${i}_${TAG}`);
    const hubFriends = new Set(); while (hubFriends.size < FRIENDS) hubFriends.add(poolIds[Math.floor(rnd() * POOL)]);
    const candFriends = new Map(cands.map((c) => { const s = new Set(); while (s.size < PER) s.add(poolIds[Math.floor(rnd() * POOL)]); return [c, s]; }));
    await db.query(`INSERT INTO objects (id, otype, data) SELECT id, 'USER', jsonb_build_object('handle', id) FROM unnest($1::text[]) id`, [[hub, ...cands, ...poolIds]]);
    const e1 = []; const e2 = [];
    for (const f of hubFriends) { e1.push(hub, f); e2.push(f, hub); }
    for (const [c, s] of candFriends) for (const f of s) { e1.push(c, f); e2.push(f, c); }
    const ids1 = []; const ids2 = [];
    for (let i = 0; i < e1.length; i += 2) { ids1.push(e1[i], e2[i]); ids2.push(e1[i + 1], e2[i + 1]); }
    await db.query(`INSERT INTO assocs (id1, atype, id2) SELECT a, 'FRIEND', b FROM unnest($1::text[], $2::text[]) t(a, b) ON CONFLICT DO NOTHING`, [ids1, ids2]);
    info(`seeded: hub with ${FRIENDS} friends; ${CANDS} people with ${PER} friends each, from a pool of ${POOL}`);
    const truth = new Map(cands.map((c) => [c, [...candFriends.get(c)].filter((f) => hubFriends.has(f)).length]));
    const t0 = Date.now();
    const mu = await api('POST', '/mutuals', { token: issueToken(hub, SECRET), body: { ids: cands } });
    const ms = Date.now() - t0;
    const zero = [...truth.values()].filter((n) => n === 0).length;
    check(cands.every((c) => mu.counts[c] === truth.get(c)), `mutual counts for ${CANDS} people match a brute-force intersection (${CANDS - zero} have mutual friends)`);
    check(mu.stats.skipped_by_bloom > 0.6 * CANDS && mu.stats.skipped_by_bloom + mu.stats.false_positive_joins === zero,
      `the ${mu.stats.bloom_bytes}-byte filter skipped ${mu.stats.skipped_by_bloom} of ${CANDS} joins; ${mu.stats.exact_joins} ran, ${mu.stats.false_positive_joins} of them false positives (${ms} ms total); never a wrong 0`);

    // ================================================================ feed
    step('News feed: pull candidates -> privacy -> EdgeRank (affinity x weight x decay x interactions)');
    const page = await api('POST', '/pages', { token: frank.token, body: { name: `Daily_${TAG}` } });
    await api('POST', `/pages/${page.page_id}/follow`, { token: alice.token });
    const bOld = await post(bob, { text: 'bob, 5 hours ago' });
    const dNew = await post(dan, { text: 'dan, just now' });
    const dPhoto = await post(dan, { text: 'dan photo, just now', type: 'PHOTO' });
    const dDay = await post(dan, { text: 'dan, yesterday' });
    const dPriv = await post(dan, { text: 'dan diary', audience: 'ONLY_ME' });
    const pg1 = await post(frank, { text: 'page post', page_id: page.page_id, type: 'LINK' });
    const cTalk = await post(carol, { text: 'carol: a post people discuss', audience: 'PUBLIC' });
    const cLiked = await post(carol, { text: 'carol: a post people only like', audience: 'PUBLIC' });
    const crowd = await many(20, (i) => user(`crowd${i}`));
    await many(8, (i) => api('POST', `/posts/${cTalk.post_id}/comments`, { token: crowd[i].token, body: { text: 'so true' } }));
    await many(20, (i) => api('POST', `/posts/${cLiked.post_id}/like`, { token: crowd[i].token }));
    await backdate(bOld.post_id, bob.user_id, 5);
    await backdate(dDay.post_id, dan.user_id, 26, [alice]);
    const f1 = await feed(alice);
    const at = (p) => f1.posts.findIndex((x) => x.post_id === p.post_id);
    info(`feed: ${f1.posts.slice(0, 8).map((p) => `${short(p.author)}:${p.type}(${p.score})`).join(' ')}`);
    check(f1.source.startsWith('rebuilt') && f1.examined >= 8, `no cached feed -> ${f1.source}: ${f1.examined} candidates from friends + followed pages, ${f1.stage1} kept by stage 1, ${f1.private_filtered} removed by privacy, ranked in ${f1.build_ms} ms`);
    check(at(bOld) < at(dNew), "affinity: bob's 5-hour-old post beats dan's brand-new one (alice interacts with bob, never with dan)");
    check(at(dPhoto) < at(dNew) && at(dNew) < at(dDay), 'weight + decay: dan\'s photo > dan\'s status > dan\'s status from yesterday');
    check(at(cTalk) < at(cLiked), "meaningful interactions: carol's post with 8 comments beats her post with 20 likes");
    check(at(dPriv) === -1 && at(pg1) >= 0, 'dan\'s ONLY_ME post is filtered out; the followed page\'s post was pulled in (no fan-out for pages)');
    const f2 = await feed(alice);
    check(f2.source === 'cache' && f2.posts[0].post_id === f1.posts[0].post_id, 'second open: served from the feed cache');

    // ================================================================ privacy + shares
    step('Privacy audiences and shares as pointers');
    const eFoF = await post(eve, { text: 'eve: friends of friends', audience: 'FRIENDS_OF_FRIENDS' });
    const eFr = await post(eve, { text: 'eve: friends only' });
    const see = async (who, p) => (await api('GET', `/posts/${p.post_id}`, { token: who.token, raw: true })).status;
    check(await see(alice, eFoF) === 200 && await see(alice, eFr) === 404 && await see(zed, eFoF) === 404 && await see(bob, eFr) === 200,
      'eve\'s FRIENDS_OF_FRIENDS post: alice (friend of her friend bob) sees it, zed doesn\'t; her FRIENDS post: only bob');
    const photo = await post(alice, { text: 'sunset', type: 'PHOTO', audience: 'PUBLIC' });
    const share = await api('POST', `/posts/${photo.post_id}/share`, { token: bob.token, body: { text: 'look at this', audience: 'PUBLIC' } });
    const reshare = await api('POST', `/posts/${share.post_id}/share`, { token: carol.token, body: { audience: 'PUBLIC' } });
    const sv = await api('GET', `/posts/${share.post_id}`, { token: carol.token });
    const orig = await api('GET', `/posts/${photo.post_id}`, { token: carol.token });
    check(sv.shared.text === 'sunset' && short(sv.shared.author) === 'alice' && reshare.parent_id === photo.post_id && orig.shares === 2,
      'bob\'s share stores only a pointer; carol\'s re-share points at the ORIGINAL; the original counts 2 shares');
    await api('DELETE', `/posts/${photo.post_id}`, { token: alice.token });
    const gone = await api('GET', `/posts/${share.post_id}`, { token: carol.token });
    check(gone.text === 'look at this' && gone.shared.unavailable, `alice deletes the photo -> bob's share still exists but shows "${gone.shared.text}"`);
    const dFr = await post(dan, { text: 'dan: friends only news' });
    const aShare = await api('POST', `/posts/${dFr.post_id}/share`, { token: alice.token, body: { audience: 'PUBLIC' } });
    const bView = await api('GET', `/posts/${aShare.post_id}`, { token: bob.token });
    const aView = await api('GET', `/posts/${aShare.post_id}`, { token: alice.token });
    check(bView.shared.unavailable && aView.shared.text === 'dan: friends only news', "alice publicly shares dan's FRIENDS post: bob (not dan's friend) sees the share but not dan's content - privacy is checked on the original at read time");

    // ================================================================ counters
    step('Viral post: sharded like counter');
    const viral = await post(kate, { text: 'viral', type: 'VIDEO', audience: 'PUBLIC' });
    const likers = await many(300, (i) => user(`liker${i}`));
    await many(300, (i) => api('POST', `/posts/${viral.post_id}/like`, { token: likers[i].token }));
    await api('POST', `/posts/${viral.post_id}/like`, { token: likers[0].token });
    const shards = (await db.query(`SELECT count(*)::int AS n, sum(n)::int AS total FROM assoc_counts WHERE id1 = $1 AND atype = 'LIKED_BY'`, [viral.post_id])).rows[0];
    const vv = await api('GET', `/posts/${viral.post_id}`, { token: alice.token });
    check(vv.likes === 300 && shards.total === 300 && shards.n >= 14, `300 concurrent likes (+1 repeat) = ${vv.likes}, spread over ${shards.n} counter rows`);

    // ================================================================ notifications
    step('Notifications: observer pattern + priority queue + digest');
    const op = await post(alice, { text: 'what should I read next?', audience: 'PUBLIC' });
    await api('POST', `/posts/${op.post_id}/comments`, { token: bob.token, body: { text: 'Dune' } });
    await api('POST', `/posts/${op.post_id}/comments`, { token: carol.token, body: { text: 'SICP' } });
    const nb = await waitFor('observer', async () => { const n = await api('GET', '/notifications', { token: bob.token }); return n.find((x) => x.text.includes('also commented')) && n; });
    const na = await api('GET', '/notifications', { token: alice.token });
    check(na.some((x) => x.text === `bob_${TAG} commented on your post` && x.priority === 'HIGH') && nb.find((x) => x.text.includes('also commented')).priority === 'MEDIUM',
      `the post's observers: alice (author) gets HIGH "carol commented on your post"; bob (who commented earlier) gets MEDIUM "${short(nb.find((x) => x.text.includes('also commented')).text)} also commented on alice's post"`);

    const star = await user('star');
    const fans = await many(120, (i) => user(`fan${i}`));
    await many(120, (i) => fr(fans[i], star, 'request'));
    await many(120, (i) => fr(star, fans[i], 'accept'));
    await waitFor('queue drained', async () => (await stats()).queue === 0 && (await api('GET', '/notifications', { token: star.token })).length >= 120, 30_000, 300);
    await sleep(300);
    const sp = await post(star, { text: 'new photo', type: 'PHOTO', audience: 'FRIENDS' });
    const mark = (await db.query('SELECT COALESCE(max(id), 0) AS m FROM notifications')).rows[0].m;
    await many(120, (i) => api('POST', `/posts/${sp.post_id}/like`, { token: fans[i].token }));
    const stranger = await user('stranger');
    const tReq = Date.now();
    await fr(stranger, star, 'request');
    const got = await waitFor('all delivered', async () => {
      const rows = (await db.query('SELECT kind, priority, queued_at, created_at FROM notifications WHERE user_id = $1 AND id > $2 ORDER BY id', [star.user_id, mark])).rows;
      return rows.length >= 121 && rows;
    }, 30_000, 300);
    const posReq = got.findIndex((r) => r.kind === 'FRIEND_REQUEST');
    const req = got[posReq];
    // likes that were ALREADY WAITING in the queue when the request arrived, yet were delivered after it
    const overtook = got.slice(posReq + 1).filter((r) => r.queued_at < req.queued_at).length;
    check(posReq >= 0 && overtook >= 40 && got.filter((r) => r.kind === 'LIKE').every((r) => r.priority === 'MEDIUM'),
      `120 friends like star's photo (MEDIUM, 10 ms push each), THEN a stranger sends a friend request (HIGH): it overtook ${overtook} likes already waiting in the queue and was delivered ${req.created_at - tReq} ms after sending`);

    const gina = await user('gina');
    const old = await post(gina, { text: 'graduation', type: 'PHOTO', audience: 'PUBLIC' });
    await backdate(old.post_id, gina.user_id, 3 * 365 * 24);
    await many(50, (i) => api('POST', `/posts/${old.post_id}/like`, { token: likers[i].token }));
    const dig = await waitFor('digest', async () => {
      const n = (await api('GET', '/notifications', { token: gina.token })).filter((x) => x.kind === 'LIKE');
      const total = n.reduce((s, x) => s + (x.text.includes(' and ') ? Number(x.text.split(' and ')[1].split(' ')[0]) + 1 : 1), 0);
      return total >= 50 && n;
    }, 20_000, 500);
    check(dig.length <= 2 && dig.every((d) => d.priority === 'LOW'), `50 strangers like gina's 3-year-old photo -> ${dig.length} LOW digest: "${dig[0].text.replace(/_\w+/g, '')}"`);

    // ================================================================ blocking
    step('Blocking');
    const kp = await post(kate, { text: 'kate public', audience: 'PUBLIC' });
    await fr(kate, alice, 'block');
    const k1 = await api('GET', `/posts/${kp.post_id}`, { token: alice.token, raw: true });
    const k2 = await api('POST', `/friends/${kate.user_id}`, { token: alice.token, body: { action: 'request' }, raw: true });
    check(k1.status === 404 && k2.status === 409 && (await between(alice, kate)) === 0, 'kate blocks alice: the friendship (both edges) is gone, alice can\'t see even kate\'s PUBLIC posts, and can\'t send a request');

    console.log(`\n\x1b[1;32mAll ${checks} checks passed.\x1b[0m`);
  } finally { redis.disconnect(); await db.end(); }
}
main().catch((e) => { console.error('\n\x1b[31m✘', e.message, '\x1b[0m'); process.exit(1); });
