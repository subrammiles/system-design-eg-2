// End-to-end scenario against the running stack. Every step asserts.
//   node scripts/demo.js      (API :8320; PostgreSQL :5452 to seed the large graph and verify rows)
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import pg from 'pg';
import WebSocket from 'ws';
import { issueToken } from '../src/shared/auth.js';

const API = process.env.API ?? 'http://localhost:8320';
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
const user = async (h, profile = {}) => ({ ...(await api('POST', '/users', { body: { handle: `${h}-${TAG}`, name: h, ...profile } })), h });
const act = (who, whom, action) => api('POST', `/connections/${whom.user_id}`, { token: who.token, body: { action } });
const connect = async (a, b) => { await act(a, b, 'request'); await act(b, a, 'accept'); };
const short = (h) => h?.split('-')[0];

/** A WebSocket client that records what it receives; acks only when told to. */
function socket(who, { autoAck = true } = {}) {
  const ws = new WebSocket(`${API.replace('http', 'ws')}/ws?token=${who.token}`);
  const got = [];
  ws.on('message', (d) => { const m = JSON.parse(d); m.t = Date.now(); got.push(m); if (autoAck && m.type === 'message') ws.send(JSON.stringify({ type: 'ack', conv_id: m.conv_id, seq: m.seq })); });
  const ready = new Promise((res) => ws.on('message', (d) => { if (JSON.parse(d).type === 'ready') res(); }));
  return { ws, got, ready, ack: (m) => ws.send(JSON.stringify({ type: 'ack', conv_id: m.conv_id, seq: m.seq })), close: () => new Promise((r) => { ws.on('close', r); ws.close(); }) };
}

async function main() {
  const db = new pg.Pool({ connectionString: process.env.PG ?? 'postgres://li:li@localhost:5452/linkedin', max: 10 });
  const sockets = [];
  try {
    const acme = { company: `Acme-${TAG}`, industry: 'Software' };
    const alice = await user('alice', { ...acme, school: `MIT-${TAG}`, headline: 'Backend Engineer', skills: ['python', 'kafka', 'sql'], years: 4, location: 'Pune' });
    const bob = await user('bob', { ...acme, headline: 'Engineering Manager' });
    const carol = await user('carol', { company: `Globex-${TAG}`, school: `MIT-${TAG}`, industry: 'Finance' });
    const dan = await user('dan', { company: `Initech-${TAG}` });
    const henry = await user('henry', { ...acme });
    const ivan = await user('ivan', {});
    const erin = await user('erin', { ...acme }); // new colleague, no connections yet
    const frank = await user('frank', {});
    const kate = await user('kate', { headline: 'Product Designer' });

    // ================================================================ state machine
    step('Connections: an ACID state machine (PENDING -> ACCEPTED / REJECTED, BLOCKED)');
    const bobWs = socket(bob); sockets.push(bobWs); await bobWs.ready;
    const t0 = Date.now();
    const r1 = await act(alice, bob, 'request');
    const own = await api('POST', `/connections/${bob.user_id}`, { token: alice.token, body: { action: 'accept' }, raw: true });
    const inv = await api('GET', '/invitations', { token: bob.token });
    check(r1.status === 'PENDING' && own.status === 409 && inv.some((i) => i.user_id === alice.user_id), 'alice -> bob is PENDING; bob sees the invitation; alice cannot accept her own request (409)');
    const live = await waitFor('ws notification', () => bobWs.got.find((m) => m.type === 'notification' && m.kind === 'CONNECTION_REQUESTED'));
    check(live.priority === 'high', `"${short(live.text)} wants to connect" pushed to bob's open socket ${live.t - t0} ms later (high priority: immediate)`);
    await act(bob, alice, 'accept');
    await waitFor('accept notification', async () => (await api('GET', '/notifications', { token: alice.token })).some((n) => n.kind === 'CONNECTION_ACCEPTED'));
    check((await api('GET', '/connections', { token: alice.token })).some((c) => c.user_id === bob.user_id), 'bob accepts: both are 1st-degree; alice is notified "bob accepted your invitation"');

    await act(carol, bob, 'request');
    const accepts = await Promise.all(Array.from({ length: 20 }, () => act(bob, carol, 'accept')));
    const rows = (await db.query('SELECT count(*)::int AS n FROM connections WHERE (user_lo, user_hi) IN (($1, $2), ($2, $1))', [bob.user_id, carol.user_id])).rows[0].n;
    check(accepts.filter((a) => a.changed).length === 1 && accepts.every((a) => a.status === 'ACCEPTED') && rows === 1,
      '20 simultaneous "accept" clicks: exactly 1 transition, 19 no-ops, 1 row (row lock + one row per unordered pair)');
    const [x1, x2] = await Promise.all([user('x1'), user('x2')]);
    const crossed = await Promise.all(Array.from({ length: 10 }, (_, i) => (i % 2 ? act(x1, x2, 'request') : act(x2, x1, 'request'))));
    const xr = (await db.query('SELECT status FROM connections WHERE user_lo = LEAST($1, $2) AND user_hi = GREATEST($1, $2)', [x1.user_id, x2.user_id])).rows;
    check(xr.length === 1 && xr[0].status === 'ACCEPTED' && crossed.filter((c) => c.changed).length === 2,
      'x1 and x2 send each other requests at the same moment (10 concurrent calls): one PENDING row, then the crossing request accepts it - never two connections');
    await connect(bob, frank);
    await act(frank, alice, 'block');
    const blocked = await api('POST', `/connections/${frank.user_id}`, { token: alice.token, body: { action: 'request' }, raw: true });
    check(blocked.status === 409 && blocked.json.code === 'BLOCKED', 'frank blocks alice: her request is refused (409 BLOCKED)');

    // ================================================================ PYMK
    step('People You May Know: BFS depth 2 + triadic closure, ranked by mutuals / company / school');
    await connect(alice, dan);
    await connect(dan, carol);
    await connect(bob, henry);
    await connect(dan, ivan);
    const pymk = await waitFor('pymk recomputed', async () => {
      const p = await api('GET', '/pymk', { token: alice.token });
      return p.source === 'pymk worker' && p.people.some((x) => x.user_id === ivan.user_id) && p.people.some((x) => x.user_id === henry.user_id) && p;
    });
    const order = pymk.people.map((p) => short(p.handle));
    const c = pymk.people.find((p) => p.user_id === carol.user_id);
    check(order.slice(0, 4).join() === 'henry,carol,erin,ivan',
      `alice's suggestions: ${pymk.people.slice(0, 4).map((p) => `${short(p.handle)} (${p.reasons.join(', ')})`).join('; ')}`);
    check(c.mutuals === 2 && c.via.map(short).sort().join() === 'bob,dan', 'carol closes 2 open triangles (alice-bob-carol, alice-dan-carol): 2 mutual connections');
    check(!pymk.people.some((p) => p.user_id === frank.user_id), "frank (bob's connection) is 2nd degree but blocked alice: never suggested");
    await connect(alice, henry);
    const after = await waitFor('pymk after connect', async () => { const p = await api('GET', '/pymk', { token: alice.token }); return !p.people.some((x) => x.user_id === henry.user_id) && p; });
    check(!after.people.some((p) => p.user_id === henry.user_id), 'alice connects with henry -> the worker recomputes; henry leaves her suggestions');

    // ================================================================ degrees
    step('Degrees on a 3,000-member graph: adjacency, cached 2nd degree, bi-directional BFS');
    const N = 3000; const AVG = 10;
    let seed = 42; const rnd = () => (seed = (seed * 16807) % 2147483647) / 2147483647;
    const gids = Array.from({ length: N }, (_, i) => `g${i}_${TAG}`);
    await db.query(`INSERT INTO users (user_id, handle, name) SELECT u, 'm' || i || '-' || $2, 'member ' || i FROM unnest($1::text[]) WITH ORDINALITY AS t(u, i)`, [gids, TAG]);
    const adj = new Map(gids.map((g) => [g, new Set()]));
    const edges = [];
    while (edges.length < (N * AVG) / 2) {
      const a = gids[Math.floor(rnd() * N)]; const b = gids[Math.floor(rnd() * N)];
      if (a === b || adj.get(a).has(b)) continue;
      adj.get(a).add(b); adj.get(b).add(a); edges.push(a < b ? [a, b] : [b, a]);
    }
    await db.query(`INSERT INTO connections (user_lo, user_hi, status, requester) SELECT lo, hi, 'ACCEPTED', lo FROM unnest($1::text[], $2::text[]) AS t(lo, hi)`, [edges.map((e) => e[0]), edges.map((e) => e[1])]);
    info(`seeded ${N} members, ${edges.length} connections (avg ${AVG}) straight into PostgreSQL; Redis knows none of them yet`);
    const src = gids[0];
    const dist = new Map([[src, 0]]); let fr = [src];
    while (fr.length) { const nx = []; for (const u of fr) for (const v of adj.get(u)) if (!dist.has(v)) { dist.set(v, dist.get(u) + 1); nx.push(v); } fr = nx; }
    const byDist = (d) => gids.filter((g) => dist.get(g) === d);
    const tok = issueToken(src, SECRET);
    const deg = (t, q = '') => api('GET', `/degree/${t}${q}`, { token: tok });
    const d1 = await deg(byDist(1)[0]);
    const d2a = await deg(byDist(2)[0]); const d2b = await deg(byDist(2)[1]);
    check(d1.degree === 1 && d1.via === 'adjacency list' && d2a.degree === 2 && d2a.via.includes('computed') && d2b.via.includes('cache hit') && d2b.path.length === 3,
      `1st via the adjacency list; 2nd via the 2nd-degree set (first query computes ${byDist(2).length} members and caches them, the next is a cache hit: ${d2b.ms} ms)`);
    const third = byDist(3).slice(0, 5);
    const d3 = await Promise.all(third.map((t) => deg(t, '?compare=1')));
    const bi = d3.reduce((x, d) => x + d.lists_fetched, 0); const uni = d3.reduce((x, d) => x + d.unidirectional_lists_fetched, 0);
    check(d3.every((d) => d.degree === 3 && d.path.length === 4 && d.via === 'bi-directional BFS'),
      `3rd degree (e.g. ${d3[0].path.join(' -> ')}) found by bi-directional BFS`);
    check(bi * 3 < uni, `bi-directional BFS fetched ${bi} adjacency lists for 5 lookups vs ${uni} for one-sided BFS (${(uni / bi).toFixed(1)}x fewer)`);
    const far = gids.find((g) => !dist.has(g) || dist.get(g) > 3);
    const sample = [...byDist(1).slice(0, 3), ...byDist(2).slice(5, 15), ...byDist(3).slice(5, 20), ...(far ? [far] : [])];
    const all = await Promise.all(sample.map((t) => deg(t)));
    check(all.every((d, i) => (d.degree ?? 99) === Math.min(dist.get(sample[i]) ?? 99, 99) || (d.degree === null && (dist.get(sample[i]) ?? 99) > 3)),
      `${sample.length} random lookups agree with a full BFS computed locally${far ? ` (incl. one ${dist.has(far) ? `${dist.get(far)} hops` : 'unreachable'} -> "${all.at(-1).label}")` : ''}`);
    const newConn = byDist(3)[0];
    const viaApi = await api('POST', `/connections/${newConn}`, { token: issueToken(byDist(1)[1], SECRET), body: { action: 'request' } });
    await api('POST', `/connections/${byDist(1)[1]}`, { token: issueToken(newConn, SECRET), body: { action: 'accept' } });
    const moved = await deg(newConn);
    check(viaApi.status === 'PENDING' && moved.degree === 2 && moved.via.includes('computed'), `a 3rd-degree member connects with one of g0's connections -> cached 2nd-degree sets are invalidated; now ${moved.label} (recomputed)`);

    // ================================================================ feed
    step('Feed: pulled at read time, ranked by relevance (who > when)');
    const pb = await api('POST', '/posts', { token: bob.token, body: { text: 'Acme is hiring backend engineers' } });
    await sleep(50);
    await api('POST', '/posts', { token: dan.token, body: { text: 'Lunch thoughts' } });
    const pk = await api('POST', '/posts', { token: kate.token, body: { text: '10 lessons from shipping a design system' } });
    const fans = await Promise.all(Array.from({ length: 25 }, (_, i) => user(`fan${i}`)));
    await Promise.all(fans.map((f) => api('POST', `/posts/${pk.post_id}/react`, { token: f.token })));
    await api('POST', `/posts/${pk.post_id}/react`, { token: dan.token });
    const f1 = await api('GET', '/feed?refresh=1', { token: alice.token });
    const kp = f1.posts.find((p) => p.post_id === String(pk.post_id));
    check(f1.posts[0].post_id === String(pb.post_id) && f1.posts[0].why.includes(`works at ${acme.company}`),
      `bob's post ranks first: same company + 1st degree + ${f1.posts[0].mutuals} mutual connection(s) beat dan's newer one`);
    check(kp && kp.why.includes(`${dan.h}-${TAG} likes this`) && kp.degree !== '1st',
      `kate is not alice's connection, but her viral post (26 reactions) is pulled in because "${short(kp.why[0])} likes this" (${kp.degree})`);
    const pd2 = await api('POST', '/posts', { token: dan.token, body: { text: 'Fresh news' } });
    const f2 = await api('GET', '/feed', { token: alice.token });
    const f3 = await api('GET', '/feed?refresh=1', { token: alice.token });
    check(f2.cached && !f2.posts.some((p) => p.post_id === String(pd2.post_id)) && !f3.cached && f3.posts.some((p) => p.post_id === String(pd2.post_id)),
      'the ranked feed is cached for 60 s (pull is expensive); a refresh rebuilds it and picks up dan\'s new post');
    info(`feed: ${f3.posts.slice(0, 4).map((p) => `${short(p.handle)}(${p.degree}, ${p.score})`).join('  ')}`);

    // ================================================================ search
    step('Search: Elasticsearch text match, re-ranked by connection degree');
    const [near, far2] = [await user('near', { headline: `Distributed Systems Engineer ${TAG}` }), await user('far', { headline: `Distributed Systems Engineer ${TAG}` })];
    await connect(bob, near);
    const people = await waitFor('indexed', async () => { const r = await api('GET', `/search?type=people&q=${encodeURIComponent(`distributed systems ${TAG}`)}`, { token: alice.token }); return r.some((p) => p.user_id === near.user_id) && r.some((p) => p.user_id === far2.user_id) && r; });
    const [n, f] = [people.find((p) => p.user_id === near.user_id), people.find((p) => p.user_id === far2.user_id)];
    check(n.text_score === f.text_score && people.indexOf(n) < people.indexOf(f) && n.degree === '2nd',
      `same headline, same text score (${n.text_score}); "near" (2nd degree via bob) ranks above "far" (${f.degree})`);

    // ================================================================ jobs
    step('Jobs: search, recommendations (retrieve -> rank), job-alert digest');
    const co = await api('POST', '/companies', { token: bob.token, body: { name: `Acme-${TAG}`, industry: 'Software' } });
    const job = (title, skills, extra = {}) => api('POST', '/jobs', { token: bob.token, body: { company_id: co.company_id, title, skills, location: 'Pune', min_years: 2, ...extra } });
    const jBackend = await job('Backend Engineer (Python)', ['python', 'kafka', 'sql']);
    const jStaff = await job('Staff Backend Engineer', ['python', 'kafka'], { min_years: 10 });
    const jData = await job('Data Engineer', ['sql', 'spark'], { remote: true, location: null });
    const jJava = await job('Java Developer', ['java', 'spring']);
    const mineJobs = new Set([jBackend, jStaff, jData, jJava].map((j) => j.job_id));
    const typo = await waitFor('jobs indexed', async () => { const r = await api('GET', `/search?type=jobs&q=${encodeURIComponent(`pythn backnd Acme-${TAG}`)}`, { token: alice.token }); return r.some((j) => j.job_id === jBackend.job_id) && r; });
    check(typo.some((j) => j.job_id === jBackend.job_id), 'typo search "pythn backnd" finds "Backend Engineer (Python)" (fuzzy match)');
    const rec = (await api('GET', '/jobs/recommended', { token: alice.token })).jobs.filter((j) => mineJobs.has(j.job_id));
    const pos = (j) => rec.findIndex((x) => x.job_id === j.job_id);
    check(pos(jBackend) === 0 && pos(jStaff) > 0 && (pos(jJava) === -1 || pos(jJava) > pos(jStaff)),
      `recommended for alice (python, kafka, sql; 4 yrs): ${rec.map((j) => `${j.title} ${j.score}`).join(' > ')} - Staff needs 10 yrs, Java matches none of her skills`);
    await api('POST', `/jobs/${jBackend.job_id}/apply`, { token: alice.token });
    const rec2 = (await api('GET', '/jobs/recommended', { token: alice.token })).jobs.filter((j) => mineJobs.has(j.job_id));
    check(!rec2.some((j) => j.job_id === jBackend.job_id), 'after applying, that job leaves her recommendations');
    const digests = await waitFor('job digest', async () => {
      const ns = (await api('GET', '/notifications', { token: alice.token })).filter((x) => x.kind === 'JOB_MATCH');
      const n2 = ns.reduce((s, x) => s + (x.text.startsWith('New job') ? 1 : Number(x.text.split(' ')[0])), 0);
      return n2 >= 2 && ns;
    }, 20_000, 500);
    check(digests.length <= 2 && digests.every((d) => d.priority === 'low'), `2 matching jobs -> ${digests.length} low-priority digest${digests.length > 1 ? 's' : ''}: "${digests[0].text}"`);

    // ================================================================ messaging
    step('Messaging: 1st-degree only, ordered, at-least-once delivery over WebSocket');
    const no = await api('POST', '/conversations', { token: alice.token, body: { members: [kate.user_id] }, raw: true });
    check(no.status === 403 && no.json.code === 'NOT_CONNECTED', 'alice -> kate (not connected): 403 - that would be InMail');
    const conv = await api('POST', '/conversations', { token: alice.token, body: { members: [bob.user_id] } });
    const again = await api('POST', '/conversations', { token: bob.token, body: { members: [alice.user_id] } });
    const send = (who, text, cid = randomBytes(4).toString('hex'), cv = conv) => api('POST', `/conversations/${cv.conv_id}/messages`, { token: who.token, body: { text, client_msg_id: cid } });
    const s0 = Date.now();
    const m1 = await send(alice, 'hi bob', 'c-1');
    const g1 = await waitFor('live msg', () => bobWs.got.find((m) => m.type === 'message' && m.seq === m1.seq && m.conv_id === conv.conv_id));
    const dupe = await send(alice, 'hi bob', 'c-1');
    await sleep(300);
    check(again.conv_id === conv.conv_id && g1.t - s0 < 1000 && dupe.duplicate && dupe.seq === m1.seq && bobWs.got.filter((m) => m.conv_id === conv.conv_id).length === 1,
      `one DIRECT conversation per pair; delivered live in ${g1.t - s0} ms; a retried send (same client_msg_id) is not delivered twice`);
    await bobWs.close();
    const flaky = socket(bob, { autoAck: false }); await flaky.ready;
    const m2 = await send(alice, 'are you there?');
    await waitFor('m2 live', () => flaky.got.find((m) => m.seq === m2.seq && m.conv_id === conv.conv_id));
    await flaky.close(); // the app died before acknowledging m2
    await sleep(100);
    const m3 = await send(alice, 'call me when you can');
    await waitFor('offline notification', async () => (await api('GET', '/notifications', { token: bob.token })).some((x) => x.kind === 'MESSAGE'));
    const back = socket(bob); await back.ready;
    const replay = back.got.filter((m) => m.replay && m.conv_id === conv.conv_id).map((m) => m.seq);
    await sleep(300); await back.close();
    const back2 = socket(bob); await back2.ready;
    const replay2 = back2.got.filter((m) => m.replay && m.conv_id === conv.conv_id).length;
    sockets.push(back2);
    check(replay.join() === `${m2.seq},${m3.seq}` && replay2 === 0,
      'bob got #2 but crashed before acking; #3 arrived while offline (-> "alice sent you a message" notification). Reconnect replays #2 and #3; once acked, the next reconnect replays nothing');
    const grp = await api('POST', '/conversations', { token: alice.token, body: { members: [bob.user_id, dan.user_id], title: 'launch' } });
    await Promise.all([alice, bob, dan].flatMap((w) => Array.from({ length: 10 }, (_, i) => send(w, `${w.h} ${i}`, undefined, grp))));
    const hist = await api('GET', `/conversations/${grp.conv_id}/messages`, { token: dan.token });
    check(hist.length === 30 && hist.every((m, i) => Number(m.seq) === i + 1), 'group chat: 30 messages sent concurrently by 3 members -> one total order, seq 1..30 with no gaps');

    console.log(`\n\x1b[1;32mAll ${checks} checks passed.\x1b[0m`);
  } finally {
    for (const s of sockets) s.ws.terminate();
    await db.end();
  }
}
main().catch((e) => { console.error('\n\x1b[31m✘', e.message, '\x1b[0m'); process.exit(1); });
