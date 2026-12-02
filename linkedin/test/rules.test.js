import assert from 'node:assert/strict';
import { test } from 'node:test';
import { bfs, bidirectionalBfs, feedScore, jobScore, pair, pymk, transition } from '../src/shared/rules.js';

test('connection state machine', () => {
  assert.deepEqual(pair('b', 'a'), ['a', 'b']);
  let c = transition(null, 'request', 'a');
  assert.equal(c.status, 'PENDING'); assert.equal(c.event, 'CONNECTION_REQUESTED');
  assert.equal(transition(c, 'request', 'a').event, null, 'requesting twice is a no-op');
  assert.throws(() => transition(c, 'accept', 'a'), /no pending request/, 'you cannot accept your own request');
  const crossed = transition(c, 'request', 'b');
  assert.equal(crossed.status, 'ACCEPTED', 'crossing requests = accept');
  c = transition(c, 'accept', 'b');
  assert.equal(c.status, 'ACCEPTED');
  assert.equal(transition(c, 'accept', 'b').event, null, 'double accept is a no-op');
  const blocked = transition(c, 'block', 'b');
  assert.equal(blocked.status, 'BLOCKED'); assert.equal(blocked.event, 'CONNECTION_REMOVED');
  assert.throws(() => transition(blocked, 'request', 'a'), /unavailable/);
  assert.throws(() => transition(blocked, 'unblock', 'a'), /unavailable/, 'only the blocker can unblock');
  assert.equal(transition(blocked, 'unblock', 'b').status, null);
  const rej = transition(transition(null, 'request', 'a'), 'reject', 'b');
  assert.equal(rej.status, 'REJECTED');
  assert.equal(transition(rej, 'request', 'a').status, 'PENDING');
});

function grid(n) { // a ring of n nodes with chords: degree ~4-6
  const adj = new Map(Array.from({ length: n }, (_, i) => [`n${i}`, new Set()]));
  const link = (a, b) => { adj.get(`n${a}`).add(`n${b}`); adj.get(`n${b}`).add(`n${a}`); };
  for (let i = 0; i < n; i++) { link(i, (i + 1) % n); link(i, (i * 7 + 3) % n); }
  return adj;
}
test('bi-directional BFS finds the same degree as BFS while fetching fewer adjacency lists', async () => {
  const adj = grid(400);
  const get = async (ids) => new Map(ids.map((i) => [i, [...adj.get(i)]]));
  for (const [s, t] of [['n0', 'n1'], ['n0', 'n2'], ['n0', 'n10'], ['n5', 'n123'], ['n7', 'n300']]) {
    const a = await bfs(s, t, get, 3); const b = await bidirectionalBfs(s, t, get, 3);
    assert.equal(b.degree, a.degree, `${s}->${t}`);
    if (b.degree) {
      assert.equal(b.path.length, b.degree + 1); assert.equal(b.path[0], s); assert.equal(b.path.at(-1), t);
      for (let i = 1; i < b.path.length; i++) assert.ok(adj.get(b.path[i - 1]).has(b.path[i]), 'path follows real edges');
      if (b.degree === 3) assert.ok(b.fetched < a.fetched, `fetched ${b.fetched} vs ${a.fetched}`);
    }
  }
  assert.equal((await bidirectionalBfs('n0', 'n200', get, 1)).degree, null);
});

test('PYMK: triadic closure counts mutuals; company/school outweigh one extra mutual', () => {
  const adj = new Map(Object.entries({ me: ['a', 'b'], a: ['me', 'x', 'y'], b: ['me', 'x', 'z'], x: ['a', 'b'], y: ['a'], z: ['b'] }).map(([k, v]) => [k, new Set(v)]));
  const profiles = new Map([['me', { company: 'Acme', school: 'MIT' }], ['x', { company: 'Other' }], ['y', { company: 'Acme' }], ['z', {}], ['w', { school: 'MIT' }]]);
  const r = pymk('me', adj, profiles, new Set(['z']));
  assert.deepEqual(r.map((s) => s.user_id), ['y', 'x', 'w']);
  assert.equal(r.find((s) => s.user_id === 'x').mutuals, 2);
  assert.deepEqual(r[0].reasons, ['1 mutual connection', 'also works at Acme']);
  assert.ok(!r.some((s) => s.user_id === 'z'), 'excluded (e.g. pending or blocked) never suggested');
});

test('feed: a colleague\'s post outranks a fresher one from a weak tie', () => {
  const colleague = feedScore({ degree: 1, mutuals: 12, sameCompany: true, ageMs: 10 * 3600_000 });
  const weak = feedScore({ degree: 1, mutuals: 0, ageMs: 60_000 });
  assert.ok(colleague > weak);
  assert.ok(feedScore({ degree: 2, reactions: 500, ageMs: 3600_000 }) > feedScore({ degree: 2, ageMs: 3600_000 }));
});

test('job score: skills coverage, past applications, seniority, location', () => {
  const me = { headline: 'Backend Engineer', skills: ['Python', 'Kafka', 'SQL'], years: 4, location: 'Pune' };
  const py = jobScore(me, { title: 'Senior Backend Engineer', skills: ['python', 'kafka'], min_years: 3, location: 'Pune' });
  const java = jobScore(me, { title: 'Java Developer', skills: ['java', 'spring'], min_years: 3, location: 'Pune' });
  assert.ok(py.score > java.score); assert.equal(py.coverage, 1);
  const de = { title: 'Data Engineer', skills: ['sql', 'spark'], min_years: 2, location: 'Remote', remote: true };
  assert.ok(jobScore(me, de, ['Data Engineer II']).score > jobScore(me, de).score, 'applying to similar titles boosts');
  assert.ok(jobScore(me, { ...de, min_years: 10 }).score < jobScore(me, de).score, 'under-qualified ranks lower');
});
