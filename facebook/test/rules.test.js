import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Bloom, canSee, classify, digestText, edgeRank, pymk, queueScore, transition } from '../src/shared/rules.js';

test('friend request state machine', () => {
  const p = transition(null, 'request', 'a');
  assert.equal(p.event, 'FRIEND_REQUEST');
  assert.equal(transition(p, 'request', 'b').status, 'ACCEPTED', 'crossing requests = friends');
  assert.throws(() => transition(p, 'accept', 'a'), /no pending/);
  const f = transition(p, 'accept', 'b');
  assert.equal(transition(f, 'accept', 'b').event, null, 'idempotent');
  assert.equal(transition(f, 'unfriend', 'a').status, null);
  const b = transition(f, 'block', 'a');
  assert.throws(() => transition(b, 'request', 'b'), /unavailable/);
  assert.equal(transition(b, 'unblock', 'a').status, null);
});

test('bloom filter: no false negatives, ~1% false positives, survives serialization', () => {
  const bl = Bloom.forCapacity(1000, 0.01);
  for (let i = 0; i < 1000; i++) bl.add(`in${i}`);
  const back = Bloom.deserialize(bl.serialize());
  for (let i = 0; i < 1000; i++) assert.ok(back.has(`in${i}`));
  let fp = 0;
  for (let i = 0; i < 20000; i++) if (back.has(`out${i}`)) fp++;
  assert.ok(fp / 20000 < 0.02, `fpr ${fp / 20000}`);
  assert.ok(bl.serialize().length < 1300, `${bl.serialize().length} bytes`);
});

test('PYMK: a friend-of-a-CLOSE-friend beats one of an acquaintance; contacts surface strangers', () => {
  const friendsOf = new Map([['close', new Set(['me', 'p1'])], ['acq', new Set(['me', 'p2'])]]);
  const r = pymk('me', new Set(['close', 'acq']), friendsOf, { affinity: new Map([['close', 40]]), contacts: new Set(['zed']), city: new Map([['p2', 'Pune']]), myCity: 'Pune' });
  assert.deepEqual(r.map((x) => x.user_id), ['p1', 'zed', 'p2']);
  assert.deepEqual(r[1].reasons, ['in your contacts']);
  assert.deepEqual(r[2].reasons, ['1 mutual friend', 'lives in Pune']);
});

test('privacy audiences', () => {
  const base = { viewer: 'v', author: 'a', isFriend: false, isFriendOfFriend: true, blocked: false };
  assert.equal(canSee({ ...base, audience: 'PUBLIC' }), true);
  assert.equal(canSee({ ...base, audience: 'FRIENDS' }), false);
  assert.equal(canSee({ ...base, audience: 'FRIENDS_OF_FRIENDS' }), true);
  assert.equal(canSee({ ...base, audience: 'ONLY_ME' }), false);
  assert.equal(canSee({ ...base, audience: 'PUBLIC', blocked: true }), false);
});

test('EdgeRank: affinity, content weight, time decay, meaningful interactions', () => {
  const h = 3600_000;
  assert.ok(edgeRank({ affinity: 30, ageMs: 5 * h }) > edgeRank({ affinity: 0, ageMs: 0 }), 'close friend beats a fresher acquaintance post');
  assert.ok(edgeRank({ type: 'PHOTO', ageMs: h }) > edgeRank({ type: 'STATUS', ageMs: h }));
  assert.ok(edgeRank({ ageMs: h }) > edgeRank({ ageMs: 24 * h }));
  assert.ok(edgeRank({ ageMs: h, comments: 10 }) > edgeRank({ ageMs: h, likes: 30 }), '10 comments > 30 likes');
});

test('notification triage + priority queue order', () => {
  assert.equal(classify({ type: 'FRIEND_REQUEST' }), 'HIGH');
  assert.equal(classify({ type: 'LIKE', actorIsFriend: true, postAgeDays: 1 }), 'MEDIUM');
  assert.equal(classify({ type: 'LIKE', actorIsFriend: false, postAgeDays: 1000 }), 'LOW');
  assert.ok(queueScore('HIGH', 2e12) < queueScore('MEDIUM', 1e12), 'a later HIGH still jumps every MEDIUM');
  assert.equal(digestText('LIKE', ['a', 'b', 'c'], 'your photo'), 'a and 2 others liked your photo');
});
