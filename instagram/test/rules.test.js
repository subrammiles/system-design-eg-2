import assert from 'node:assert/strict';
import { test } from 'node:test';
import { blurhashAverage, blurhashEncode, feedScore, mutuals, recommend, storyTray, trainMF, viewportHints } from '../src/shared/rules.js';

test('blurhash: 4x3 components = 28 chars; encodes the average colour', () => {
  const w = 16; const h = 12;
  const px = Buffer.alloc(w * h * 3);
  for (let i = 0; i < w * h; i++) { px[i * 3] = 200; px[i * 3 + 1] = 40; px[i * 3 + 2] = 60; } // solid red-ish
  const hash = blurhashEncode(px, w, h);
  assert.equal(hash.length, 28);
  const [r, g, b] = blurhashAverage(hash);
  assert.ok(Math.abs(r - 200) <= 2 && Math.abs(g - 40) <= 2 && Math.abs(b - 60) <= 2);
  const half = Buffer.alloc(w * h * 3);
  for (let i = 0; i < w * h; i++) half[i * 3 + 2] = i % w < w / 2 ? 255 : 0; // blue left half
  assert.notEqual(blurhashEncode(half, w, h).slice(6), blurhashEncode(px, w, h).slice(6)); // structure differs
});

test('mutuals are "I follow X and X follows the target"', () => {
  assert.deepEqual(mutuals(['a', 'b', 'c'], ['b', 'c', 'd']), ['b', 'c']);
});

test('feed score: relationship and engagement can beat recency; reels get a boost', () => {
  const friendOld = feedScore({ likes: 120, affinity: 25, ageMs: 6 * 3600_000 });
  const strangerNew = feedScore({ likes: 0, affinity: 0, ageMs: 60_000 });
  assert.ok(friendOld > strangerNew);
  assert.ok(feedScore({ ageMs: 0, kind: 'REEL' }) > feedScore({ ageMs: 0, kind: 'PHOTO' }));
});

test('viewport hints', () => {
  assert.deepEqual(viewportHints(10, { fullLoad: 5, prefetch: 3 }), ['full', 'full', 'full', 'full', 'full', 'prefetch', 'prefetch', 'prefetch', 'placeholder', 'placeholder']);
});

test('story tray: close friends, then affinity, then recency', () => {
  assert.deepEqual(storyTray(['a', 'b', 'c', 'd'], { closeFriends: new Set(['d']), affinity: { b: 9, c: 2 }, latest: { a: 5 } }), ['d', 'b', 'c', 'a']);
});

test('matrix factorization learns taste clusters and recommends within them', () => {
  const fitness = ['gym1', 'gym2', 'gym3', 'gym4']; const food = ['chef1', 'chef2', 'chef3', 'chef4'];
  const data = [];
  for (let u = 0; u < 12; u++) for (const a of (u < 6 ? fitness : food)) if ((u + a.length) % 5 !== 0) data.push([`u${u}`, a]);
  data.push(['new', 'gym1'], ['new', 'gym2']);
  const m = trainMF(data);
  const recs = recommend(m, 'new', new Set(['gym1', 'gym2']), 2);
  assert.ok(recs.every((r) => r.startsWith('gym')), `got ${recs}`);
});
