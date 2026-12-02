import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Snowflake, cmpId, decodeSnowflake, idForTime, digestText, fanoutStrategy, forYouScore, hashtags, mentions } from '../src/shared/rules.js';

test('snowflake: unique, k-sorted, decodable; survives a backwards clock and sequence overflow', () => {
  const sf = new Snowflake(7);
  const ids = Array.from({ length: 10_000 }, () => sf.next());
  assert.equal(new Set(ids).size, ids.length);
  assert.deepEqual([...ids].sort(cmpId), ids);
  const d = decodeSnowflake(ids[0]);
  assert.equal(d.machine, 7);
  assert.ok(Math.abs(d.ms - Date.now()) < 5000);
  const t = Date.now() + 10_000;
  const a = sf.next(t); const b = sf.next(t - 5000); // clock jumped back 5 s
  assert.ok(cmpId(b, a) > 0);
  assert.ok(cmpId(idForTime(Date.now() - 60_000), ids[0]) < 0 && decodeSnowflake(idForTime(t)).ms === t);
  const s2 = new Snowflake(1);
  const burst = Array.from({ length: 5000 }, () => s2.next(t)); // 5000 ids "in one ms"
  assert.equal(new Set(burst).size, 5000);
  assert.ok(decodeSnowflake(burst.at(-1)).ms > t);
});

test('hashtags and mentions', () => {
  assert.deepEqual(hashtags('Ship it #SystemDesign #systemdesign #kafka!'), ['systemdesign', 'kafka']);
  assert.deepEqual(mentions('hey @Alice_1 and @bob'), ['alice_1', 'bob']);
});

test('fan-out decision by cost', () => {
  assert.equal(fanoutStrategy(999, 1000), 'push');
  assert.equal(fanoutStrategy(20_000_000, 1000), 'pull');
});

test('For You score: engagement and affinity can beat recency', () => {
  const fresh = forYouScore({ ageMs: 60_000, likes: 0 });
  const popularCloseFriend = forYouScore({ ageMs: 3 * 3600_000, likes: 800, retweets: 120, affinity: 30 });
  assert.ok(popularCloseFriend > fresh);
  assert.ok(forYouScore({ ageMs: 0 }) > forYouScore({ ageMs: 24 * 3600_000 }));
  assert.ok(forYouScore({ ageMs: 0, hasMedia: true }) > forYouScore({ ageMs: 0, isReply: true }));
});

test('digest text', () => {
  assert.equal(digestText('LIKE', ['bob']), 'bob liked your tweet');
  assert.equal(digestText('LIKE', ['bob', 'cat', 'bob']), 'bob and 1 other liked your tweet');
  assert.equal(digestText('RETWEET', ['bob', 'cat', 'dan']), 'bob and 2 others retweeted your tweet');
});
