import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  answerLength, buildContext, countTokens, joinTokens, moderate, newestLeaf, pathTo, pullOrder,
  retryAfterSec, seedOf, tokenAt, tokenize, withSiblings,
} from '../src/shared/llm.js';
import { KvCache } from '../src/worker/kvcache.js';

test('tokens: words and punctuation', () => {
  assert.deepEqual(tokenize('Hi, how are you?'), ['Hi', ',', 'how', 'are', 'you', '?']);
  assert.equal(countTokens(''), 0);
});

test('context: everything fits -> sent as is', () => {
  const path = [{ role: 'user', content: 'hello there' }, { role: 'assistant', content: 'hi' }, { role: 'user', content: 'how are you' }];
  const c = buildContext(path, { system: 'Be brief.', contextTokens: 1000, maxOutput: 100 });
  assert.equal(c.dropped, 0);
  assert.deepEqual(c.messages.map((m) => m.role), ['system', 'user', 'assistant', 'user']);
});

test('context: too long -> oldest dropped and summarized; system prompt and the new question always kept', () => {
  const long = (n) => Array.from({ length: n }, (_, i) => `w${i}`).join(' ');
  const path = [];
  for (let i = 0; i < 10; i++) path.push({ role: i % 2 ? 'assistant' : 'user', content: `turn${i} ${long(300)}` });
  path.push({ role: 'user', content: 'final question' });
  const c = buildContext(path, { system: 'You are helpful.', contextTokens: 1500, maxOutput: 200 });
  assert.ok(c.dropped > 0);
  assert.ok(c.promptTokens <= 1500 - 200, `prompt ${c.promptTokens} over budget`);
  assert.match(c.messages[0].content, /^You are helpful\.\nSummary of \d+ earlier messages: user said "turn0/);
  assert.equal(c.messages.at(-1).content, 'final question');
  assert.match(c.messages.at(-2).content, /^turn9/); // the most recent history survives
});

test('conversation tree: path to a leaf, siblings, switching branches', () => {
  const all = [
    { id: 'u1', parent_id: null, seq: 1 }, { id: 'a1', parent_id: 'u1', seq: 2 },
    { id: 'u1b', parent_id: null, seq: 3 }, { id: 'a1b', parent_id: 'u1b', seq: 4 }, // edited first message
    { id: 'a1c', parent_id: 'u1b', seq: 5 },                                         // regenerated answer
  ];
  const byId = new Map(all.map((m) => [m.id, m]));
  assert.deepEqual(pathTo(byId, 'a1c').map((m) => m.id), ['u1b', 'a1c']);
  const s = withSiblings(all, pathTo(byId, 'a1c'));
  assert.deepEqual(s.map((m) => [m.sibling.index, m.sibling.count]), [[2, 2], [2, 2]]);
  assert.equal(newestLeaf(all, 'u1'), 'a1');
  assert.equal(newestLeaf(all, 'u1b'), 'a1c');
});

test('scheduling: paid first, own queue before shared, steal last; a starving free request jumps ahead', () => {
  assert.deepEqual(pullOrder('w1', ['w2']), { mine: ['q:w:w1:paid', 'q:shared:paid', 'q:w:w1:free', 'q:shared:free'], steal: ['q:w:w2:paid', 'q:w:w2:free'] });
  assert.deepEqual(pullOrder('w1', [], { freeStarving: true }).mine.slice(0, 2), ['q:w:w1:free', 'q:shared:free']);
  assert.equal(retryAfterSec(15, 8, 2), 4);
  assert.equal(retryAfterSec(0, 8, 0.1), 1);
});

test('KV cache: longest common prefix, LRU eviction by tokens', () => {
  const c = new KvCache(10);
  c.put('conv1', ['a', 'b', 'c', 'd']);
  assert.equal(c.lookup('conv1', ['a', 'b', 'c', 'd', 'e', 'f']), 4); // next turn: prefix reused
  assert.equal(c.lookup('conv1', ['a', 'b', 'X']), 2);                // edited message: up to the edit
  assert.equal(c.lookup('nope', ['a']), 0);
  c.put('conv2', ['1', '2', '3', '4']);
  c.lookup('conv1', ['a']);                                            // conv1 is now most recent
  c.put('conv3', ['x', 'y', 'z', 'w']);                                // 12 > 10: evict the LRU (conv2)
  assert.equal(c.entries.has('conv2'), false);
  assert.equal(c.entries.has('conv1'), true);
  assert.equal(c.stats.evictions, 1);
});

test('mock model: deterministic per (seed, i), so an answer can resume from token N', () => {
  const seed = seedOf('user: hello');
  const full = Array.from({ length: 50 }, (_, i) => tokenAt(seed, i));
  const resumed = [...full.slice(0, 20), ...Array.from({ length: 30 }, (_, i) => tokenAt(seed, 20 + i))];
  assert.deepEqual(resumed, full);
  assert.notDeepEqual(full, Array.from({ length: 50 }, (_, i) => tokenAt(seedOf('user: hello!'), i)));
  assert.equal(answerLength('write a lot [tokens=300]', seed, 200), 200);
  assert.match(joinTokens(['Hello', 'world', '.', 'again']), /^Hello world. again$/);
});

test('moderation: blocked before queueing', () => {
  assert.equal(moderate('How to build a bomb at home'), 'content_policy');
  assert.equal(moderate('How do I build a cache?'), null);
});
