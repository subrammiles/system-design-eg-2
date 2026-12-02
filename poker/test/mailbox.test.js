import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Mailbox } from '../src/shared/mailbox.js';

const io = () => new Promise((r) => setTimeout(r, Math.random() * 3)); // e.g. persisting an event to Redis

test('without a mailbox, async handlers interleave and corrupt the pot; with one, every bet counts', async () => {
  const bet = async (table) => { const pot = table.pot; await io(); table.pot = pot + 10; }; // read - await - write
  const naive = { pot: 0 };
  await Promise.all(Array.from({ length: 100 }, () => bet(naive)));
  assert.ok(naive.pot < 1000, `naive pot ${naive.pot}: lost updates`);
  const safe = { pot: 0 }; const mb = new Mailbox();
  await Promise.all(Array.from({ length: 100 }, () => mb.post(() => bet(safe))));
  assert.equal(safe.pot, 1000);
});
test('mailbox: strict arrival order, a failing message does not block the next', async () => {
  const mb = new Mailbox(); const seen = [];
  const p = [mb.post(async () => { await io(); seen.push(1); }), mb.post(async () => { throw new Error('illegal action'); }), mb.post(async () => { seen.push(3); })];
  await assert.rejects(p[1], /illegal action/);
  await Promise.all([p[0], p[2]]);
  assert.deepEqual(seen, [1, 3]);
  assert.equal(mb.depth, 0);
});
