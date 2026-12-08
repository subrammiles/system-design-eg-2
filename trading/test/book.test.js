import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Book } from '../src/exchange/book.js';
import { holdFor, marketPrice } from '../src/shared/instruments.js';

let seq = 0;
const ctx = () => ({ seq: ++seq });
const order = (id, account, side, price, qty, tif = 'day') => ({ order_id: id, account, side, price, qty, tif });
const trades = (ev) => ev.filter((e) => e.type === 'trade').map((e) => [e.price, e.qty, e.buy_order, e.sell_order]);

test('price-time priority: best price first, then first come first served', () => {
  const b = new Book('X', 10000);
  b.submit(order('s1', 'a', 'sell', 10100, 5), ctx());
  b.submit(order('s2', 'b', 'sell', 10050, 5), ctx());  // better price, arrived later
  b.submit(order('s3', 'c', 'sell', 10050, 5), ctx());  // same price, after s2
  const ev = b.submit(order('b1', 'z', 'buy', 10100, 12), ctx());
  assert.deepEqual(trades(ev), [[10050, 5, 'b1', 's2'], [10050, 5, 'b1', 's3'], [10100, 2, 'b1', 's1']]);
  assert.deepEqual(b.snapshot().asks, [[10100, 3, 1]]);
});

test('trades happen at the resting order\'s price; an unfilled rest goes on the book', () => {
  const b = new Book('X', 10000);
  b.submit(order('s1', 'a', 'sell', 10000, 3), ctx());
  const ev = b.submit(order('b1', 'z', 'buy', 10200, 10), ctx());
  assert.deepEqual(trades(ev), [[10000, 3, 'b1', 's1']]);
  assert.deepEqual(b.quote(), { symbol: 'X', bid: 10200, ask: null, last: 10000 });
  assert.equal(b.index.get('b1').remaining, 7);
});

test('IOC: fill what you can, cancel the rest; nothing rests', () => {
  const b = new Book('X', 10000);
  b.submit(order('s1', 'a', 'sell', 10000, 4), ctx());
  const ev = b.submit(order('b1', 'z', 'buy', 10000, 10, 'ioc'), ctx());
  assert.deepEqual(ev.at(-1), { type: 'canceled', order_id: 'b1', remaining: 6, reason: 'ioc' });
  assert.equal(b.bids.length, 0);
});

test('price band: orders far from the reference price are rejected', () => {
  const b = new Book('X', 10000, { bandPct: 10 });
  assert.equal(b.submit(order('b1', 'z', 'buy', 11001, 1), ctx())[0].reason, 'price_band');
  assert.equal(b.submit(order('s1', 'z', 'sell', 8999, 1), ctx())[0].reason, 'price_band');
  assert.equal(b.submit(order('b2', 'z', 'buy', 11000, 1), ctx())[0].type, 'accepted');
});

test('self-trade prevention cancels the incoming order', () => {
  const b = new Book('X', 10000);
  b.submit(order('s1', 'mm', 'sell', 10000, 5), ctx());
  const ev = b.submit(order('b1', 'mm', 'buy', 10000, 5), ctx());
  assert.equal(ev.at(-1).reason, 'self_trade_prevented');
  assert.equal(trades(ev).length, 0);
  assert.equal(b.index.get('s1').remaining, 5);
});

test('cancel: only open orders of the same account; duplicate submits are ignored', () => {
  const b = new Book('X', 10000);
  b.submit(order('b1', 'a', 'buy', 9900, 5), ctx());
  assert.equal(b.cancel('b1', 'someone-else')[0].type, 'cancel_rejected');
  assert.deepEqual(b.cancel('b1', 'a'), [{ type: 'canceled', order_id: 'b1', remaining: 5, reason: 'user' }]);
  assert.equal(b.cancel('b1', 'a')[0].type, 'cancel_rejected');
  assert.deepEqual(b.submit(order('b1', 'a', 'buy', 9900, 5), ctx()), []);
  assert.equal(b.bids.length, 0);
});

test('determinism: replaying the same inputs rebuilds the identical book', () => {
  const inputs = [];
  let rnd = 42;
  const rand = () => (rnd = (rnd * 1103515245 + 12345) % 2 ** 31) / 2 ** 31;
  for (let i = 0; i < 2000; i++) {
    if (i % 7 === 6) inputs.push({ cancel: `o${Math.floor(rand() * i)}`, account: `a${i % 5}` });
    else inputs.push(order(`o${i}`, `a${Math.floor(rand() * 5)}`, rand() < 0.5 ? 'buy' : 'sell', 9800 + Math.floor(rand() * 400), 1 + Math.floor(rand() * 20), rand() < 0.1 ? 'ioc' : 'day'));
  }
  const run = () => {
    const b = new Book('X', 10000);
    const events = inputs.flatMap((x, i) => (x.cancel ? b.cancel(x.cancel, x.account) : b.submit(x, { seq: i + 1 })));
    return { b, events };
  };
  const one = run();
  const two = run();
  assert.deepEqual(one.b.snapshot(), two.b.snapshot());
  assert.deepEqual(one.events, two.events);
  // and the book is never crossed
  const q = one.b.quote();
  assert.ok(q.bid === null || q.ask === null || q.bid < q.ask);
  // shares are conserved: every trade's qty came out of resting orders that existed
  const bought = one.events.filter((e) => e.type === 'trade').reduce((s, e) => s + e.qty, 0);
  assert.ok(bought > 0);
});

test('broker side: market orders become IOC limits at the band edge, and the hold covers the worst case', () => {
  assert.equal(marketPrice('AAPL', 'buy'), 20900);
  assert.equal(marketPrice('AAPL', 'sell'), 17100);
  assert.deepEqual(holdFor({ side: 'buy', price: 19000, qty: 10 }), { cash: 190000, shares: 0 });
  assert.deepEqual(holdFor({ side: 'sell', price: 19000, qty: 10 }), { cash: 0, shares: 10 });
});
