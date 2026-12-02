import assert from 'node:assert/strict';
import { test } from 'node:test';
import { allocate, canMove, mergeCarts, pairs, priceCart, searchBody, tokenBucket } from '../src/shared/rules.js';

const W = [{ id: 'DEL', lat: 28.6, lng: 77.2 }, { id: 'BLR', lat: 12.97, lng: 77.59 }, { id: 'MUM', lat: 19.07, lng: 72.88 }];
const stock = (o) => new Map(Object.entries(o).map(([w, ps]) => [w, new Map(Object.entries(ps))]));
const PUNE = [18.52, 73.86];

test('allocation: one parcel from the nearest warehouse that has everything', () => {
  const s = stock({ MUM: { a: 5, b: 5 }, BLR: { a: 5, b: 5 }, DEL: { a: 5 } });
  assert.deepEqual(new Set(allocate([{ product_id: 'a', qty: 1 }, { product_id: 'b', qty: 2 }], s, W, PUNE).allocations.map((x) => x.warehouse_id)), new Set(['MUM']));
});
test('allocation: split shipments when no single warehouse can do it; split one item across warehouses', () => {
  const s = stock({ MUM: { a: 1 }, DEL: { b: 3 }, BLR: { a: 4 } });
  const r = allocate([{ product_id: 'a', qty: 3 }, { product_id: 'b', qty: 1 }], s, W, PUNE).allocations;
  assert.deepEqual(r, [{ product_id: 'a', warehouse_id: 'MUM', qty: 1 }, { product_id: 'a', warehouse_id: 'BLR', qty: 2 }, { product_id: 'b', warehouse_id: 'DEL', qty: 1 }]);
  assert.deepEqual(allocate([{ product_id: 'b', qty: 4 }], s, W, PUNE), { missing: 'b' });
});
test('order lifecycle', () => {
  assert.ok(canMove('PLACED', 'AWAITING_PAYMENT') && canMove('AWAITING_PAYMENT', 'CANCELLED') && canMove('PLACED', 'CONFIRMED'));
  assert.ok(!canMove('CANCELLED', 'CONFIRMED'), 'a cancelled order can never be confirmed (a late payment is refunded instead)');
  assert.ok(!canMove('DELIVERED', 'SHIPPED'));
});
test('token bucket: burst, then refill rate', () => {
  let s; let ok = 0;
  for (let i = 0; i < 8; i++) { const r = tokenBucket(s, 1000, { burst: 5, perSec: 1 }); s = r.state; ok += r.allowed; }
  assert.equal(ok, 5);
  const later = tokenBucket(s, 3000, { burst: 5, perSec: 1 });
  assert.ok(later.allowed && later.state.tokens > 0.99 && later.state.tokens < 1.01, '2 s later: 2 tokens, one spent');
  assert.ok(tokenBucket({ tokens: 0, ts: 0 }, 0, { burst: 5, perSec: 2 }).retryAfterMs === 500);
});
test('cart: guest merge adds quantities (capped); pricing flags changes', () => {
  const m = mergeCarts({ a: { qty: 2, added_price_cents: 100 } }, { a: { qty: 9, added_price_cents: 90 }, b: { qty: 1, added_price_cents: 50 } });
  assert.deepEqual(m, { a: { qty: 10, added_price_cents: 100 }, b: { qty: 1, added_price_cents: 50 } });
  const v = priceCart(m, new Map([['a', { name: 'A', price_cents: 120 }]]));
  assert.equal(v.items[0].notice, 'price went up from 1 to 1.2');
  assert.ok(v.items[1].unavailable);
  assert.equal(v.total_cents, 1200);
});
test('search body: fuzzy text, filters, popularity and rating boosts, facets', () => {
  const b = searchBody({ q: 'wirless headphones', brand: 'Sony', maxPrice: 500000 });
  const ss = b.query.script_score;
  assert.equal(ss.query.bool.must[0].multi_match.fuzziness, 'AUTO');
  assert.deepEqual(ss.query.bool.filter, [{ term: { brand: 'Sony' } }, { range: { price_cents: { lte: 500000 } } }]);
  assert.match(ss.script.source, /1 \+ 0\.3 \* Math\.log\(1 \+ doc\['sales'\]/, 'popularity boost never multiplies by zero');
  assert.ok(b.aggs.brands && b.aggs.price);
});
test('bought-together pairs', () => assert.deepEqual(pairs(['a', 'b', 'a', 'c']), [['a', 'b'], ['a', 'c'], ['b', 'c']]));
