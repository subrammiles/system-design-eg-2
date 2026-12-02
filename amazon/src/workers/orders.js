// Order service: the checkout SAGA.
//   CHECKOUT        -> reserve stock (all items, one transaction, rows locked in a fixed order)
//                      none left -> REJECTED;  COD -> CONFIRMED;  else -> AWAITING_PAYMENT + charge request
//   PAYMENT_RESULT  -> SUCCEEDED: commit the reservation -> CONFIRMED
//                      FAILED:    release the reservation -> CANCELLED          (compensation)
//                      SUCCEEDED for an order that already timed out -> REFUND  (compensation)
//   sweeper         -> AWAITING_PAYMENT past its hold -> release + CANCELLED (PAYMENT_TIMEOUT)
//                      PLACED for too long (lost queue message) -> re-enqueue
import { config } from '../shared/config.js';
import { consume, createPg, createProducer, retry, withTx } from '../shared/clients.js';
import { allocate } from '../shared/rules.js';

const pool = createPg(10);
await retry('postgres', () => pool.query('SELECT 1 FROM orders LIMIT 1'));
const producer = await createProducer();
const P = config.payments;
const warehouses = (await pool.query('SELECT warehouse_id AS id, lat, lng FROM warehouses')).rows;
const emit = (o, type, extra = {}) => producer.send(config.topics.orderEvents, o.order_id, { type, order_id: o.order_id, user_id: o.user_id, ...extra });
const event = (c, oid, status, note = null) => c.query('INSERT INTO order_events (order_id, status, note) VALUES ($1, $2, $3)', [oid, status, note]);
async function release(c, oid) {
  for (const r of (await c.query(`UPDATE reservations SET status = 'RELEASED' WHERE order_id = $1 AND status = 'RESERVED' RETURNING product_id, warehouse_id, qty`, [oid])).rows) {
    await c.query('UPDATE inventory SET reserved = reserved - $3 WHERE product_id = $1 AND warehouse_id = $2', [r.product_id, r.warehouse_id, r.qty]);
  }
}
async function commit(c, oid) {
  for (const r of (await c.query(`UPDATE reservations SET status = 'COMMITTED' WHERE order_id = $1 AND status = 'RESERVED' RETURNING product_id, warehouse_id, qty`, [oid])).rows) {
    await c.query('UPDATE inventory SET on_hand = on_hand - $3, reserved = reserved - $3 WHERE product_id = $1 AND warehouse_id = $2', [r.product_id, r.warehouse_id, r.qty]);
    await c.query('UPDATE products SET sales = sales + $2 WHERE product_id = $1', [r.product_id, r.qty]);
  }
}
const itemsOf = async (oid) => (await pool.query('SELECT product_id, qty FROM order_items WHERE order_id = $1', [oid])).rows;

async function checkout(oid) {
  const out = await withTx(pool, async (c) => {
    const o = (await c.query(`SELECT * FROM orders WHERE order_id = $1 FOR UPDATE`, [oid])).rows[0];
    if (!o || o.status !== 'PLACED') return null; // redelivered message: already handled
    const items = (await c.query('SELECT i.product_id, i.qty, p.name FROM order_items i JOIN products p USING (product_id) WHERE order_id = $1', [oid])).rows;
    // lock every inventory row involved, always in the same order (no deadlocks between two orders)
    const rows = (await c.query(`SELECT product_id, warehouse_id, on_hand - reserved AS available FROM inventory WHERE product_id = ANY($1)
      ORDER BY product_id, warehouse_id FOR UPDATE`, [items.map((i) => i.product_id)])).rows;
    const stock = new Map();
    for (const r of rows) (stock.get(r.warehouse_id) ?? stock.set(r.warehouse_id, new Map()).get(r.warehouse_id)).set(r.product_id, r.available);
    const plan = allocate(items, stock, warehouses, config.cities[o.city]);
    if (plan.missing) {
      const name = items.find((i) => i.product_id === plan.missing).name;
      await c.query(`UPDATE orders SET status = 'REJECTED', reason = $2, updated_at = now() WHERE order_id = $1`, [oid, `OUT_OF_STOCK: ${name}`]);
      await event(c, oid, 'REJECTED', `out of stock: ${name}`);
      return { o, type: 'ORDER_REJECTED', reason: `out of stock: ${name}` };
    }
    for (const a of plan.allocations) {
      // conditional + CHECK constraint: even a buggy caller cannot take more than is there
      const r = await c.query('UPDATE inventory SET reserved = reserved + $3 WHERE product_id = $1 AND warehouse_id = $2 AND on_hand - reserved >= $3', [a.product_id, a.warehouse_id, a.qty]);
      if (!r.rowCount) throw new Error('inventory changed under a lock - impossible');
      await c.query(`INSERT INTO reservations (order_id, product_id, warehouse_id, qty, status) VALUES ($1, $2, $3, $4, 'RESERVED')`, [oid, a.product_id, a.warehouse_id, a.qty]);
    }
    const where = [...new Set(plan.allocations.map((a) => a.warehouse_id))].join(', ');
    if (o.payment_method === 'COD') {
      await commit(c, oid);
      await c.query(`UPDATE orders SET status = 'CONFIRMED', payment_status = 'COD_DUE', updated_at = now() WHERE order_id = $1`, [oid]);
      await event(c, oid, 'RESERVED', `stock reserved in ${where}`);
      await event(c, oid, 'CONFIRMED', 'cash on delivery');
      return { o, type: 'ORDER_CONFIRMED' };
    }
    await c.query(`UPDATE orders SET status = 'AWAITING_PAYMENT', reserved_until = now() + make_interval(secs => $2), updated_at = now() WHERE order_id = $1`, [oid, P.holdSeconds]);
    await event(c, oid, 'RESERVED', `stock reserved in ${where}; held ${P.holdSeconds}s for payment`);
    return { o, type: 'AWAITING_PAYMENT' };
  });
  if (!out) return;
  if (out.type !== 'AWAITING_PAYMENT') return emit(out.o, out.type, { reason: out.reason, items: await itemsOf(oid) });
  // ask the gateway to charge; the answer comes back later as a webhook
  const r = await fetch(`${P.gatewayUrl}/charges`, { method: 'POST', headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ idempotency_key: oid, order_id: oid, amount_cents: Number(out.o.total_cents), method: out.o.payment_method, card: out.o.card, callback_url: P.webhookUrl }) });
  if (!r.ok) throw new Error(`gateway ${r.status}`);
  const ch = await r.json();
  await pool.query(`UPDATE orders SET charge_id = $2, payment_status = 'PENDING' WHERE order_id = $1`, [oid, ch.charge_id]);
  return undefined;
}

async function paymentResult(e) {
  const out = await withTx(pool, async (c) => {
    const o = (await c.query('SELECT * FROM orders WHERE order_id = $1 FOR UPDATE', [e.order_id])).rows[0];
    if (!o) return null;
    if (e.status === 'SUCCEEDED') {
      if (o.status === 'AWAITING_PAYMENT') {
        await commit(c, o.order_id);
        await c.query(`UPDATE orders SET status = 'CONFIRMED', payment_status = 'PAID', updated_at = now() WHERE order_id = $1`, [o.order_id]);
        await event(c, o.order_id, 'CONFIRMED', `paid by ${o.payment_method}`);
        return { o, type: 'ORDER_CONFIRMED' };
      }
      if (o.status === 'CANCELLED' && o.payment_status !== 'REFUNDED') return { o, type: 'REFUND' }; // money arrived after we gave the stock back
      return null;
    }
    if (o.status !== 'AWAITING_PAYMENT') return null;
    await release(c, o.order_id);
    await c.query(`UPDATE orders SET status = 'CANCELLED', reason = 'PAYMENT_FAILED', payment_status = 'FAILED', updated_at = now() WHERE order_id = $1`, [o.order_id]);
    await event(c, o.order_id, 'CANCELLED', `payment failed: ${e.reason ?? 'declined'}; stock released`);
    return { o, type: 'ORDER_CANCELLED', reason: 'payment failed' };
  });
  if (!out) return undefined;
  if (out.type === 'REFUND') {
    const r = await fetch(`${P.gatewayUrl}/refunds`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ charge_id: e.charge_id }) });
    if (!r.ok && r.status !== 409) throw new Error(`refund failed ${r.status}`);
    await pool.query(`UPDATE orders SET payment_status = 'REFUNDED' WHERE order_id = $1`, [out.o.order_id]);
    await pool.query(`INSERT INTO order_events (order_id, status, note) VALUES ($1, 'REFUNDED', 'payment arrived after the order was cancelled')`, [out.o.order_id]);
    return emit(out.o, 'PAYMENT_REFUNDED');
  }
  return emit(out.o, out.type, { reason: out.reason, items: await itemsOf(out.o.order_id) });
}

await consume('orders', [config.topics.checkout], (e) => checkout(e.order_id), { concurrency: 6 });
await consume('orders-payments', [config.topics.payments], paymentResult, { concurrency: 6 });

setInterval(async () => {
  try {
    const expired = await withTx(pool, async (c) => {
      const rows = (await c.query(`SELECT order_id, user_id FROM orders WHERE status = 'AWAITING_PAYMENT' AND reserved_until < now() FOR UPDATE SKIP LOCKED LIMIT 100`)).rows;
      for (const o of rows) {
        await release(c, o.order_id);
        await c.query(`UPDATE orders SET status = 'CANCELLED', reason = 'PAYMENT_TIMEOUT', updated_at = now() WHERE order_id = $1`, [o.order_id]);
        await event(c, o.order_id, 'CANCELLED', 'no payment within the hold; stock released');
      }
      return rows;
    });
    for (const o of expired) await emit(o, 'ORDER_CANCELLED', { reason: 'payment timed out' });
    // a checkout message lost between the API's commit and Kafka: re-enqueue (CHECKOUT is idempotent)
    for (const o of (await pool.query(`SELECT order_id FROM orders WHERE status = 'PLACED' AND created_at < now() - interval '15 seconds' LIMIT 100`)).rows) {
      await producer.send(config.topics.checkout, o.order_id, { type: 'CHECKOUT', order_id: o.order_id });
    }
  } catch (err) { console.error('[sweeper]', err.message); }
}, 1000);
console.log(`[orders] consuming ${config.topics.checkout}, ${config.topics.payments}; payment hold ${P.holdSeconds}s`);
