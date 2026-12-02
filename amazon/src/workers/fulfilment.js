// Delivery / logistics: CONFIRMED order -> one shipment per warehouse -> CREATED -> SHIPPED ->
// OUT_FOR_DELIVERY -> DELIVERED (a timer stands in for the courier's scans). The order follows its shipments.
import { config } from '../shared/config.js';
import { consume, createPg, createProducer, retry, withTx } from '../shared/clients.js';

const pool = createPg(5);
await retry('postgres', () => pool.query('SELECT 1 FROM shipments LIMIT 1'));
const producer = await createProducer();
const NEXT = { CREATED: 'SHIPPED', SHIPPED: 'OUT_FOR_DELIVERY', OUT_FOR_DELIVERY: 'DELIVERED' };
const STEP = config.fulfilment.stepMs;

await consume('fulfilment', [config.topics.orderEvents], async (e) => {
  if (e.type !== 'ORDER_CONFIRMED') return;
  const groups = (await pool.query(`SELECT warehouse_id, json_agg(json_build_object('product_id', product_id, 'qty', qty)) AS items FROM reservations
    WHERE order_id = $1 AND status = 'COMMITTED' GROUP BY warehouse_id ORDER BY warehouse_id`, [e.order_id])).rows;
  for (const g of groups) {
    const sid = `${e.order_id}-${g.warehouse_id}`; // deterministic id: a redelivered event creates nothing new
    const r = await pool.query(`INSERT INTO shipments (shipment_id, order_id, warehouse_id, status, items) VALUES ($1, $2, $3, 'CREATED', $4) ON CONFLICT DO NOTHING`, [sid, e.order_id, g.warehouse_id, JSON.stringify(g.items)]);
    if (r.rowCount) await pool.query(`INSERT INTO shipment_events (shipment_id, status) VALUES ($1, 'CREATED')`, [sid]);
  }
});

setInterval(async () => {
  try {
    const due = (await pool.query(`SELECT s.shipment_id, s.order_id, s.status, s.warehouse_id, o.user_id FROM shipments s JOIN orders o USING (order_id)
      WHERE s.status <> 'DELIVERED' AND s.updated_at < now() - make_interval(secs => $1) LIMIT 200`, [STEP / 1000])).rows;
    for (const s of due) {
      const next = NEXT[s.status];
      const orderDone = await withTx(pool, async (c) => {
        const r = await c.query('UPDATE shipments SET status = $2, updated_at = now() WHERE shipment_id = $1 AND status = $3', [s.shipment_id, next, s.status]);
        if (!r.rowCount) return null;
        await c.query('INSERT INTO shipment_events (shipment_id, status) VALUES ($1, $2)', [s.shipment_id, next]);
        const left = (await c.query(`SELECT count(*) FILTER (WHERE status = 'CREATED')::int AS unshipped, count(*) FILTER (WHERE status <> 'DELIVERED')::int AS undelivered FROM shipments WHERE order_id = $1`, [s.order_id])).rows[0];
        const o = (await c.query('SELECT status FROM orders WHERE order_id = $1 FOR UPDATE', [s.order_id])).rows[0];
        let to = null;
        if (left.undelivered === 0) to = 'DELIVERED'; else if (left.unshipped === 0 && o.status === 'CONFIRMED') to = 'SHIPPED';
        if (to && to !== o.status) {
          if (to === 'DELIVERED' && o.status === 'CONFIRMED') await c.query(`INSERT INTO order_events (order_id, status) VALUES ($1, 'SHIPPED')`, [s.order_id]);
          await c.query('UPDATE orders SET status = $2, updated_at = now() WHERE order_id = $1', [s.order_id, to]);
          await c.query('INSERT INTO order_events (order_id, status) VALUES ($1, $2)', [s.order_id, to]);
        }
        return { to };
      });
      if (!orderDone) continue;
      await producer.send(config.topics.orderEvents, s.order_id, { type: 'SHIPMENT_UPDATED', order_id: s.order_id, user_id: s.user_id, shipment_id: s.shipment_id, warehouse_id: s.warehouse_id, status: next });
    }
  } catch (err) { console.error('[fulfilment]', err.message); }
}, Math.max(100, STEP / 4));
console.log(`[fulfilment] courier step every ${STEP} ms`);
