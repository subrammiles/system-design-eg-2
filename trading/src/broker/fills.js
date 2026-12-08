// The broker's execution processor: applies what the exchange says happened to customer accounts.
//
//   exch:out ──► accepted          order: pending_new -> open
//            ──► trade             buyer: cash -= price*qty, release the hold at the LIMIT price, shares += qty
//                                  seller: shares -= qty (and its hold), cash += price*qty
//            ──► canceled/rejected release whatever the order still had reserved
//
// Every event is applied in one DB transaction and is idempotent: trades by exec_id (primary key),
// state changes by conditional UPDATEs. The exchange may re-publish after a crash, and this worker
// may crash between COMMIT and XACK: either way, applying an event twice changes nothing.
//
// It runs as ONE consumer: events for an order must be applied in exchange order (accepted, trades,
// then canceled). To scale out, partition the stream by account (or symbol) with one consumer each.
//
// It also re-sends orders that were saved but never sent (the API crashed after COMMIT, before sending).
import { config, consume, createPg, createRedis, retry, STREAMS } from '../shared/clients.js';
import { newOrderMsg, sendToExchange } from '../shared/orders.js';

const pg = createPg(5);
const redis = createRedis();
const reader = createRedis();
await retry('postgres', () => pg.query('SELECT 1 FROM orders LIMIT 1'));
const RESEND_AFTER_MS = Number(process.env.RESEND_AFTER_MS ?? 3000);

async function tx(fn) {
  const client = await pg.connect();
  try {
    await client.query('BEGIN');
    await fn(client);
    await client.query('COMMIT');
  } catch (err) { await client.query('ROLLBACK').catch(() => {}); throw err; } finally { client.release(); }
}

const fillOrder = (c, id, qty, price) => c.query(
  `UPDATE orders SET filled_qty = filled_qty + $2, filled_notional = filled_notional + $2 * $3, updated_at = now(),
     status = CASE WHEN filled_qty + $2 = qty THEN 'filled' ELSE 'partially_filled' END
   WHERE id = $1`, [id, qty, price]);

/** Close an order (canceled / rejected) and release what its unfilled part reserved. */
async function close(c, orderId, status, reason, from) {
  const { rows: [o] } = await c.query(
    `UPDATE orders SET status = $2, reason = $3, updated_at = now() WHERE id = $1 AND status = ANY($4) RETURNING *`,
    [orderId, status, reason, from]);
  if (!o) return; // already closed (a replayed event)
  const left = Number(o.qty) - Number(o.filled_qty);
  if (o.side === 'buy') await c.query('UPDATE accounts SET cash_held = cash_held - $2 WHERE id = $1', [o.account_id, left * Number(o.price)]);
  else await c.query('UPDATE positions SET qty_held = qty_held - $3 WHERE account_id = $1 AND symbol = $2', [o.account_id, o.symbol, left]);
}

async function handle(e) {
  switch (e.type) {
    case 'accepted':
      return pg.query(`UPDATE orders SET status = 'open', updated_at = now() WHERE id = $1 AND status = 'pending_new'`, [e.order_id]);
    case 'rejected':
      return tx((c) => close(c, e.order_id, 'rejected', e.reason, ['pending_new']));
    case 'canceled':
      return tx((c) => close(c, e.order_id, 'canceled', e.reason, ['pending_new', 'open', 'partially_filled']));
    case 'cancel_rejected':
      return null; // too late: the order had already filled (or was never open)
    case 'trade':
      return tx(async (c) => {
        const { rowCount } = await c.query(
          'INSERT INTO executions (exec_id, symbol, price, qty, buy_order, sell_order) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING',
          [e.exec_id, e.symbol, e.price, e.qty, e.buy_order, e.sell_order]);
        if (!rowCount) return; // already applied
        const value = e.price * e.qty;
        const { rows: [buy] } = await c.query('SELECT price FROM orders WHERE id = $1', [e.buy_order]);
        // The buyer reserved qty * LIMIT price; the trade may be cheaper. Release the whole reservation for this qty.
        await c.query('UPDATE accounts SET cash = cash - $2, cash_held = cash_held - $3 WHERE id = $1', [e.buy_account, value, e.qty * Number(buy.price)]);
        await c.query(
          `INSERT INTO positions (account_id, symbol, qty) VALUES ($1, $2, $3)
           ON CONFLICT (account_id, symbol) DO UPDATE SET qty = positions.qty + EXCLUDED.qty`, [e.buy_account, e.symbol, e.qty]);
        await c.query('UPDATE positions SET qty = qty - $3, qty_held = qty_held - $3 WHERE account_id = $1 AND symbol = $2', [e.sell_account, e.symbol, e.qty]);
        await c.query('UPDATE accounts SET cash = cash + $2 WHERE id = $1', [e.sell_account, value]);
        await fillOrder(c, e.buy_order, e.qty, e.price);
        await fillOrder(c, e.sell_order, e.qty, e.price);
      });
    default:
      console.warn('[fills] unknown event', e.type);
  }
}

// Orders committed but never sent: send again. Only sent_at IS NULL: an order that IS in the stream
// but not processed yet (the exchange is down or behind) must NOT be re-sent, or every second of
// backlog adds more copies to the queue and it never drains. (This was a real bug, see the README.)
// The exchange ignores an order id it has already seen, so the rare double send is harmless.
setInterval(async () => {
  try {
    const { rows } = await pg.query(
      `SELECT * FROM orders WHERE sent_at IS NULL AND created_at < now() - make_interval(secs => $1) LIMIT 500`, [RESEND_AFTER_MS / 1000]);
    for (const o of rows) {
      await sendToExchange(redis, newOrderMsg(o));
      await pg.query('UPDATE orders SET sent_at = now() WHERE id = $1', [o.id]);
    }
    if (rows.length) console.log(`[fills] re-sent ${rows.length} never-sent orders`);
  } catch (err) { console.error('[fills] resend', err.message); }
}, 1000);

console.log(`[fills] consuming ${STREAMS.fromExchange} (debug hooks: ${config.debugHooks})`);
await consume(reader, STREAMS.fromExchange, 'broker', 'fills-1', async (_id, e) => handle(e));
