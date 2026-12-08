// Order shapes shared by the broker API and the fills worker.
import { STREAMS } from './clients.js';

export const orderJson = (o) => ({
  id: o.id, client_order_id: o.client_order_id, symbol: o.symbol, side: o.side, type: o.type, tif: o.tif,
  price: Number(o.price), qty: Number(o.qty), filled_qty: Number(o.filled_qty),
  avg_price: Number(o.filled_qty) ? Math.round(Number(o.filled_notional) / Number(o.filled_qty)) : null,
  status: o.status, reason: o.reason,
});

export const sendToExchange = (r, msg) => r.xadd(STREAMS.toExchange, '*', 'data', JSON.stringify(msg));
export const newOrderMsg = (o) => ({ kind: 'new', order_id: o.id, account: o.account_id, symbol: o.symbol, side: o.side, price: Number(o.price), qty: Number(o.qty), tif: o.tif });
