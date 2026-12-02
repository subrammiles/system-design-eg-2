// Notification service: order / shipment events -> email, SMS, push (stored; providers are out of scope).
import { config } from '../shared/config.js';
import { consume, createPg, retry } from '../shared/clients.js';

const pool = createPg(3);
await retry('postgres', () => pool.query('SELECT 1 FROM notifications LIMIT 1'));
const MSG = {
  ORDER_CONFIRMED: (e) => [['email', 'push'], `Order ${e.order_id} confirmed`],
  ORDER_REJECTED: (e) => [['email', 'push'], `Sorry, order ${e.order_id} could not be placed: ${e.reason}`],
  ORDER_CANCELLED: (e) => [['email'], `Order ${e.order_id} was cancelled: ${e.reason}`],
  PAYMENT_REFUNDED: (e) => [['email', 'sms'], `Your payment for order ${e.order_id} has been refunded`],
  SHIPPED: (e) => [['push'], `Shipment from ${e.warehouse_id} for order ${e.order_id} has shipped`],
  OUT_FOR_DELIVERY: (e) => [['push', 'sms'], `Order ${e.order_id} is out for delivery`],
  DELIVERED: (e) => [['push', 'email'], `Delivered: a package for order ${e.order_id}`],
};
await consume('notifier', [config.topics.orderEvents], async (e) => {
  const f = MSG[e.type === 'SHIPMENT_UPDATED' ? e.status : e.type];
  if (!f) return;
  const [channels, text] = f(e);
  await pool.query('INSERT INTO notifications (user_id, kind, channels, text) VALUES ($1, $2, $3, $4)', [e.user_id, e.type === 'SHIPMENT_UPDATED' ? e.status : e.type, channels, text]);
});
console.log('[notifier] consuming order-events');
