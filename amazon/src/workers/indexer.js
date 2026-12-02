// Search indexer + recommendations:
//   PRODUCT_UPSERTED  -> Elasticsearch document
//   ORDER_CONFIRMED   -> refresh sales (popularity boost in search) + "frequently bought together" pairs
import { config } from '../shared/config.js';
import { consume, createPg, createRedis, es, retry } from '../shared/clients.js';
import { pairs } from '../shared/rules.js';

const pool = createPg(3);
await retry('postgres', () => pool.query('SELECT 1 FROM products LIMIT 1'));
const redis = createRedis();
const doc = (p) => ({ name: p.name, description: p.description, brand: p.brand, category: p.category, price_cents: Number(p.price_cents), rating_avg: Number(p.rating_avg), sales: Number(p.sales), seller: p.seller });

await consume('indexer', [config.topics.catalog, config.topics.orderEvents], async (e) => {
  if (e.type === 'PRODUCT_UPSERTED') return es('PUT', `/products/_doc/${e.product_id}`, doc(e));
  if (e.type !== 'ORDER_CONFIRMED') return undefined;
  const ids = e.items.map((i) => i.product_id);
  for (const p of (await pool.query('SELECT * FROM products WHERE product_id = ANY($1)', [ids])).rows) await es('PUT', `/products/_doc/${p.product_id}`, doc(p));
  const m = redis.multi();
  for (const [a, b] of pairs(ids)) m.zincrby(`fbt:${a}`, 1, b).zincrby(`fbt:${b}`, 1, a);
  await m.exec();
  return undefined;
}, { concurrency: 3 });
console.log('[indexer] consuming catalog, order-events');
