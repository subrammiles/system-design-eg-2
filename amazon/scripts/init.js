// One-shot setup: PostgreSQL schema (+ warehouses), Elasticsearch products index, Kafka topics.
import { readFile } from 'node:fs/promises';
import { createPg, es, kafka, retry } from '../src/shared/clients.js';
import { config } from '../src/shared/config.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1'));
await pool.query(await readFile(new URL('./schema.sql', import.meta.url), 'utf8'));
await pool.end();
console.log('postgres: schema + warehouses ready');
await retry('elasticsearch', () => es('GET', '/_cluster/health'));
await es('PUT', '/products', {
  settings: { number_of_shards: 1, number_of_replicas: 0 },
  mappings: { properties: {
    name: { type: 'text' }, description: { type: 'text' }, brand: { type: 'keyword', fields: { t: { type: 'text' } } }, category: { type: 'keyword', fields: { t: { type: 'text' } } },
    price_cents: { type: 'long' }, rating_avg: { type: 'float' }, sales: { type: 'long' }, seller: { type: 'keyword' },
  } },
}).catch((e) => { if (!String(e.message).includes('already_exists')) throw e; });
console.log('elasticsearch: products');
const admin = kafka.admin();
await retry('kafka', () => admin.connect());
const have = new Set(await admin.listTopics());
const want = Object.values(config.topics).filter((t) => !have.has(t));
if (want.length) await admin.createTopics({ waitForLeaders: true, topics: want.map((topic) => ({ topic, numPartitions: config.partitions, replicationFactor: 1 })) });
await admin.disconnect();
console.log(`kafka: ${Object.values(config.topics).join(', ')}`);
