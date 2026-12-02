// One-shot setup: PostgreSQL schema, Elasticsearch indexes, Kafka topics.
import { readFile } from 'node:fs/promises';
import { createPg, es, kafka, retry } from '../src/shared/clients.js';
import { config } from '../src/shared/config.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1'));
await pool.query(await readFile(new URL('./schema.sql', import.meta.url), 'utf8'));
await pool.end();
console.log('postgres: schema ready');

await retry('elasticsearch', () => es('GET', '/_cluster/health'));
const indexes = {
  people: { name: { type: 'text' }, handle: { type: 'keyword' }, headline: { type: 'text' }, company: { type: 'text', fields: { k: { type: 'keyword' } } }, school: { type: 'text' }, skills: { type: 'text' }, location: { type: 'keyword' } },
  jobs: { title: { type: 'text' }, description: { type: 'text' }, company: { type: 'text', fields: { k: { type: 'keyword' } } }, skills: { type: 'text' }, location: { type: 'keyword' }, remote: { type: 'boolean' }, min_years: { type: 'integer' }, created_at: { type: 'date' } },
  companies: { name: { type: 'text', fields: { k: { type: 'keyword' } } }, industry: { type: 'text' } },
};
for (const [name, properties] of Object.entries(indexes)) {
  await es('PUT', `/${name}`, { settings: { number_of_shards: 1, number_of_replicas: 0 }, mappings: { properties } }).catch((e) => { if (!String(e.message).includes('already_exists')) throw e; });
}
console.log(`elasticsearch: ${Object.keys(indexes).join(', ')}`);

const admin = kafka.admin();
await retry('kafka', () => admin.connect());
const have = new Set(await admin.listTopics());
const want = Object.values(config.topics).filter((t) => !have.has(t));
if (want.length) await admin.createTopics({ waitForLeaders: true, topics: want.map((topic) => ({ topic, numPartitions: config.partitions, replicationFactor: 1 })) });
await admin.disconnect();
console.log(`kafka: ${Object.values(config.topics).join(', ')}`);
