// One-shot setup: PostgreSQL schema and Kafka topics.
import { readFile } from 'node:fs/promises';
import { createPg, kafka, retry } from '../src/shared/clients.js';
import { config } from '../src/shared/config.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1'));
await pool.query(await readFile(new URL('./schema.sql', import.meta.url), 'utf8'));
await pool.end();
console.log('postgres: schema ready');
const admin = kafka.admin();
await retry('kafka', () => admin.connect());
const have = new Set(await admin.listTopics());
const want = Object.values(config.topics).filter((t) => !have.has(t));
if (want.length) await admin.createTopics({ waitForLeaders: true, topics: want.map((topic) => ({ topic, numPartitions: config.partitions, replicationFactor: 1 })) });
await admin.disconnect();
console.log(`kafka: ${Object.values(config.topics).join(', ')}`);
