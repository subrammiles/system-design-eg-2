// One-shot setup: PostgreSQL schema, object-storage buckets, Kafka topics.
import { CreateBucketCommand, HeadBucketCommand } from '@aws-sdk/client-s3';
import { readFile } from 'node:fs/promises';
import { createPg, createS3, kafka, retry } from '../src/shared/clients.js';
import { config } from '../src/shared/config.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1'));
await pool.query(await readFile(new URL('./schema.sql', import.meta.url), 'utf8'));
await pool.end();
console.log('postgres: schema ready');
const s3 = createS3();
for (const b of [config.s3.uploads, config.s3.media]) {
  await retry('s3', () => s3.send(new HeadBucketCommand({ Bucket: b })).catch(async (e) => {
    if (e.$metadata?.httpStatusCode === 404 || e.name === 'NotFound') return s3.send(new CreateBucketCommand({ Bucket: b }));
    throw e;
  }));
}
console.log('object storage: uploads, media');
const admin = kafka.admin();
await retry('kafka', () => admin.connect());
const have = new Set(await admin.listTopics());
const want = Object.values(config.topics).filter((t) => !have.has(t));
if (want.length) await admin.createTopics({ waitForLeaders: true, topics: want.map((topic) => ({ topic, numPartitions: config.partitions, replicationFactor: 1 })) });
await admin.disconnect();
console.log(`kafka: ${Object.values(config.topics).join(', ')}`);
