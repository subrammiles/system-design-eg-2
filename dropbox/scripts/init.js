// One-shot setup: PostgreSQL schema and the block bucket (idempotent).
import { readFile } from 'node:fs/promises';
import { CreateBucketCommand, HeadBucketCommand } from '@aws-sdk/client-s3';
import { config, createPg, createS3, retry } from '../src/shared/clients.js';

const pool = createPg(1);
await retry('postgres', () => pool.query('SELECT 1'));
await pool.query(await readFile(new URL('./schema.sql', import.meta.url), 'utf8'));
const s3 = createS3();
await retry('s3', () => s3.send(new HeadBucketCommand({ Bucket: config.bucket })).catch(async (e) => {
  if (e.$metadata?.httpStatusCode === 404 || e.name === 'NotFound') return s3.send(new CreateBucketCommand({ Bucket: config.bucket }));
  throw e;
}));
console.log(`schema ready, bucket "${config.bucket}" ready`);
await pool.end();
