import { readFile } from 'node:fs/promises';
import { createPg, createRedis, retry } from '../src/shared/clients.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1'));
await pool.query(await readFile(new URL('./schema.sql', import.meta.url), 'utf8'));
await pool.end();
console.log('postgres: schema ready');
const redis = createRedis();
await retry('redis', () => redis.ping());
await redis.xgroup('CREATE', 'hands', 'archiver', '$', 'MKSTREAM').catch((e) => { if (!String(e.message).includes('BUSYGROUP')) throw e; });
redis.disconnect();
console.log('redis: hands stream + archiver group');
