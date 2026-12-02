import Redis from 'ioredis';
import pg from 'pg';
import { config } from './config.js';

pg.types.setTypeParser(20, (v) => Number(v));
export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
export async function retry(name, fn, attempts = 120) {
  for (let i = 1; ; i++) {
    try { return await fn(); } catch (err) {
      if (i >= attempts) throw err;
      console.log(`[${name}] not ready (${String(err.message).slice(0, 80)}), retrying...`);
      await sleep(1000);
    }
  }
}
export function createPg(max = 10) { const p = new pg.Pool({ connectionString: config.databaseUrl, max }); p.on('error', (e) => console.error('[pg]', e.message)); return p; }
export function createRedis(name = 'redis') {
  const r = new Redis(config.redisUrl, { maxRetriesPerRequest: 3, enableReadyCheck: !name.endsWith('-sub') });
  r.on('error', (e) => console.error(`[${name}]`, e.message));
  return r;
}
export async function withTx(pool, fn) {
  const c = await pool.connect();
  try { await c.query('BEGIN'); const out = await fn(c); await c.query('COMMIT'); return out; } catch (e) { await c.query('ROLLBACK').catch(() => {}); throw e; } finally { c.release(); }
}
