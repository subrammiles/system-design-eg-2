import pg from 'pg';
import Redis from 'ioredis';

pg.types.setTypeParser(1082, (v) => v); // DATE stays 'YYYY-MM-DD': calendar dates, not instants

const num = (name, def) => Number(process.env[name] ?? def);
export const config = {
  port: num('PORT', 3000),
  databaseUrl: process.env.DATABASE_URL ?? 'postgres://airbnb:airbnb@localhost:5465/airbnb',
  redisUrl: process.env.REDIS_URL ?? 'redis://localhost:6416',
  paygwUrl: process.env.PAYGW_URL ?? 'http://localhost:8411',
  holdMs: num('HOLD_MS', 600000),             // checkout in progress: 10 min in production
  requestTtlMs: num('REQUEST_TTL_MS', 86400000), // request-to-book: the host has 24 h to answer
  reviewWindowMs: num('REVIEW_WINDOW_MS', 14 * 86400000),
  searchCacheSec: num('SEARCH_CACHE_SEC', 30),
  debugHooks: process.env.DEBUG_HOOKS === '1',
};

export const createPg = (max = 20) => new pg.Pool({ connectionString: config.databaseUrl, max });
export function createRedis() {
  const r = new Redis(config.redisUrl, { maxRetriesPerRequest: 3 });
  r.on('error', (err) => console.error('[redis]', err.message));
  return r;
}

export async function retry(what, fn, attempts = 60) {
  for (let i = 1; ; i++) {
    try { return await fn(); } catch (err) {
      if (i >= attempts) throw err;
      console.log(`waiting for ${what} (${err.message})...`);
      await new Promise((r) => setTimeout(r, 1000));
    }
  }
}

/** The card processor. Every call is keyed by the reservation id, so retries are harmless. */
export async function paygw(path, body) {
  const res = await fetch(`${config.paygwUrl}${path}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });
  return { status: res.status, body: await res.json() };
}

// Statuses whose dates are taken. Must match the WHERE of the exclusion constraint.
export const OCCUPYING = ['held', 'requested', 'confirmed', 'completed', 'blocked'];
