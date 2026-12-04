import pg from 'pg';
import Redis from 'ioredis';

const num = (name, def) => Number(process.env[name] ?? def);

export const config = {
  port: num('PORT', 3000),
  instance: process.env.INSTANCE ?? 'local',
  databaseUrl: process.env.DATABASE_URL ?? 'postgres://tm:tm@localhost:5456/ticketmaster',
  redisUrl: process.env.REDIS_URL ?? 'redis://localhost:6407',
  paygwUrl: process.env.PAYGW_URL ?? 'http://localhost:8362',
  tokenSecret: process.env.TOKEN_SECRET ?? 'dev-only-token-secret',
  holdTtlMs: num('HOLD_TTL_MS', 5000),
  paymentWindowMs: num('PAYMENT_WINDOW_MS', 15000),
  admitPerSec: num('ADMIT_PER_SEC', 200),
  accessTokenTtlS: num('ACCESS_TOKEN_TTL_S', 600),
};

export function createPg(max = 20) {
  return new pg.Pool({ connectionString: config.databaseUrl, max });
}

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
