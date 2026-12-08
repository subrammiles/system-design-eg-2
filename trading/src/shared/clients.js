import pg from 'pg';
import Redis from 'ioredis';

export const config = {
  port: Number(process.env.PORT ?? 3000),
  databaseUrl: process.env.DATABASE_URL ?? 'postgres://trading:trading@localhost:5463/trading',
  redisUrl: process.env.REDIS_URL ?? 'redis://localhost:6414',
  debugHooks: process.env.DEBUG_HOOKS === '1', // lets the demo simulate a crash between commit and send
};

// Streams between the broker and the exchange (Redis Streams, consumer groups, persisted with AOF).
export const STREAMS = { toExchange: 'exch:in', fromExchange: 'exch:out' };

export const createPg = (max = 20) => new pg.Pool({ connectionString: config.databaseUrl, max });

export function createRedis() {
  const r = new Redis(config.redisUrl, { maxRetriesPerRequest: null });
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

export async function ensureGroup(redis, stream, group) {
  await redis.xgroup('CREATE', stream, group, '0', 'MKSTREAM').catch((err) => {
    if (!String(err.message).includes('BUSYGROUP')) throw err;
  });
}

/**
 * Consume a stream with a consumer group, one message at a time, in order. Pending messages (read
 * before a crash but never acknowledged) are processed first. handler(id, body) must be idempotent:
 * a crash between handling and XACK delivers the message again.
 */
export async function consume(redis, stream, group, consumer, handler, { isStopped = () => false } = {}) {
  await ensureGroup(redis, stream, group);
  let cursor = '0'; // first our own pending messages, then new ones ('>')
  while (!isStopped()) {
    const res = await redis.xreadgroup('GROUP', group, consumer, 'COUNT', 200, 'BLOCK', 1000, 'STREAMS', stream, cursor);
    const messages = res?.[0]?.[1] ?? [];
    // Pending list exhausted -> switch to new messages. (Comparing with '0' here was a bug: after
    // re-processing one pending message the cursor is that message's id, and it never switched.)
    if (cursor !== '>' && messages.length === 0) { cursor = '>'; continue; }
    for (const [id, fields] of messages) {
      await handler(id, JSON.parse(fields[1]));
      await redis.xack(stream, group, id);
      if (cursor !== '>') cursor = id;
    }
  }
}

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
