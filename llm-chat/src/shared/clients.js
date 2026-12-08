import pg from 'pg';
import Redis from 'ioredis';

const num = (name, def) => Number(process.env[name] ?? def);

export const config = {
  port: num('PORT', 3000),
  instance: process.env.INSTANCE ?? 'local',
  databaseUrl: process.env.DATABASE_URL ?? 'postgres://chat:chat@localhost:5464/chat',
  redisUrl: process.env.REDIS_URL ?? 'redis://localhost:6415',
  system: process.env.SYSTEM_PROMPT ?? 'You are a helpful assistant. Answer clearly and briefly.',
  contextTokens: num('MODEL_CONTEXT_TOKENS', 4096),   // the model's context window
  maxOutput: num('MAX_OUTPUT_TOKENS', 1000),          // per answer; reserved inside the window
  freeQueueLimit: num('FREE_QUEUE_LIMIT', 16),        // admission control: above this, free requests get 429
  paidQueueLimit: num('PAID_QUEUE_LIMIT', 200),
  freeMaxWaitMs: num('FREE_MAX_WAIT_MS', 4000),       // anti-starvation: a free request waiting longer goes first
  avgGenSec: num('AVG_GEN_SEC', 2),                   // for Retry-After
  streamTtlSec: num('STREAM_TTL_SEC', 600),           // how long a finished answer's token stream can be replayed
};

export const createPg = (max = 10) => new pg.Pool({ connectionString: config.databaseUrl, max });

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

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
export const today = () => new Date().toISOString().slice(0, 10);

// Redis keys
export const K = {
  job: (id) => `job:${id}`,              // hash: everything a worker needs to generate one answer
  stream: (id) => `gen:${id}`,           // stream: queued / meta / token chunks / done, replayable by id
  cancel: (id) => `cancel:${id}`,
  affinity: (conv) => `affinity:${conv}`, // which worker holds this conversation's KV cache
  worker: (w) => `worker:${w}`,          // heartbeat (TTL)
  usage: (user, day) => `usage:${user}:${day}`,
  inflight: 'jobs:inflight',
  workers: 'workers',
};
