const env = (k, d) => process.env[k] ?? d;
const num = (k, d) => Number(env(k, d));

export const config = {
  port: num('PORT', 3000),
  authSecret: env('AUTH_SECRET', 'dev-only-auth-secret'),
  databaseUrl: env('DATABASE_URL', 'postgres://fb:fb@localhost:5432/facebook'),
  redisUrl: env('REDIS_URL', 'redis://localhost:6379'),
  kafkaBrokers: env('KAFKA_BROKERS', 'localhost:9092').split(','),
  topics: { events: 'events' },
  partitions: num('KAFKA_PARTITIONS', 6),
  tao: { objTtlS: 3600, assocTtlS: 3600 },
  counterShards: 16,
  feed: { windowDays: 3, candidates: 500, pageSize: 10, cacheTtlS: num('FEED_CACHE_S', 300) },
  bloom: { fpr: 0.01 },
  notifications: { digestMs: num('DIGEST_MS', 60_000), pushMs: num('PUSH_MS', 10), oldPostDays: 30 },
};
