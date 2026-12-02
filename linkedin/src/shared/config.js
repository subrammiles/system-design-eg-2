const env = (k, d) => process.env[k] ?? d;
const num = (k, d) => Number(env(k, d));

export const config = {
  port: num('PORT', 3000),
  authSecret: env('AUTH_SECRET', 'dev-only-auth-secret'),
  databaseUrl: env('DATABASE_URL', 'postgres://li:li@localhost:5432/linkedin'),
  redisUrl: env('REDIS_URL', 'redis://localhost:6379'),
  kafkaBrokers: env('KAFKA_BROKERS', 'localhost:9092').split(','),
  esUrl: env('ES_URL', 'http://localhost:9200'),
  topics: { graph: 'graph', profiles: 'profiles', jobs: 'jobs', messages: 'messages' },
  partitions: num('KAFKA_PARTITIONS', 6),
  graph: { maxDegree: 3, deg2TtlS: 600, adjTtlS: 3600 },
  feed: { cacheTtlS: num('FEED_CACHE_S', 60), days: 14, pageSize: 20 },
  pymk: { size: 20 },
  notifications: { digestMs: num('DIGEST_MS', 60_000) },
};
