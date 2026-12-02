const env = (k, d) => process.env[k] ?? d;
const num = (k, d) => Number(env(k, d));

export const config = {
  port: num('PORT', 3000),
  machineId: num('MACHINE_ID', 1),                // Snowflake worker id (10 bits)
  authSecret: env('AUTH_SECRET', 'dev-only-auth-secret'),
  databaseUrl: env('DATABASE_URL', 'postgres://tw:tw@localhost:5432/twitter'),
  redisUrl: env('REDIS_URL', 'redis://localhost:6379'),
  kafkaBrokers: env('KAFKA_BROKERS', 'localhost:9092').split(','),
  esUrl: env('ES_URL', 'http://localhost:9200'),
  cassandra: { contactPoints: env('CASSANDRA_CONTACT_POINTS', 'localhost').split(','), keyspace: 'twitter' },
  topics: { tweets: 'tweets', engagements: 'engagements' },
  partitions: num('KAFKA_PARTITIONS', 6),
  feed: {
    celebrityFollowers: num('CELEBRITY_FOLLOWERS', 1_000_000), // at/above: fan-out on READ (pull)
    timelineSize: 800,                    // tweets kept per home timeline (Redis)
    pageSize: 20,
    rebuildDays: 3,                       // feed-gap fallback: pull this far back
    forYouCandidates: 300,
  },
  likeShards: num('LIKE_SHARDS', 16),
  notifications: { digestMs: num('DIGEST_MS', 60_000) },   // low-priority events are batched this long
  trends: { windowMinutes: 15 },
};
