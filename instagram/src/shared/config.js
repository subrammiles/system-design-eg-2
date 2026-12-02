const env = (k, d) => process.env[k] ?? d;
const num = (k, d) => Number(env(k, d));

export const config = {
  port: num('PORT', 3000),
  authSecret: env('AUTH_SECRET', 'dev-only-auth-secret'),
  databaseUrl: env('DATABASE_URL', 'postgres://ig:ig@localhost:5432/instagram'),
  redisUrl: env('REDIS_URL', 'redis://localhost:6379'),
  kafkaBrokers: env('KAFKA_BROKERS', 'localhost:9092').split(','),
  s3: { endpoint: env('S3_ENDPOINT', 'http://localhost:9090'), uploads: 'uploads', media: 'media' },
  cdnUrl: env('CDN_URL', 'http://localhost:8311'),
  topics: { media: 'media-uploaded', posts: 'posts' },
  partitions: num('KAFKA_PARTITIONS', 6),
  // image variants produced for every upload (served by the CDN); the client picks by screen size
  variants: [{ name: 'thumb', width: 150 }, { name: 'medium', width: 640 }, { name: 'full', width: 1080 }],
  feed: { celebrityFollowers: num('CELEBRITY_FOLLOWERS', 1_000_000), size: 500, pageSize: 10, fullLoad: 5, prefetch: 3 },
  stories: { ttlSeconds: num('STORY_TTL_S', 24 * 3600) },
  likeShards: 16,
  recs: { everyMs: num('RECS_EVERY_MS', 3600_000), dims: 8, epochs: 300 },
};
