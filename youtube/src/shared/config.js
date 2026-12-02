const env = (k, d) => process.env[k] ?? d;
const num = (k, d) => Number(env(k, d));

export const config = {
  port: num('PORT', 3000),
  instanceId: env('INSTANCE_ID', `${process.env.HOSTNAME ?? 'local'}-${process.pid}`),
  authSecret: env('AUTH_SECRET', 'dev-only-auth-secret'),
  uploadSecret: env('UPLOAD_SECRET', 'dev-only-upload-secret'),   // shared with the storage gateway (signed PUT URLs)
  adminKey: env('ADMIN_KEY', 'dev-admin-key'),
  databaseUrl: env('DATABASE_URL', 'postgres://yt:yt@localhost:5432/youtube'),
  redisUrl: env('REDIS_URL', 'redis://localhost:6379'),
  kafkaBrokers: env('KAFKA_BROKERS', 'localhost:9092').split(','),
  esUrl: env('ES_URL', 'http://localhost:9200'),
  s3: { endpoint: env('S3_ENDPOINT', 'http://localhost:9090'), uploads: 'uploads', media: 'media' },
  publicStorageUrl: env('PUBLIC_STORAGE_URL', 'http://localhost:8193'),  // where clients PUT uploads
  origin: { internal: env('ORIGIN_INTERNAL', 'http://localhost:8194'), public: env('ORIGIN_PUBLIC', 'http://localhost:8194') },
  edges: JSON.parse(env('EDGES', JSON.stringify([
    { id: 'in', region: 'asia', internal: 'http://localhost:8191', public: 'http://localhost:8191' },
    { id: 'us', region: 'america', internal: 'http://localhost:8192', public: 'http://localhost:8192' },
  ]))),

  topics: {
    storage: 'storage-events',     // key object key   "S3 event notifications": ObjectCreated
    results: 'encode-results',     // key asset_id
    catalog: 'catalog-events',     // key video_id     CDC of videos -> search index, caches, feeds, edge push
    engagement: 'engagement',      // key video_id     pre-aggregated view/like deltas from the API instances
    live: 'live-events',           // key stream_id    start/stop commands for the ingest servers
  },
  partitions: num('KAFKA_PARTITIONS', 6),

  encoding: {
    segmentSeconds: 4,
    ladder: [
      { name: '240p', height: 240, kbps: 400 },
      { name: '360p', height: 360, kbps: 700 },
      { name: '480p', height: 480, kbps: 1200 },
      { name: '720p', height: 720, kbps: 2500 },
    ],
    leaseSeconds: num('TASK_LEASE_SECONDS', 60),
    maxAttempts: 3,
    threads: num('FFMPEG_THREADS', 2),
  },
  dedup: { similarity: num('DEDUP_SIMILARITY', 0.9), maxDistance: 6, frameEverySeconds: 2 },
  counters: {
    apiFlushMs: num('COUNTER_FLUSH_MS', 1000),     // API instances pre-aggregate in memory, flush deltas to Kafka
    dbFlushMs: num('COUNTER_DB_FLUSH_MS', 2000),   // aggregator: one batched UPDATE for all changed videos
    viewDedupS: num('VIEW_DEDUP_S', 3600),          // one counted view per viewer per video per hour
  },
  hot: { viewsPerHour: num('HOT_VIEWS_PER_HOUR', 1000), metaReplicas: 4 },
  feed: { fanoutLimit: num('FANOUT_LIMIT', 1000) },   // channels with more subscribers: fan-out on READ
  live: {
    ports: env('LIVE_PORTS', '1935,1936,1937').split(',').map(Number),
    publicRtmpHost: env('PUBLIC_RTMP_HOST', 'localhost'),
    segmentSeconds: 2,
    windowSegments: 6,                               // sliding window in live.m3u8
    ladder: [{ name: '480p', height: 480, kbps: 1000 }, { name: '240p', height: 240, kbps: 400 }],
  },
};
