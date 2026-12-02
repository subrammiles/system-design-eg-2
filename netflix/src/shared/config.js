const env = (k, d) => process.env[k] ?? d;
const num = (k, d) => Number(env(k, d));

export const config = {
  port: num('PORT', 3000),
  instanceId: env('INSTANCE_ID', `${process.env.HOSTNAME ?? 'local'}-${process.pid}`),
  authSecret: env('AUTH_SECRET', 'dev-only-auth-secret'),
  manifestSecret: env('MANIFEST_SECRET', 'dev-only-manifest-secret'),   // signs playback-session URLs
  cdnSecret: env('CDN_SECRET', 'dev-only-cdn-secret'),                  // shared with the edges (nginx secure_link)
  kek: env('KEY_ENCRYPTION_KEY', 'dev-only-kek-change-me'),             // wraps per-title content keys at rest
  adminKey: env('ADMIN_KEY', 'dev-admin-key'),
  databaseUrl: env('DATABASE_URL', 'postgres://nf:nf@localhost:5432/netflix'),
  redisUrl: env('REDIS_URL', 'redis://localhost:6379'),
  kafkaBrokers: env('KAFKA_BROKERS', 'localhost:9092').split(','),
  esUrl: env('ES_URL', 'http://localhost:9200'),
  cassandra: { contactPoints: env('CASSANDRA_CONTACT_POINTS', 'localhost').split(','), keyspace: 'netflix' },
  s3: { endpoint: env('S3_ENDPOINT', 'http://localhost:9090'), mezzanine: 'mezzanine', media: 'media' },
  recommendationsUrl: env('RECOMMENDATIONS_URL', 'http://localhost:3003'),
  publicGatewayUrl: env('PUBLIC_GATEWAY_URL', 'http://localhost:8090'),
  // CDN edges ("Open Connect appliances"). public = what clients are told; internal = for prefill/health.
  edges: JSON.parse(env('EDGES', JSON.stringify([
    { id: 'blr', region: 'south', internal: 'http://localhost:8091', public: 'http://localhost:8091' },
    { id: 'mum', region: 'west', internal: 'http://localhost:8092', public: 'http://localhost:8092' },
  ]))),

  topics: {
    uploads: 'media-uploaded',        // key media_id   upload complete -> orchestrator
    tasks: 'encode-tasks',            // key task_id    work queue for the encoder fleet
    results: 'encode-results',        // key media_id   encoder -> orchestrator (merge)
    catalog: 'catalog-events',        // key video_id   -> search index, cache invalidation, prefill
    playback: 'playback-events',      // key profile_id play starts, heartbeats (QoE + progress)
  },
  partitions: num('KAFKA_PARTITIONS', 6),

  encoding: {
    chunkSeconds: num('CHUNK_SECONDS', 8),     // mezzanine split for parallel encoding
    segmentSeconds: num('SEGMENT_SECONDS', 4), // HLS segment length
    // Bitrate ladder (H.264). Real Netflix: per-title ladders, AV1/VP9/HEVC too, up to 4K.
    ladder: [
      { name: '240p', height: 240, kbps: 400 },
      { name: '480p', height: 480, kbps: 1000 },
      { name: '720p', height: 720, kbps: 2500 },
      { name: '1080p', height: 1080, kbps: 5000 },
    ],
    audioKbps: 128,
    maxAttempts: 3,
    leaseSeconds: num('TASK_LEASE_SECONDS', 60),
    threads: num('FFMPEG_THREADS', 2),
  },
  // Subscription plans: max resolution + concurrent streams ("4K" tier = our top rung, 1080p).
  plans: {
    BASIC: { maxHeight: 480, streams: 1 },
    STANDARD: { maxHeight: 720, streams: 2 },
    PREMIUM: { maxHeight: 1080, streams: 4 },
  },
  playback: {
    sessionTtlS: num('SESSION_TTL_S', 4 * 3600),
    heartbeatTimeoutS: num('HEARTBEAT_TIMEOUT_S', 90),   // a stream without heartbeats frees its slot
    licensePerMinute: num('LICENSE_PER_MINUTE', 30),
  },
  qoe: {
    windowMs: num('QOE_WINDOW_MS', 60_000),
    rebufferThreshold: num('QOE_REBUFFER_THRESHOLD', 0.05), // >5% of watch time spent rebuffering -> degraded
    minSamples: num('QOE_MIN_SAMPLES', 5),
  },
};

export const MATURITY = ['KIDS', 'TEEN', 'ADULT'];
