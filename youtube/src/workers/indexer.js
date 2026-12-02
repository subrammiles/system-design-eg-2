// CDC consumer: catalog-events -> Elasticsearch documents + metadata cache invalidation.
// Videos change in PostgreSQL (the source of truth) and announce it through the outbox; this keeps
// the search index and every cache layer (Redis replicas + each API's in-process L1) in sync.
import { config } from '../shared/config.js';
import { consume, createPg, createRedis, es, retry } from '../shared/clients.js';
import { INDEX, project } from '../shared/catalog.js';

const pool = createPg(3);
await retry('postgres', () => pool.query('SELECT 1 FROM videos LIMIT 1'));
const redis = createRedis();
await retry('elasticsearch', () => es('GET', `/${INDEX}/_count`));
await consume('indexer', [config.topics.catalog], async (e) => {
  if (!['VIDEO_PUBLISHED', 'VIDEO_UPDATED', 'VIDEO_STATS', 'VIDEO_PROMOTED', 'LIVE_STARTED', 'LIVE_ENDED'].includes(e.type)) return;
  await project(pool, e.video_id);
  if (e.type !== 'VIDEO_STATS') {
    await redis.del(...Array.from({ length: config.hot.metaReplicas }, (_, r) => `meta:${e.video_id}:${r}`));
    await redis.publish('meta-invalidate', e.video_id);
  }
}, { concurrency: 3 });
console.log('[indexer] consuming', config.topics.catalog);
