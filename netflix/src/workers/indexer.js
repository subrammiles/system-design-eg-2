// Search indexer: catalog-events -> Elasticsearch documents (+ cache invalidation).
//   VIDEO_UPSERTED  title metadata / availability changed -> re-project that title
//   MEDIA_READY     an encode finished -> every title using that asset becomes searchable/playable
import { config } from '../shared/config.js';
import { consume, createPg, createRedis, es, retry } from '../shared/clients.js';
import { INDEX, project } from '../shared/catalog.js';

const pool = createPg(3);
await retry('postgres', () => pool.query('SELECT 1 FROM videos LIMIT 1'));
const redis = createRedis();
await retry('elasticsearch', () => es('GET', `/${INDEX}/_count`));
const stats = { projected: 0, removed: 0 };

async function reproject(videoId) {
  if (await project(pool, videoId)) stats.projected++; else stats.removed++;
  await redis.del(`video:${videoId}`);
}
await consume('indexer', [config.topics.catalog], async (e) => {
  if (e.type === 'VIDEO_UPSERTED') await reproject(e.video_id);
  if (e.type === 'MEDIA_READY') {
    await redis.del(`mediainfo:${e.media_id}`);
    const vids = (await pool.query('UPDATE videos SET version = version + 1 WHERE media_id = $1 RETURNING video_id', [e.media_id])).rows;
    for (const v of vids) await reproject(v.video_id);
  }
}, { concurrency: 3 });
setInterval(() => console.log('[indexer]', JSON.stringify(stats)), 60_000).unref();
console.log('[indexer] consuming', config.topics.catalog);
