// Background jobs.
//   outbox relay  PostgreSQL outbox -> Kafka (single leader, LISTEN/NOTIFY wake-up)
//   edge push     EDGE_PUSH (a video turned hot) -> fetch every object of its asset through EVERY edge,
//                 so the whole world is served from edge caches ("hot videos pushed to every edge";
//                 long-tail videos stay at the origin tier and are fetched on demand)
import { ListObjectsV2Command } from '@aws-sdk/client-s3';
import { config } from '../shared/config.js';
import { consume, createPg, createProducer, createRedis, createS3, retry, sleep, withTx } from '../shared/clients.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1 FROM outbox LIMIT 1'));
const producer = await createProducer();
const redis = createRedis();
const s3 = createS3();
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);

(async () => {
  const session = await pool.connect();
  while (!(await session.query('SELECT pg_try_advisory_lock(777) AS ok')).rows[0].ok) await sleep(2000);
  let wake = null;
  session.on('notification', () => wake?.());
  await session.query('LISTEN outbox');
  log('[outbox] leader');
  for (;;) {
    try {
      const n = await withTx(pool, async (c) => {
        const { rows } = await c.query('SELECT * FROM outbox ORDER BY id LIMIT 500 FOR UPDATE SKIP LOCKED');
        if (!rows.length) return 0;
        const byTopic = new Map();
        for (const r of rows) (byTopic.get(r.topic) ?? byTopic.set(r.topic, []).get(r.topic)).push({ key: r.key, value: JSON.stringify(r.payload) });
        await producer.raw.sendBatch({ topicMessages: [...byTopic].map(([topic, messages]) => ({ topic, messages })) });
        await c.query('DELETE FROM outbox WHERE id = ANY($1)', [rows.map((r) => r.id)]);
        return rows.length;
      });
      if (!n) await new Promise((r) => { wake = r; setTimeout(r, 1000); });
    } catch (e) { console.error('[outbox]', e.message); await sleep(1000); }
  }
})();

async function edgePush(videoId) {
  const v = (await pool.query('SELECT asset_id FROM videos WHERE video_id = $1', [videoId])).rows[0];
  if (!v?.asset_id) return;
  const keys = [];
  let token;
  do {
    const r = await s3.send(new ListObjectsV2Command({ Bucket: config.s3.media, Prefix: `${v.asset_id}/`, ContinuationToken: token }));
    keys.push(...(r.Contents ?? []).map((o) => o.Key));
    token = r.IsTruncated ? r.NextContinuationToken : undefined;
  } while (token);
  const t0 = Date.now();
  const result = {};
  for (const e of config.edges) {
    let ok = 0;
    for (let i = 0; i < keys.length; i += 8) {
      await Promise.all(keys.slice(i, i + 8).map(async (k) => { const r = await fetch(`${e.internal}/media/${k}`); await r.arrayBuffer(); if (r.ok) ok++; }));
    }
    result[e.id] = ok;
  }
  await redis.set(`edgepush:${videoId}`, JSON.stringify({ objects: keys.length, edges: result, ms: Date.now() - t0 }), 'EX', 86400);
  log(`[edge-push] ${videoId}: ${keys.length} objects pushed to ${Object.keys(result).join(', ')} in ${Date.now() - t0} ms`);
  // Only now switch playback to the edges (metadata caches are invalidated by the indexer on this event).
  await producer.send(config.topics.catalog, videoId, { type: 'VIDEO_PROMOTED', video_id: videoId });
}
await consume('edge-push', [config.topics.catalog], async (e) => { if (e.type === 'EDGE_PUSH') await edgePush(e.video_id); });
log('[jobs] outbox relay, edge push');
