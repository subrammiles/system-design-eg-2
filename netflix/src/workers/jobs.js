// Background jobs.
//   outbox relay        PostgreSQL outbox -> Kafka (single leader via advisory lock; LISTEN/NOTIFY wake-up)
//   licensing windows   when a title's window opens/closes in some country, re-project it for search
//   Open Connect fill   PREFILL_REQUESTED / MEDIA_READY of a prefill title -> request every segment
//                       through every edge, so the cache is warm before the launch ("fill window",
//                       off-peak in production; here on demand)
import { config } from '../shared/config.js';
import { consume, createPg, createProducer, outbox, retry, sleep, withTx } from '../shared/clients.js';
import { signCdnPath } from '../shared/rules.js';
import Redis from 'ioredis';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1 FROM outbox LIMIT 1'));
const producer = await createProducer();
const redis = new Redis(config.redisUrl);
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);

// ---------------------------------------------------------------- outbox relay
(async () => {
  const session = await pool.connect();
  while (!(await session.query('SELECT pg_try_advisory_lock(4242) AS ok')).rows[0].ok) await sleep(2000);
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
        for (const r of rows) (byTopic.get(r.topic) ?? byTopic.set(r.topic, []).get(r.topic)).push({ key: r.key, value: JSON.stringify(r.payload), headers: r.trace_id ? { trace_id: r.trace_id } : {} });
        await producer.raw.sendBatch({ topicMessages: [...byTopic].map(([topic, messages]) => ({ topic, messages })) });
        await c.query('DELETE FROM outbox WHERE id = ANY($1)', [rows.map((r) => r.id)]);
        return rows.length;
      });
      if (!n) await new Promise((r) => { wake = r; setTimeout(r, 1000); });
    } catch (e) { console.error('[outbox]', e.message); await sleep(1000); }
  }
})();

// ---------------------------------------------------------------- licensing windows opening / closing
let last = new Date();
setInterval(async () => {
  try {
    const now = new Date();
    const { rows } = await pool.query(`SELECT DISTINCT video_id FROM content_availability
       WHERE (available_from > $1 AND available_from <= $2) OR (available_to > $1 AND available_to <= $2)`, [last, now]);
    last = now;
    if (rows.length) await withTx(pool, async (c) => { for (const r of rows) await outbox(c, config.topics.catalog, r.video_id, { type: 'VIDEO_UPSERTED', video_id: r.video_id, reason: 'window' }); });
    if (rows.length) log(`[windows] ${rows.length} title(s) changed availability -> re-indexed`);
  } catch (e) { console.error('[windows]', e.message); }
}, 5000).unref();

// ---------------------------------------------------------------- Open Connect prefill
async function prefill(videoId) {
  const v = (await pool.query(`SELECT v.video_id, v.title, v.media_id, m.subtitle_langs FROM videos v JOIN media m USING (media_id) WHERE v.video_id = $1 AND m.status = 'READY'`, [videoId])).rows[0];
  if (!v) return;
  const paths = (await pool.query('SELECT path FROM media_segments WHERE media_id = $1', [v.media_id])).rows.map((r) => r.path);
  paths.push(...v.subtitle_langs.map((l) => `${v.media_id}/subs/${l}.vtt`));
  const exp = Math.floor(Date.now() / 1000) + 3600;
  const t0 = Date.now();
  const result = {};
  for (const e of config.edges) {
    let filled = 0; let bytes = 0;
    for (let i = 0; i < paths.length; i += 8) {
      await Promise.all(paths.slice(i, i + 8).map(async (p) => {
        const r = await fetch(`${e.internal}${signCdnPath(`/media/${p}`, exp, config.cdnSecret)}`);
        bytes += (await r.arrayBuffer()).byteLength;
        if (r.ok) filled++;
      }));
    }
    result[e.id] = { objects: filled, bytes };
  }
  await redis.set(`prefill:${videoId}`, JSON.stringify({ ...result, ms: Date.now() - t0, at: Date.now() }), 'EX', 86400);
  log(`[prefill] "${v.title}": ${paths.length} objects pushed to ${config.edges.map((e) => e.id).join(', ')} in ${Date.now() - t0} ms`);
}
await consume('prefill', [config.topics.catalog], async (e) => {
  if (e.type === 'PREFILL_REQUESTED') await prefill(e.video_id);
  if (e.type === 'MEDIA_READY') {
    for (const v of (await pool.query('SELECT video_id FROM videos WHERE media_id = $1 AND prefill', [e.media_id])).rows) await prefill(v.video_id);
  }
});
log('[jobs] outbox relay, licensing windows, Open Connect prefill');
