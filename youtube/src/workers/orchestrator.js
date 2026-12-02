// Upload processing: ObjectCreated -> dedup -> transcode plan -> finalize.
//
//   1. hash      SHA-256 of the file: an exact re-upload points at the existing asset (no work at all)
//   2. Content ID perceptual fingerprint (16x9 grayscale thumbnail every 2 s): a re-encoded / rescaled copy of
//                an existing video is detected and reuses its encodes ("duplicate_of")
//   3. plan      new asset -> one task per ladder rung (<= source height) + storyboard -> task queue
//   4. finalize  every task DONE -> static master.m3u8 -> asset READY -> its videos are published
//                (catalog-events VIDEO_PUBLISHED: search index, subscriber feeds)
//   sweeper      tasks whose encoder died (lease expired) are re-queued, max 3 attempts
import { createHash, randomBytes } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { config } from '../shared/config.js';
import { consume, createPg, createS3, outbox, retry, s3Download, s3Put, withTx } from '../shared/clients.js';
import { probe, run } from '../shared/media.js';
import { FP_H, FP_W, masterPlaylist, similarity } from '../shared/rules.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1 FROM assets LIMIT 1'));
const s3 = createS3();
const E = config.encoding;
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), '[orchestrator]', ...a);

const sha256 = (file) => new Promise((resolve, reject) => {
  const h = createHash('sha256');
  createReadStream(file).on('data', (d) => h.update(d)).on('end', () => resolve(h.digest('hex'))).on('error', reject);
});
/** One 16x9 grayscale thumbnail every N seconds (base64 per frame). */
async function fingerprint(file) {
  const raw = await run('ffmpeg', ['-hide_banner', '-loglevel', 'error', '-i', file, '-vf', `fps=1/${config.dedup.frameEverySeconds},scale=${FP_W}:${FP_H}:flags=area,format=gray`, '-f', 'rawvideo', '-']);
  const out = [];
  for (let i = 0, n = FP_W * FP_H; i + n <= raw.length; i += n) out.push(raw.subarray(i, i + n).toString('base64'));
  return out;
}

async function publish(c, assetId) {
  const vids = (await c.query(`UPDATE videos SET status = 'READY', published_at = COALESCE(published_at, now()), manifest_path = $2
     WHERE asset_id = $1 AND status = 'PROCESSING' RETURNING video_id`, [assetId, `${assetId}/master.m3u8`])).rows;
  for (const v of vids) await outbox(c, config.topics.catalog, v.video_id, { type: 'VIDEO_PUBLISHED', video_id: v.video_id });
  return vids.length;
}

async function onObject(e) {
  const videoId = e.key.split('/')[0];
  const v = (await pool.query(`UPDATE videos SET status = 'PROCESSING' WHERE video_id = $1 AND status = 'UPLOADING' RETURNING *`, [videoId])).rows[0];
  if (!v) return; // unknown key or already processing (redelivery)
  await pool.query('UPDATE uploads SET received_at = now() WHERE video_id = $1', [videoId]);
  const dir = await mkdtemp(join(tmpdir(), 'ingest-'));
  try {
    const src = join(dir, 'source');
    await s3Download(s3, config.s3.uploads, e.key, src);
    const hash = await sha256(src);
    // 1. exact duplicate
    const same = (await pool.query('SELECT * FROM assets WHERE sha256 = $1', [hash])).rows[0];
    let match = same ? { asset: same, how: 'exact', score: 1 } : null;
    const info = await probe(src);
    if (!info.video) throw new Error('no video stream');
    const fp = await fingerprint(src);
    // 2. perceptual duplicate among assets of about the same length
    if (!match) {
      const cands = (await pool.query(`SELECT * FROM assets WHERE status <> 'FAILED' AND abs(duration_s - $1) <= 1.5`, [info.duration])).rows;
      for (const a of cands) {
        const s = similarity(fp, a.fingerprint, config.dedup.maxDistance);
        if (s >= config.dedup.similarity && (!match || s > match.score)) match = { asset: a, how: 'perceptual', score: s };
      }
    }
    if (match) {
      const orig = (await pool.query('SELECT video_id FROM videos WHERE asset_id = $1 ORDER BY created_at LIMIT 1', [match.asset.asset_id])).rows[0];
      await withTx(pool, async (c) => {
        await c.query('UPDATE videos SET asset_id = $2, duplicate_of = $3, dedup = $4 WHERE video_id = $1',
          [videoId, match.asset.asset_id, orig?.video_id ?? null, { how: match.how, similarity: Number(match.score.toFixed(3)), frames: fp.length }]);
        if (match.asset.status === 'READY') await publish(c, match.asset.asset_id); // else published when that asset finishes
      });
      log(`${videoId}: ${match.how} duplicate of ${orig?.video_id} (similarity ${match.score.toFixed(3)}) -> reuses asset ${match.asset.asset_id}, nothing encoded`);
      return;
    }
    // 3. new asset -> plan
    const assetId = `ast_${randomBytes(6).toString('hex')}`;
    const rungs = E.ladder.filter((r) => r.height <= info.video.height);
    await withTx(pool, async (c) => {
      await c.query(`INSERT INTO assets (asset_id, sha256, fingerprint, duration_s, height, source_key, status, renditions) VALUES ($1, $2, $3, $4, $5, $6, 'PROCESSING', $7)`,
        [assetId, hash, JSON.stringify(fp), info.duration, info.video.height, e.key, JSON.stringify(rungs)]);
      await c.query('UPDATE videos SET asset_id = $2 WHERE video_id = $1', [videoId, assetId]);
      const tasks = [...rungs.map((r) => ({ kind: 'RENDITION', rendition: r.name })), { kind: 'STORYBOARD' }];
      for (const t of tasks) {
        const tid = `${assetId}:${t.rendition ?? 'storyboard'}`;
        await c.query(`INSERT INTO encode_tasks (task_id, asset_id, kind, rendition, status) VALUES ($1, $2, $3, $4, 'PENDING')`, [tid, assetId, t.kind, t.rendition ?? null]);
      }
      await c.query(`SELECT pg_notify('encode_tasks', $1)`, [assetId]); // wake idle encoders (delivered at commit)
    });
    log(`${videoId}: new asset ${assetId} (${info.duration.toFixed(1)} s ${info.video.height}p, ${fp.length} fingerprint frames) -> ${rungs.length} renditions + storyboard`);
  } catch (err) {
    await pool.query(`UPDATE videos SET status = 'FAILED' WHERE video_id = $1`, [videoId]);
    log(`${videoId} FAILED: ${err.message}`);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

async function maybeFinalize(assetId) {
  const r = await withTx(pool, async (c) => {
    const a = (await c.query(`SELECT * FROM assets WHERE asset_id = $1 AND status = 'PROCESSING' FOR UPDATE`, [assetId])).rows[0];
    if (!a) return null;
    const tasks = (await c.query('SELECT * FROM encode_tasks WHERE asset_id = $1', [assetId])).rows;
    if (tasks.some((t) => t.status !== 'DONE')) return null;
    await s3Put(s3, config.s3.media, `${assetId}/master.m3u8`, masterPlaylist(a.renditions), 'application/vnd.apple.mpegurl');
    const sb = tasks.find((t) => t.kind === 'STORYBOARD').output;
    await c.query(`UPDATE assets SET status = 'READY', ready_at = now(), storyboard = $2 WHERE asset_id = $1`, [assetId, sb]);
    const n = await publish(c, assetId);
    return { tasks: tasks.length, cpu: tasks.reduce((s, t) => s + (t.encode_ms ?? 0), 0), wall: Date.now() - new Date(a.created_at).getTime(), videos: n };
  });
  if (r) log(`${assetId} READY: ${r.tasks} tasks, ${(r.cpu / 1000).toFixed(1)} s encoding in ${(r.wall / 1000).toFixed(1)} s wall, ${r.videos} video(s) published`);
}

async function requeue(c, t, reason) {
  if (t.attempts >= E.maxAttempts) {
    await c.query(`UPDATE encode_tasks SET status = 'FAILED', error = $2 WHERE task_id = $1`, [t.task_id, reason]);
    await c.query(`UPDATE assets SET status = 'FAILED', error = $2 WHERE asset_id = $1`, [t.asset_id, reason]);
    await c.query(`UPDATE videos SET status = 'FAILED' WHERE asset_id = $1 AND status = 'PROCESSING'`, [t.asset_id]);
    return;
  }
  await c.query(`UPDATE encode_tasks SET status = 'PENDING', lease_until = NULL, error = $2, updated_at = now() WHERE task_id = $1`, [t.task_id, reason]);
  await c.query(`SELECT pg_notify('encode_tasks', $1)`, [t.asset_id]);
  log(`requeued ${t.task_id} (${reason})`);
}
setInterval(async () => {
  try {
    // Leases that expire are re-claimed by encoders directly; out of attempts -> give up on the asset.
    for (const t of (await pool.query(`SELECT * FROM encode_tasks WHERE status = 'RUNNING' AND lease_until < now() AND attempts >= $1 LIMIT 20`, [E.maxAttempts])).rows) {
      await withTx(pool, (c) => requeue(c, t, `lease expired on ${t.worker} (attempt ${t.attempts})`));
    }
    for (const a of (await pool.query(`SELECT a.asset_id FROM assets a WHERE a.status = 'PROCESSING' AND NOT EXISTS (SELECT 1 FROM encode_tasks t WHERE t.asset_id = a.asset_id AND t.status <> 'DONE')`)).rows) await maybeFinalize(a.asset_id);
  } catch (err) { console.error('[orchestrator] sweeper', err.message); }
}, 3000).unref();

await consume('orchestrator', [config.topics.storage, config.topics.results], async (e) => {
  if (e.type === 'ObjectCreated') await onObject(e);
  else if (e.type === 'TASK_DONE') await maybeFinalize(e.asset_id);
  else if (e.type === 'TASK_FAILED') {
    await withTx(pool, async (c) => {
      const t = (await c.query(`SELECT * FROM encode_tasks WHERE task_id = $1 AND status = 'FAILED' FOR UPDATE`, [e.task_id])).rows[0];
      if (t) await requeue(c, t, t.error ?? 'failed');
    });
  }
}, { concurrency: 3 });
log('consuming', config.topics.storage, config.topics.results);
