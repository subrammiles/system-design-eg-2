// Encoding orchestrator ("Archer"): turns one mezzanine into a DAG of small, parallel tasks and
// stitches the results back together.
//
//   media-uploaded -> probe -> SPLIT the mezzanine into 8 s chunks (stream copy, keyframe aligned)
//                  -> content key (envelope-encrypted with the KEK)
//                  -> tasks: VIDEO (chunk x ladder rung) + AUDIO (per language track, whole title -
//                     no audio seams) + THUMBS (poster + sprite) -> encode-tasks (via outbox)
//   encode-results -> when every task is DONE: MERGE (ordered segment lists per track) -> READY
//                     -> catalog-events MEDIA_READY (search index, cache, edge prefill)
//                  -> a FAILED task is retried (max 3 attempts), then the media is FAILED
//   sweeper        -> tasks whose lease expired (encoder crashed mid-task) go back to the queue
import { randomBytes } from 'node:crypto';
import { mkdtemp, readdir, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { config } from '../shared/config.js';
import { consume, createPg, createRedis, createS3, outbox, retry, s3Download, s3Put, tracer, withTx } from '../shared/clients.js';
import { ffmpeg, probe } from '../shared/media.js';
import { newContentKey, wrapKey } from '../shared/rules.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1 FROM media LIMIT 1'));
const redis = createRedis();
const s3 = createS3();
const trace = tracer(redis, 'orchestrator');
const E = config.encoding;
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), '[orchestrator]', ...a);

async function plan(mediaId) {
  const m = (await pool.query(`UPDATE media SET status = 'PROCESSING', processing_started_at = now() WHERE media_id = $1 AND status = 'UPLOADED' RETURNING *`, [mediaId])).rows[0];
  if (!m) return; // already planned (redelivery) or unknown
  const dir = await mkdtemp(join(tmpdir(), `plan-${mediaId}-`));
  try {
    const src = join(dir, 'mezzanine.mp4');
    await s3Download(s3, config.s3.mezzanine, m.source_key, src);
    const info = await probe(src);
    if (!info.video) throw new Error('mezzanine has no video stream');
    // Split: stream copy on keyframes -> exact, lossless, fast. Each chunk is encoded independently.
    await ffmpeg(['-i', src, '-map', '0:v', '-c', 'copy', '-f', 'segment', '-segment_time', String(E.chunkSeconds), '-reset_timestamps', '1', join(dir, 'c%03d.mp4')]);
    const files = (await readdir(dir)).filter((f) => /^c\d{3}\.mp4$/.test(f)).sort();
    const chunks = [];
    let start = 0;
    for (const [n, f] of files.entries()) {
      const d = (await probe(join(dir, f))).duration;
      await s3Put(s3, config.s3.mezzanine, `${mediaId}/chunks/${String(n).padStart(3, '0')}.mp4`, await readFile(join(dir, f)), 'video/mp4');
      chunks.push({ n, start: Number(start.toFixed(3)), duration: Number(d.toFixed(3)) });
      start += d;
    }
    const rungs = E.ladder.filter((r) => r.height <= info.video.height);
    const { key, iv } = newContentKey();
    const keyId = `key_${randomBytes(6).toString('hex')}`;
    await withTx(pool, async (c) => {
      await c.query('INSERT INTO content_keys (key_id, wrapped, iv) VALUES ($1, $2, $3)', [keyId, wrapKey(key, config.kek), iv]);
      await c.query(`UPDATE media SET duration_s = $2, source_height = $3, audio_tracks = $4, renditions = $5, chunks = $6, key_id = $7 WHERE media_id = $1`,
        [mediaId, info.duration, info.video.height, JSON.stringify(info.audio.map((a) => ({ index: a.index, lang: a.lang }))), JSON.stringify(rungs), JSON.stringify(chunks), keyId]);
      const tasks = [];
      for (const ch of chunks) for (const r of rungs) tasks.push({ kind: 'VIDEO', chunk: ch.n, rendition: r.name });
      for (const a of info.audio) tasks.push({ kind: 'AUDIO', lang: a.lang });
      tasks.push({ kind: 'THUMBS' });
      for (const t of tasks) {
        const tid = `${mediaId}:${t.kind}:${t.chunk ?? t.lang ?? 'all'}:${t.rendition ?? ''}`;
        await c.query(`INSERT INTO encode_tasks (task_id, media_id, kind, chunk, rendition, lang, status) VALUES ($1, $2, $3, $4, $5, $6, 'PENDING') ON CONFLICT DO NOTHING`,
          [tid, mediaId, t.kind, t.chunk ?? null, t.rendition ?? null, t.lang ?? null]);
        await outbox(c, config.topics.tasks, tid, { type: 'ENCODE', task_id: tid, media_id: mediaId });
      }
      log(`${mediaId}: ${info.duration.toFixed(1)} s ${info.video.height}p, ${info.audio.length} audio track(s) -> ${chunks.length} chunks x ${rungs.length} rungs + ${info.audio.length} audio + thumbs = ${tasks.length} tasks`);
    });
    await trace(mediaId, 'pipeline.planned', { chunks: chunks.length, rungs: rungs.map((r) => r.name) });
  } catch (err) {
    await pool.query(`UPDATE media SET status = 'FAILED', error = $2 WHERE media_id = $1`, [mediaId, err.message]);
    log(`${mediaId} FAILED: ${err.message}`);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

async function maybeMerge(mediaId) {
  const done = await withTx(pool, async (c) => {
    const m = (await c.query(`SELECT * FROM media WHERE media_id = $1 AND status = 'PROCESSING' FOR UPDATE`, [mediaId])).rows[0];
    if (!m) return null;
    const tasks = (await c.query('SELECT * FROM encode_tasks WHERE media_id = $1', [mediaId])).rows;
    if (!tasks.length || tasks.some((t) => t.status !== 'DONE')) return null;
    // MERGE: video segments in chunk order -> one continuous track per rung; audio per language.
    const tracks = new Map();
    for (const t of tasks.filter((x) => x.kind === 'VIDEO').sort((a, b) => a.chunk - b.chunk)) {
      const k = `v:${t.rendition}`;
      if (!tracks.has(k)) tracks.set(k, []);
      tracks.get(k).push(...t.output.segments);
    }
    for (const t of tasks.filter((x) => x.kind === 'AUDIO')) tracks.set(`a:${t.lang}`, t.output.segments);
    await c.query('DELETE FROM media_segments WHERE media_id = $1', [mediaId]);
    for (const [track, segs] of tracks) {
      for (const [seq, s] of segs.entries()) {
        await c.query('INSERT INTO media_segments (media_id, track, seq, duration, path, bytes) VALUES ($1, $2, $3, $4, $5, $6)', [mediaId, track, seq, s.duration, s.path, s.bytes]);
      }
    }
    await c.query(`UPDATE media SET status = 'READY', ready_at = now() WHERE media_id = $1`, [mediaId]);
    await outbox(c, config.topics.catalog, mediaId, { type: 'MEDIA_READY', media_id: mediaId });
    const cpu = tasks.reduce((s, t) => s + (t.encode_ms ?? 0), 0);
    return { tracks: tracks.size, tasks: tasks.length, cpu, wall: Date.now() - new Date(m.processing_started_at).getTime() };
  });
  if (done) {
    log(`${mediaId} READY: ${done.tasks} tasks, ${done.tracks} tracks, encode time ${(done.cpu / 1000).toFixed(1)} s across workers in ${(done.wall / 1000).toFixed(1)} s wall`);
    await trace(mediaId, 'pipeline.ready', done);
  }
}

async function requeue(c, t, reason) {
  if (t.attempts >= E.maxAttempts) {
    await c.query(`UPDATE encode_tasks SET status = 'FAILED', error = $2, updated_at = now() WHERE task_id = $1`, [t.task_id, reason]);
    await c.query(`UPDATE media SET status = 'FAILED', error = $2 WHERE media_id = $1 AND status = 'PROCESSING'`, [t.media_id, `task ${t.task_id}: ${reason}`]);
    log(`${t.media_id} FAILED: ${t.task_id} gave up after ${t.attempts} attempts (${reason})`);
    return;
  }
  await c.query(`UPDATE encode_tasks SET status = 'PENDING', lease_until = NULL, error = $2, updated_at = now() WHERE task_id = $1`, [t.task_id, reason]);
  await outbox(c, config.topics.tasks, t.task_id, { type: 'ENCODE', task_id: t.task_id, media_id: t.media_id, retry: t.attempts });
  log(`requeued ${t.task_id} (attempt ${t.attempts} ${reason})`);
}

// Sweeper: expired leases (crashed encoder) -> re-queue; all-done-but-unmerged (lost result event) -> merge.
setInterval(async () => {
  try {
    const expired = (await pool.query(`SELECT * FROM encode_tasks WHERE status = 'RUNNING' AND lease_until < now() LIMIT 50`)).rows;
    for (const t of expired) await withTx(pool, async (c) => {
      const cur = (await c.query(`SELECT * FROM encode_tasks WHERE task_id = $1 AND status = 'RUNNING' AND lease_until < now() FOR UPDATE`, [t.task_id])).rows[0];
      if (cur) await requeue(c, cur, `lease expired on ${cur.worker}`);
    });
    const stuck = (await pool.query(`SELECT m.media_id FROM media m WHERE m.status = 'PROCESSING'
      AND NOT EXISTS (SELECT 1 FROM encode_tasks t WHERE t.media_id = m.media_id AND t.status <> 'DONE')
      AND EXISTS (SELECT 1 FROM encode_tasks t WHERE t.media_id = m.media_id)`)).rows;
    for (const s of stuck) await maybeMerge(s.media_id);
  } catch (err) { console.error('[orchestrator] sweeper', err.message); }
}, 3000).unref();

await consume('orchestrator', [config.topics.uploads, config.topics.results], async (e) => {
  if (e.type === 'MEDIA_UPLOADED') await plan(e.media_id);
  else if (e.type === 'TASK_DONE') await maybeMerge(e.media_id);
  else if (e.type === 'TASK_FAILED') {
    await withTx(pool, async (c) => {
      const t = (await c.query(`SELECT * FROM encode_tasks WHERE task_id = $1 AND status = 'FAILED' FOR UPDATE`, [e.task_id])).rows[0];
      if (t) await requeue(c, t, t.error ?? 'failed');
    });
  }
}, { concurrency: 3 });
log('consuming', config.topics.uploads, config.topics.results);
