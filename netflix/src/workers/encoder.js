// Encoder fleet (run N; Kafka consumer group 'encoders' spreads the task partitions).
//
// Per task: LEASE it (conditional update, so a redelivered task is never encoded twice at once)
//   -> fetch input from object storage -> FFmpeg -> INSPECTION (ffprobe: codec, resolution,
//   duration must match - catches truncated / broken outputs) -> ENCRYPT every segment
//   (AES-128, the title's content key) -> upload -> DONE + encode-results event.
//
//   VIDEO   one 8 s chunk -> one ladder rung, HLS segments of 4 s. No B-frames and a fixed GOP so
//           chunks encoded on different machines butt together exactly (output_ts_offset = chunk start).
//   AUDIO   one language track for the WHOLE title (AAC priming at every chunk would click/overlap).
//   THUMBS  poster + trick-play sprite (one tile every 4 s).
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { config } from '../shared/config.js';
import { consume, createPg, createProducer, createRedis, createS3, retry, s3Download, s3Put, tracer } from '../shared/clients.js';
import { ffmpeg, probe } from '../shared/media.js';
import { encryptSegment, unwrapKey } from '../shared/rules.js';

const pool = createPg(4);
await retry('postgres', () => pool.query('SELECT 1 FROM encode_tasks LIMIT 1'));
const redis = createRedis();
const s3 = createS3();
const producer = await createProducer();
const trace = tracer(redis, `encoder(${config.instanceId})`);
const E = config.encoding;
const keys = new Map();
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), `[encoder ${config.instanceId}]`, ...a);

async function contentKey(m) {
  if (!keys.has(m.key_id)) {
    const k = (await pool.query('SELECT wrapped, iv FROM content_keys WHERE key_id = $1', [m.key_id])).rows[0];
    keys.set(m.key_id, { key: unwrapKey(k.wrapped, config.kek), iv: k.iv });
  }
  return keys.get(m.key_id);
}

/** Parse an HLS playlist FFmpeg wrote: [{file, duration}] */
async function hlsSegments(dir, playlist) {
  const lines = (await readFile(join(dir, playlist), 'utf8')).split('\n');
  const out = [];
  for (let i = 0; i < lines.length; i++) if (lines[i].startsWith('#EXTINF:')) out.push({ file: lines[i + 1].trim(), duration: Number(lines[i].slice(8).split(',')[0]) });
  return out;
}

/** Encrypt + upload segments; returns the output description stored on the task. */
async function publishSegments(dir, segs, m, prefix) {
  const { key, iv } = await contentKey(m);
  const out = [];
  for (const s of segs) {
    const enc = encryptSegment(await readFile(join(dir, s.file)), key, iv);
    const path = `${m.media_id}/${prefix}${s.file}`;
    await s3Put(s3, config.s3.media, path, enc, 'video/MP2T');
    out.push({ path, duration: Number(s.duration.toFixed(3)), bytes: enc.length });
  }
  return out;
}

function inspect(cond, what) { if (!cond) throw new Error(`inspection failed: ${what}`); }

async function encodeVideo(t, m, dir) {
  const ch = m.chunks.find((c) => c.n === t.chunk);
  const rung = E.ladder.find((r) => r.name === t.rendition);
  const src = join(dir, 'chunk.mp4');
  await s3Download(s3, config.s3.mezzanine, `${m.media_id}/chunks/${String(t.chunk).padStart(3, '0')}.mp4`, src);
  const name = String(t.chunk).padStart(3, '0');
  await ffmpeg(['-i', src, '-an', '-vf', `scale=-2:${rung.height}`, '-c:v', 'libx264', '-preset', 'veryfast', '-threads', String(E.threads),
    '-bf', '0', '-g', '50', '-keyint_min', '50', '-sc_threshold', '0', '-b:v', `${rung.kbps}k`, '-maxrate', `${Math.round(rung.kbps * 1.1)}k`, '-bufsize', `${rung.kbps * 2}k`,
    '-output_ts_offset', String(ch.start), '-f', 'hls', '-hls_time', String(E.segmentSeconds), '-hls_playlist_type', 'vod',
    '-hls_segment_filename', join(dir, `${name}_%02d.ts`), join(dir, 'out.m3u8')]);
  const segs = await hlsSegments(dir, 'out.m3u8');
  // Inspection: right resolution and codec, and no frames lost.
  const p = await probe(join(dir, segs[0].file));
  const total = segs.reduce((s, x) => s + x.duration, 0);
  inspect(p.video?.codec === 'h264' && p.video.height === rung.height, `expected h264 ${rung.height}p, got ${p.video?.codec} ${p.video?.height}p`);
  inspect(Math.abs(total - ch.duration) < 0.15, `duration ${total.toFixed(2)} s vs chunk ${ch.duration} s`);
  return { segments: await publishSegments(dir, segs, m, `v/${rung.name}/`) };
}

async function encodeAudio(t, m, dir) {
  const track = m.audio_tracks.find((a) => a.lang === t.lang);
  const src = join(dir, 'mezzanine.mp4');
  await s3Download(s3, config.s3.mezzanine, m.source_key, src);
  await ffmpeg(['-i', src, '-map', `0:a:${track.index}`, '-vn', '-c:a', 'aac', '-b:a', `${E.audioKbps}k`, '-ac', '2',
    '-f', 'hls', '-hls_time', String(E.segmentSeconds), '-hls_playlist_type', 'vod', '-hls_segment_filename', join(dir, 'a_%02d.ts'), join(dir, 'out.m3u8')]);
  const segs = await hlsSegments(dir, 'out.m3u8');
  const total = segs.reduce((s, x) => s + x.duration, 0);
  inspect(Math.abs(total - Number(m.duration_s)) < 0.3, `audio ${total.toFixed(2)} s vs title ${m.duration_s} s`);
  return { segments: await publishSegments(dir, segs, m, `a/${t.lang}/`) };
}

async function encodeThumbs(t, m, dir) {
  const src = join(dir, 'mezzanine.mp4');
  await s3Download(s3, config.s3.mezzanine, m.source_key, src);
  await ffmpeg(['-ss', String(Number(m.duration_s) * 0.25), '-i', src, '-frames:v', '1', '-vf', 'scale=640:-2', join(dir, 'poster.jpg')]);
  const tiles = Math.ceil(Number(m.duration_s) / 4);
  await ffmpeg(['-i', src, '-vf', `fps=1/4,scale=160:-2,tile=${Math.min(tiles, 10)}x${Math.ceil(tiles / 10)}`, '-frames:v', '1', join(dir, 'sprite.jpg')]);
  for (const f of ['poster.jpg', 'sprite.jpg']) await s3Put(s3, config.s3.media, `${m.media_id}/img/${f}`, await readFile(join(dir, f)), 'image/jpeg');
  return { poster: `${m.media_id}/img/poster.jpg`, sprite: `${m.media_id}/img/sprite.jpg`, tiles };
}

await consume('encoders', [config.topics.tasks], async (e, { heartbeat }) => {
  const t = (await pool.query(
    `UPDATE encode_tasks SET status = 'RUNNING', attempts = attempts + 1, worker = $2, lease_until = now() + ($3 || ' seconds')::interval, updated_at = now()
      WHERE task_id = $1 AND (status = 'PENDING' OR (status = 'RUNNING' AND lease_until < now())) RETURNING *`,
    [e.task_id, config.instanceId, String(E.leaseSeconds)])).rows[0];
  if (!t) return; // someone else holds it, or it's done
  if (await redis.getdel('chaos:encoder:crash_next')) {
    log(`CHAOS: crashing while holding ${t.task_id}`);
    process.exit(1); // the lease expires, the orchestrator re-queues it, another encoder picks it up
  }
  const m = (await pool.query('SELECT * FROM media WHERE media_id = $1', [t.media_id])).rows[0];
  const dir = await mkdtemp(join(tmpdir(), 'enc-'));
  const t0 = Date.now();
  const beat = setInterval(() => heartbeat().catch(() => {}), 5000);
  try {
    const output = t.kind === 'VIDEO' ? await encodeVideo(t, m, dir) : t.kind === 'AUDIO' ? await encodeAudio(t, m, dir) : await encodeThumbs(t, m, dir);
    const ms = Date.now() - t0;
    const ok = await pool.query(`UPDATE encode_tasks SET status = 'DONE', output = $2, encode_ms = $3, error = NULL, updated_at = now() WHERE task_id = $1 AND worker = $4 AND status = 'RUNNING'`,
      [t.task_id, output, ms, config.instanceId]);
    if (ok.rowCount) await producer.send(config.topics.results, t.media_id, { type: 'TASK_DONE', task_id: t.task_id, media_id: t.media_id });
    await trace(t.media_id, 'task.done', { task: t.task_id, worker: config.instanceId, ms, attempt: t.attempts });
  } catch (err) {
    log(`${t.task_id} failed: ${err.message}`);
    await pool.query(`UPDATE encode_tasks SET status = 'FAILED', error = $2, updated_at = now() WHERE task_id = $1`, [t.task_id, err.message.slice(0, 500)]);
    await producer.send(config.topics.results, t.media_id, { type: 'TASK_FAILED', task_id: t.task_id, media_id: t.media_id });
  } finally {
    clearInterval(beat);
    await rm(dir, { recursive: true, force: true });
  }
}, { concurrency: 2 });
log('ready');
