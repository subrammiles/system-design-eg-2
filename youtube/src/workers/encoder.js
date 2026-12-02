// Encoder fleet (run N - "encoding workers scale with uploads"). Each task is one ladder rung of one
// asset, or the storyboard; idle workers pull them, so one upload's tasks run on several workers at once.
//   RENDITION   FFmpeg -> H.264 + AAC HLS, 4 s segments, playlist with RELATIVE segment URIs
//               (the same files are served by any tier: edge or origin)
//   STORYBOARD  poster + ONE sprite image (a tile every 2 s) + a WebVTT index of tile offsets:
//               scrubbing previews cost 1 request instead of one per thumbnail
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { config } from '../shared/config.js';
import { createPg, createProducer, createS3, retry, s3Download, s3Put } from '../shared/clients.js';
import { ffmpeg, probe } from '../shared/media.js';
import { storyboardVtt } from '../shared/rules.js';

const pool = createPg(4);
await retry('postgres', () => pool.query('SELECT 1 FROM encode_tasks LIMIT 1'));
const s3 = createS3();
const producer = await createProducer();
const E = config.encoding;
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), `[encoder ${config.instanceId}]`, ...a);

async function rendition(t, a, dir, src) {
  const r = E.ladder.find((x) => x.name === t.rendition);
  await ffmpeg(['-i', src, '-map', '0:v:0', '-map', '0:a:0?', '-vf', `scale=-2:${r.height}`, '-c:v', 'libx264', '-preset', 'veryfast', '-threads', String(E.threads),
    '-b:v', `${r.kbps}k`, '-maxrate', `${Math.round(r.kbps * 1.1)}k`, '-bufsize', `${r.kbps * 2}k`, '-g', '48', '-keyint_min', '48', '-sc_threshold', '0',
    '-c:a', 'aac', '-b:a', '128k', '-ac', '2', '-f', 'hls', '-hls_time', String(E.segmentSeconds), '-hls_playlist_type', 'vod',
    '-hls_segment_filename', join(dir, 'seg_%03d.ts'), join(dir, 'index.m3u8')]);
  const playlist = await readFile(join(dir, 'index.m3u8'), 'utf8');
  const segs = playlist.split('\n').filter((l) => l.endsWith('.ts'));
  const p = await probe(join(dir, segs[0]));
  if (p.video?.height !== r.height) throw new Error(`inspection: expected ${r.height}p, got ${p.video?.height}p`);
  let bytes = 0;
  for (const s of segs) {
    const b = await readFile(join(dir, s));
    bytes += b.length;
    await s3Put(s3, config.s3.media, `${a.asset_id}/${r.name}/${s}`, b, 'video/MP2T');
  }
  await s3Put(s3, config.s3.media, `${a.asset_id}/${r.name}/index.m3u8`, playlist, 'application/vnd.apple.mpegurl');
  return { segments: segs.length, bytes };
}

async function storyboard(t, a, dir, src) {
  const every = 2; const cols = 10; const tileW = 160; const tileH = 90;
  const tiles = Math.ceil(Number(a.duration_s) / every);
  await ffmpeg(['-ss', String(Number(a.duration_s) * 0.2), '-i', src, '-frames:v', '1', '-vf', 'scale=640:-2', join(dir, 'poster.jpg')]);
  await ffmpeg(['-i', src, '-vf', `fps=1/${every},scale=${tileW}:${tileH},tile=${cols}x${Math.ceil(tiles / cols)}`, '-frames:v', '1', join(dir, 'storyboard.jpg')]);
  for (const f of ['poster.jpg', 'storyboard.jpg']) await s3Put(s3, config.s3.media, `${a.asset_id}/img/${f}`, await readFile(join(dir, f)), 'image/jpeg');
  await s3Put(s3, config.s3.media, `${a.asset_id}/img/storyboard.vtt`, storyboardVtt({ duration: Number(a.duration_s), every, cols, tileW, tileH, sprite: 'storyboard.jpg' }), 'text/vtt');
  return { tiles, sprite: `${a.asset_id}/img/storyboard.jpg`, vtt: `${a.asset_id}/img/storyboard.vtt`, poster: `${a.asset_id}/img/poster.jpg` };
}

// ---------------------------------------------------------------- pull-based work queue
// Idle workers CLAIM the next task (FOR UPDATE SKIP LOCKED): no worker idles while work is queued and
// a long 720p task never blocks shorter ones behind it (a key-partitioned Kafka topic did both - see
// README). An expired lease (crashed worker) makes the task claimable again; attempts are capped.
const CLAIM = `UPDATE encode_tasks SET status = 'RUNNING', attempts = attempts + 1, worker = $1, lease_until = now() + ($2 || ' seconds')::interval, updated_at = now()
  WHERE task_id = (SELECT task_id FROM encode_tasks
                    WHERE (status = 'PENDING' OR (status = 'RUNNING' AND lease_until < now())) AND attempts < $3
                    ORDER BY updated_at FOR UPDATE SKIP LOCKED LIMIT 1)
  RETURNING *`;

async function work(t) {
  const a = (await pool.query('SELECT * FROM assets WHERE asset_id = $1', [t.asset_id])).rows[0];
  const dir = await mkdtemp(join(tmpdir(), 'enc-'));
  const t0 = Date.now();
  const lease = setInterval(() => pool.query(`UPDATE encode_tasks SET lease_until = now() + ($2 || ' seconds')::interval WHERE task_id = $1 AND worker = $3`,
    [t.task_id, String(E.leaseSeconds), config.instanceId]).catch(() => {}), (E.leaseSeconds * 1000) / 3);
  try {
    const src = join(dir, 'source');
    await s3Download(s3, config.s3.uploads, a.source_key, src);
    const output = t.kind === 'RENDITION' ? await rendition(t, a, dir, src) : await storyboard(t, a, dir, src);
    const ok = await pool.query(`UPDATE encode_tasks SET status = 'DONE', output = $2, encode_ms = $3, updated_at = now() WHERE task_id = $1 AND worker = $4 AND status = 'RUNNING'`,
      [t.task_id, output, Date.now() - t0, config.instanceId]);
    if (ok.rowCount) await producer.send(config.topics.results, t.asset_id, { type: 'TASK_DONE', task_id: t.task_id, asset_id: t.asset_id });
  } catch (err) {
    log(`${t.task_id} failed: ${err.message}`);
    await pool.query(`UPDATE encode_tasks SET status = 'FAILED', error = $2 WHERE task_id = $1`, [t.task_id, err.message.slice(0, 500)]);
    await producer.send(config.topics.results, t.asset_id, { type: 'TASK_FAILED', task_id: t.task_id, asset_id: t.asset_id });
  } finally {
    clearInterval(lease);
    await rm(dir, { recursive: true, force: true });
  }
}

const waiters = new Set();
const listener = await pool.connect();
listener.on('notification', () => { for (const w of waiters) w(); waiters.clear(); });
await listener.query('LISTEN encode_tasks');
async function slot() {
  for (;;) {
    try {
      const t = (await pool.query(CLAIM, [config.instanceId, String(E.leaseSeconds), E.maxAttempts])).rows[0];
      if (t) { await work(t); continue; }
    } catch (err) { console.error('[encoder]', err.message); }
    await new Promise((r) => { waiters.add(r); setTimeout(r, 1000); }); // NOTIFY or 1 s poll
  }
}
for (let i = 0; i < 2; i++) slot();
log('ready (2 slots)');
