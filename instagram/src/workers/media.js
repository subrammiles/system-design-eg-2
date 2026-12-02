// Media processing pipeline (consumer of media-uploaded; run N for throughput).
//   photo  -> 3 widths (150 / 640 / 1080, JPEG) for different screens + a BlurHash from a 32 px copy
//   video  -> H.264 MP4 at 720p and 360p (adaptive quality for reels) + poster frame + BlurHash
// Variants are written to the media bucket under immutable keys and served by the CDN.
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { config } from '../shared/config.js';
import { consume, createPg, createS3, retry, s3Download, s3Put } from '../shared/clients.js';
import { ffmpeg, probe, run } from '../shared/media.js';
import { blurhashEncode } from '../shared/rules.js';

const pool = createPg(3);
await retry('postgres', () => pool.query('SELECT 1 FROM media LIMIT 1'));
const s3 = createS3();

async function blurhashOf(file) {
  const raw = await run('ffmpeg', ['-hide_banner', '-loglevel', 'error', '-i', file, '-vf', 'scale=32:24', '-frames:v', '1', '-f', 'rawvideo', '-pix_fmt', 'rgb24', '-']);
  return blurhashEncode(raw, 32, 24, 4, 3);
}

await consume('media', [config.topics.media], async (e) => {
  const m = (await pool.query(`SELECT * FROM media WHERE media_id = $1 AND status = 'PROCESSING'`, [e.media_id])).rows[0];
  if (!m) return;
  const dir = await mkdtemp(join(tmpdir(), 'media-'));
  const t0 = Date.now();
  try {
    const src = join(dir, 'src');
    await s3Download(s3, config.s3.uploads, m.original_key, src);
    const info = await probe(src);
    if (!info.video) throw new Error('not a decodable image/video');
    const variants = {};
    let poster = src;
    if (m.kind === 'PHOTO') {
      for (const v of config.variants) {
        const out = join(dir, `${v.name}.jpg`);
        await ffmpeg(['-i', src, '-vf', `scale='min(${v.width},iw)':-2`, '-q:v', '4', '-frames:v', '1', out]);
        await s3Put(s3, config.s3.media, `${m.media_id}/${v.name}.jpg`, await readFile(out), 'image/jpeg');
        variants[v.name] = `${m.media_id}/${v.name}.jpg`;
      }
      poster = join(dir, 'thumb.jpg');
    } else {
      for (const [name, h, kbps] of [['720p', 720, 2000], ['360p', 360, 700]]) {
        const out = join(dir, `${name}.mp4`);
        await ffmpeg(['-i', src, '-vf', `scale=-2:${Math.min(h, info.video.height)}`, '-c:v', 'libx264', '-preset', 'veryfast', '-b:v', `${kbps}k`, '-c:a', 'aac', '-movflags', '+faststart', out]);
        await s3Put(s3, config.s3.media, `${m.media_id}/${name}.mp4`, await readFile(out), 'video/mp4');
        variants[name] = `${m.media_id}/${name}.mp4`;
      }
      poster = join(dir, 'poster.jpg');
      await ffmpeg(['-i', src, '-frames:v', '1', '-vf', 'scale=640:-2', poster]);
      await s3Put(s3, config.s3.media, `${m.media_id}/poster.jpg`, await readFile(poster), 'image/jpeg');
      variants.thumb = `${m.media_id}/poster.jpg`;
    }
    const hash = await blurhashOf(poster);
    await pool.query(`UPDATE media SET status = 'READY', variants = $2, blurhash = $3, width = $4, height = $5, ready_at = now() WHERE media_id = $1`,
      [m.media_id, variants, hash, info.video.width, info.video.height]);
    console.log(`[media] ${m.media_id} ${m.kind} ${info.video.width}x${info.video.height} -> ${Object.keys(variants).join(', ')} blurhash ${hash} (${Date.now() - t0} ms)`);
  } catch (err) {
    await pool.query(`UPDATE media SET status = 'FAILED', error = $2 WHERE media_id = $1`, [m.media_id, err.message]);
    console.error(`[media] ${m.media_id} failed: ${err.message}`);
  } finally { await rm(dir, { recursive: true, force: true }); }
}, { concurrency: 2 });
console.log('[media] consuming', config.topics.media);
