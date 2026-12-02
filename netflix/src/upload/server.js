// Upload service (studio / content-ops side): RESUMABLE uploads of large mezzanine files.
//
//   POST /uploads {filename, size, title?, subtitles?: {lang: vtt}}      -> upload_id, part_size, parts
//   PUT  /uploads/:id/parts/:n   (raw bytes, part_size each)            -> streamed into an S3 multipart part
//   GET  /uploads/:id                                                   -> which parts arrived (resume point)
//   POST /uploads/:id/complete                                          -> S3 CompleteMultipartUpload
//                                                                          + media-uploaded event (outbox)
// The backend never buffers whole files: each part streams straight into object storage. A dropped
// connection costs one part, not the upload.
import { CompleteMultipartUploadCommand, CreateMultipartUploadCommand, UploadPartCommand } from '@aws-sdk/client-s3';
import express from 'express';
import { randomBytes } from 'node:crypto';
import { config } from '../shared/config.js';
import { createPg, createS3, outbox, retry, s3Put, withTx } from '../shared/clients.js';

const pool = createPg(5);
await retry('postgres', () => pool.query('SELECT 1 FROM uploads LIMIT 1'));
const s3 = createS3();
const PART = 5 * 1024 * 1024; // S3 minimum part size
const app = express();
const id = (p) => `${p}_${randomBytes(6).toString('hex')}`;
const admin = (req, res, next) => (req.get('x-admin-key') === config.adminKey ? next() : res.status(403).json({ code: 'FORBIDDEN' }));
const wrap = (fn) => (req, res, next) => Promise.resolve(fn(req, res)).catch(next);

app.get('/health', (_req, res) => res.json({ ok: true }));

app.post('/uploads', admin, express.json({ limit: '2mb' }), wrap(async (req, res) => {
  const { filename = 'mezzanine.mp4', size, subtitles = {} } = req.body ?? {};
  if (!Number.isInteger(size) || size <= 0) return res.status(400).json({ code: 'BAD_SIZE', error: 'size (bytes) required' });
  const mediaId = id('med');
  const key = `${mediaId}/source/${filename.replace(/[^\w.-]/g, '_')}`;
  const mp = await s3.send(new CreateMultipartUploadCommand({ Bucket: config.s3.mezzanine, Key: key, ContentType: 'video/mp4' }));
  const uploadId = id('upl');
  await withTx(pool, async (c) => {
    await c.query(`INSERT INTO media (media_id, status, source_key, subtitle_langs) VALUES ($1, 'UPLOADING', $2, $3)`, [mediaId, key, Object.keys(subtitles)]);
    await c.query('INSERT INTO uploads (upload_id, media_id, s3_upload_id, object_key, size, part_size, meta) VALUES ($1, $2, $3, $4, $5, $6, $7)',
      [uploadId, mediaId, mp.UploadId, key, size, PART, { filename }]);
  });
  // Timed text goes straight to the media bucket (small, already final).
  for (const [lang, vtt] of Object.entries(subtitles)) await s3Put(s3, config.s3.media, `${mediaId}/subs/${lang}.vtt`, vtt, 'text/vtt');
  return res.status(201).json({ upload_id: uploadId, media_id: mediaId, part_size: PART, parts: Math.ceil(size / PART) });
}));

app.put('/uploads/:id/parts/:n', admin, wrap(async (req, res) => {
  const u = (await pool.query(`SELECT * FROM uploads WHERE upload_id = $1 AND status = 'OPEN'`, [req.params.id])).rows[0];
  if (!u) return res.status(404).json({ code: 'NOT_FOUND' });
  const n = Number(req.params.n);
  const total = Math.ceil(u.size / u.part_size);
  const want = n === total ? u.size - (total - 1) * u.part_size : u.part_size;
  if (!Number.isInteger(n) || n < 1 || n > total) return res.status(400).json({ code: 'BAD_PART', error: `parts are 1..${total}` });
  if (Number(req.get('content-length')) !== want) return res.status(400).json({ code: 'BAD_LENGTH', error: `part ${n} must be ${want} bytes` });
  const r = await s3.send(new UploadPartCommand({ Bucket: config.s3.mezzanine, Key: u.object_key, UploadId: u.s3_upload_id, PartNumber: n, Body: req, ContentLength: want }));
  await pool.query(`UPDATE uploads SET parts = parts || jsonb_build_object($2::text, $3::text) WHERE upload_id = $1`, [u.upload_id, String(n), r.ETag]);
  return res.json({ part: n, etag: r.ETag });
}));

app.get('/uploads/:id', admin, wrap(async (req, res) => {
  const u = (await pool.query('SELECT * FROM uploads WHERE upload_id = $1', [req.params.id])).rows[0];
  if (!u) return res.status(404).json({ code: 'NOT_FOUND' });
  const total = Math.ceil(u.size / u.part_size);
  const have = Object.keys(u.parts).map(Number).sort((a, b) => a - b);
  return res.json({ upload_id: u.upload_id, media_id: u.media_id, status: u.status, parts_total: total, parts_received: have,
    missing: Array.from({ length: total }, (_, i) => i + 1).filter((p) => !have.includes(p)) });
}));

app.post('/uploads/:id/complete', admin, wrap(async (req, res) => {
  const u = (await pool.query('SELECT * FROM uploads WHERE upload_id = $1', [req.params.id])).rows[0];
  if (!u) return res.status(404).json({ code: 'NOT_FOUND' });
  if (u.status === 'COMPLETE') return res.json({ media_id: u.media_id, status: 'COMPLETE' });
  const total = Math.ceil(u.size / u.part_size);
  const missing = Array.from({ length: total }, (_, i) => i + 1).filter((p) => !u.parts[p]);
  if (missing.length) return res.status(409).json({ code: 'PARTS_MISSING', missing });
  await s3.send(new CompleteMultipartUploadCommand({ Bucket: config.s3.mezzanine, Key: u.object_key, UploadId: u.s3_upload_id,
    MultipartUpload: { Parts: Array.from({ length: total }, (_, i) => ({ PartNumber: i + 1, ETag: u.parts[i + 1] })) } }));
  await withTx(pool, async (c) => {
    await c.query(`UPDATE uploads SET status = 'COMPLETE' WHERE upload_id = $1`, [u.upload_id]);
    await c.query(`UPDATE media SET status = 'UPLOADED' WHERE media_id = $1 AND status = 'UPLOADING'`, [u.media_id]);
    await outbox(c, config.topics.uploads, u.media_id, { type: 'MEDIA_UPLOADED', media_id: u.media_id });
  });
  return res.json({ media_id: u.media_id, status: 'COMPLETE', bytes: u.size });
}));

// eslint-disable-next-line no-unused-vars
app.use((err, _req, res, _next) => { console.error('[upload]', err); res.status(500).json({ code: 'INTERNAL', error: err.message }); });
app.listen(config.port, () => console.log(`[upload] :${config.port}`));
