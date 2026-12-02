// Live ingest server (Streamer -> RTMP -> Ingest -> real-time transcode -> segments -> CDN -> viewers).
//
// Per stream (LIVE_START from the API, via Kafka):
//   :port   TCP proxy in front of the ingest process. It reads the RTMP "publish" command and drops the
//           connection unless the stream key matches (FFmpeg's RTMP listener doesn't check keys itself)
//   ffmpeg  RTMP listener -> real-time transcode (ultrafast, zerolatency, 2 s GOP) to 480p + 240p
//           -> HLS segments of 2 s with PROGRAM-DATE-TIME
//   sync    every 400 ms: new segments -> object storage; live.m3u8 = SLIDING WINDOW of the last 6
//           segments (old ones fall off; MEDIA-SEQUENCE advances). First segment -> status LIVE.
//   end     publisher disconnects or LIVE_STOP -> final sync -> replay.m3u8 (every segment + ENDLIST):
//           the live stream becomes a normal on-demand video.
// One ingest box handles a few streams (ports); production runs a fleet behind an RTMP load balancer.
import { spawn } from 'node:child_process';
import { mkdir, readFile, rm } from 'node:fs/promises';
import net from 'node:net';
import { join } from 'node:path';
import { config } from '../shared/config.js';
import { consume, createPg, createS3, outbox, retry, s3Put, sleep, withTx } from '../shared/clients.js';
import { livePlaylist, masterPlaylist, rtmpPublishKey } from '../shared/rules.js';

const pool = createPg(5);
await retry('postgres', () => pool.query('SELECT 1 FROM live_streams LIMIT 1'));
const s3 = createS3();
const L = config.live;
const streams = new Map(); // stream_id -> state
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), '[live]', ...a);
const pdt = (s) => Date.parse(s.replace(/([+-]\d\d)(\d\d)$/, '$1:$2')); // ffmpeg writes +0000 (no colon)

function parseLocal(text) {
  const out = [];
  let d = 0; let t = 0;
  for (const line of text.split('\n')) {
    if (line.startsWith('#EXTINF:')) d = Number(line.slice(8).split(',')[0]);
    else if (line.startsWith('#EXT-X-PROGRAM-DATE-TIME:')) t = pdt(line.slice(25).trim());
    else if (line.endsWith('.ts')) out.push({ uri: line.trim(), duration: d, pdt: t });
  }
  return out;
}

async function sync(st, { ended = false } = {}) {
  for (const r of L.ladder) {
    const text = await readFile(join(st.dir, r.name, 'index.m3u8'), 'utf8').catch(() => null);
    if (!text) continue;
    const segs = parseLocal(text);
    const done = st.uploaded.get(r.name) ?? 0;
    for (const s of segs.slice(done)) await s3Put(s3, config.s3.media, `live/${st.id}/${r.name}/${s.uri}`, await readFile(join(st.dir, r.name, s.uri)), 'video/MP2T');
    st.uploaded.set(r.name, segs.length);
    if (segs.length > done || ended) {
      await s3Put(s3, config.s3.media, `live/${st.id}/${r.name}/${ended ? 'replay' : 'live'}.m3u8`, livePlaylist(segs, { window: L.windowSegments, ended }), 'application/vnd.apple.mpegurl');
    }
  }
  const n = st.uploaded.get(L.ladder[0].name) ?? 0;
  if (n && !st.live) {
    st.live = true;
    await withTx(pool, async (c) => {
      await c.query(`UPDATE live_streams SET status = 'LIVE', started_at = now() WHERE stream_id = $1`, [st.id]);
      const v = (await c.query(`UPDATE videos SET status = 'LIVE', published_at = now() WHERE video_id = $1 RETURNING video_id`, [st.videoId])).rows[0];
      await outbox(c, config.topics.catalog, v.video_id, { type: 'LIVE_STARTED', video_id: v.video_id, stream_id: st.id });
    });
    log(`${st.id} is LIVE (first segment published)`);
  }
  if (n !== st.segments) { st.segments = n; await pool.query('UPDATE live_streams SET segments = $2 WHERE stream_id = $1', [st.id, n]); }
}

function runFfmpeg(st) {
  const ladder = L.ladder;
  const split = `[0:v]split=${ladder.length}${ladder.map((_, i) => `[s${i}]`).join('')};${ladder.map((r, i) => `[s${i}]scale=-2:${r.height}[v${i}]`).join(';')}`;
  const args = ['-hide_banner', '-loglevel', 'error', '-listen', '1', '-timeout', '600', '-i', `rtmp://127.0.0.1:${st.port + 1000}/live/${st.key}`, '-filter_complex', split];
  ladder.forEach((r, i) => args.push('-map', `[v${i}]`, '-map', '0:a:0'));
  args.push('-c:v', 'libx264', '-preset', 'ultrafast', '-tune', 'zerolatency', '-g', '50', '-keyint_min', '50', '-sc_threshold', '0');
  ladder.forEach((r, i) => args.push(`-b:v:${i}`, `${r.kbps}k`));
  args.push('-c:a', 'aac', '-b:a', '96k', '-ac', '2', '-f', 'hls', '-hls_time', String(L.segmentSeconds), '-hls_list_size', '0',
    '-hls_flags', 'program_date_time+independent_segments', '-var_stream_map', ladder.map((r, i) => `v:${i},a:${i},name:${r.name}`).join(' '),
    '-hls_segment_filename', join(st.dir, '%v', 'seg_%05d.ts'), join(st.dir, '%v', 'index.m3u8'));
  const p = spawn('ffmpeg', args, { stdio: ['pipe', 'ignore', 'pipe'] });
  // A rejected publisher kills the listener mid-handshake ("Error opening input"): expected, it is re-armed.
  p.stderr.on('data', (d) => { const m = d.toString().trim(); if (m && !/Broken pipe|Input\/output error|I\/O error|Error opening input|Error retrieving a packet|Error during demuxing/.test(m)) log(`${st.id} ffmpeg: ${m.slice(0, 200)}`); });
  return p;
}

function proxy(st) {
  return net.createServer((client) => {
    const backend = net.connect(st.port + 1000, '127.0.0.1');
    let seen = Buffer.alloc(0);
    let decided = false;
    client.on('data', (d) => {
      if (!decided) {
        seen = Buffer.concat([seen, d]);
        const key = rtmpPublishKey(seen);
        if (key !== null) {
          decided = true;
          if (key !== st.key) {
            log(`${st.id}: publisher with a wrong stream key rejected`);
            pool.query('UPDATE live_streams SET rejected_publishers = rejected_publishers + 1 WHERE stream_id = $1', [st.id]).catch(() => {});
            client.destroy(); backend.destroy();
            return;
          }
        } else if (seen.length > 64 * 1024) { client.destroy(); backend.destroy(); return; }
      }
      backend.write(d);
    });
    backend.pipe(client);
    const close = () => { client.destroy(); backend.destroy(); };
    client.on('error', close); backend.on('error', close); client.on('close', close); backend.on('close', close);
  }).listen(st.port, '0.0.0.0');
}

async function start(id) {
  if (streams.has(id)) return;
  const s = (await pool.query(`UPDATE live_streams SET status = 'WAITING' WHERE stream_id = $1 AND status IN ('CREATED', 'WAITING') RETURNING *`, [id])).rows[0];
  if (!s) return;
  const st = { id, videoId: s.video_id, key: s.stream_key, port: s.port, dir: `/tmp/live/${id}`, uploaded: new Map(), live: false, segments: 0, stopping: false };
  streams.set(id, st);
  for (const r of L.ladder) await mkdir(join(st.dir, r.name), { recursive: true });
  await s3Put(s3, config.s3.media, `live/${id}/master.m3u8`, masterPlaylist(L.ladder, (r) => `${r.name}/live.m3u8`), 'application/vnd.apple.mpegurl');
  await s3Put(s3, config.s3.media, `live/${id}/replay.m3u8`, masterPlaylist(L.ladder, (r) => `${r.name}/replay.m3u8`), 'application/vnd.apple.mpegurl');
  st.server = proxy(st);
  st.timer = setInterval(() => sync(st).catch((e) => log(`${id} sync`, e.message)), 400);
  log(`${id} waiting for the publisher on rtmp://:${s.port}/live/<key>`);
  // The listener dies with a rejected publisher; re-arm it until a stream actually went live.
  (async () => {
    for (;;) {
      st.proc = runFfmpeg(st);
      await new Promise((r) => st.proc.on('exit', r));
      if (st.live || st.stopping) break;
      log(`${st.id}: listener re-armed`);
      await sleep(300);
    }
    await finish(st);
  })();
}

async function finish(st) {
  if (st.finished) return;
  st.finished = true;
  clearInterval(st.timer);
  st.server.close();
  await sync(st).catch(() => {});
  if (st.live) await sync(st, { ended: true });
  await withTx(pool, async (c) => {
    await c.query(`UPDATE live_streams SET status = 'ENDED', ended_at = now() WHERE stream_id = $1`, [st.id]);
    if (st.live) {
      await c.query(`UPDATE videos SET status = 'READY', manifest_path = $2 WHERE video_id = $1`, [st.videoId, `live/${st.id}/replay.m3u8`]);
    } else await c.query(`UPDATE videos SET status = 'ENDED' WHERE video_id = $1`, [st.videoId]);
    await outbox(c, config.topics.catalog, st.videoId, { type: 'LIVE_ENDED', video_id: st.videoId, stream_id: st.id });
  });
  streams.delete(st.id);
  await rm(st.dir, { recursive: true, force: true });
  log(`${st.id} ENDED after ${st.segments} segments${st.live ? ' -> replay published' : ''}`);
}

async function stop(id) {
  const st = streams.get(id);
  if (!st) return;
  st.stopping = true;
  st.proc?.stdin.end('q'); // graceful: ffmpeg writes the last segment
  setTimeout(() => st.proc?.kill('SIGKILL'), 5000).unref();
}

// Streams that were live when this box restarted can't be resumed (the RTMP connection is gone).
await pool.query(`UPDATE live_streams SET status = 'ENDED', ended_at = now() WHERE status = 'LIVE'`);
for (const s of (await pool.query(`SELECT stream_id FROM live_streams WHERE status IN ('CREATED', 'WAITING')`)).rows) await start(s.stream_id).catch((e) => log(e.message));
await consume('live-ingest', [config.topics.live], async (e) => {
  if (e.type === 'LIVE_START') await start(e.stream_id);
  if (e.type === 'LIVE_STOP') await stop(e.stream_id);
});
log(`ingest ready, slots ${L.ports.join(', ')}`);
