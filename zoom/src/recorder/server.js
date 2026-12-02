// Cloud recording (server-side): on "start", a recorder joins the meeting as a hidden participant.
// The SFU sends it EVERY participant's audio and the TOP simulcast layer of their video (regardless of
// last-N). The recorder does not decode either: it hands the RTP packets to one FFmpeg per participant
// (SDP input), which writes VP8 + Opus into a WebM file. E2EE meetings are refused by signaling - the
// servers can't see the media, so they can't record it.
import { spawn } from 'node:child_process';
import dgram from 'node:dgram';
import { mkdir, rename, stat, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import Redis from 'ioredis';
import pg from 'pg';
import { MeetingClient } from '../shared/client.js';
import { config } from '../shared/config.js';

const sub = new Redis(config.redisUrl);
const pool = new pg.Pool({ connectionString: config.databaseUrl, max: 3 });
const out = dgram.createSocket('udp4');
const active = new Map(); // meeting -> {client, tracks: Map pid -> {proc, vport, aport, file}}
let nextPort = 31000;
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), '[recorder]', ...a);

/** One FFmpeg per participant - created ONCE: the promise is stored before any await (packets arrive concurrently). */
function track(rec, meeting, p) {
  if (!rec.pending.has(p.pid)) rec.pending.set(p.pid, openTrack(rec, meeting, p));
  return rec.pending.get(p.pid);
}
async function openTrack(rec, meeting, p) {
  const vport = nextPort; const aport = nextPort + 2; nextPort += 4;
  const dir = join(config.recordingsDir, meeting);
  await mkdir(dir, { recursive: true });
  const sdp = join(dir, `${p.pid}.sdp`);
  await writeFile(sdp, ['v=0', 'o=- 0 0 IN IP4 127.0.0.1', `s=${p.name}`, 'c=IN IP4 127.0.0.1', 't=0 0',
    `m=video ${vport} RTP/AVP 96`, 'a=rtpmap:96 VP8/90000', `m=audio ${aport} RTP/AVP 111`, 'a=rtpmap:111 opus/48000/2', ''].join('\n'));
  const file = join(dir, `${p.name.replace(/\W+/g, '_')}-${p.pid}.webm`);
  const proc = spawn('ffmpeg', ['-hide_banner', '-loglevel', 'error', '-y', '-protocol_whitelist', 'file,udp,rtp', '-reorder_queue_size', '500',
    '-i', sdp, '-c', 'copy', '-f', 'webm', `${file}.part`], { stdio: ['pipe', 'ignore', 'pipe'] }); // renamed when complete
  proc.stderr.on('data', (d) => { const m = d.toString(); if (!/timed out|Error retrieving|Error during demuxing/.test(m)) log(`ffmpeg ${p.name}: ${m.trim().slice(0, 160)}`); });
  const t = { proc, vport, aport, file, name: p.name, ready: Date.now() + 400 };
  rec.tracks.set(p.pid, t);
  log(`${meeting}: recording ${p.name} -> ${file}`);
  return t;
}

async function start(meeting) {
  if (active.has(meeting)) return;
  const r = await fetch(`${config.signalingUrl}/meetings/${meeting}/recorder-token`, { method: 'POST', headers: { 'x-service-token': config.serviceToken } });
  const { token } = await r.json();
  const client = new MeetingClient({ signaling: config.signalingUrl, name: 'Cloud recorder', region: process.env.REGION ?? 'asia', video: false, audio: false, inside: { stun: config.stun, turn: config.turn } });
  const rec = { client, tracks: new Map(), pending: new Map(), started: Date.now() };
  active.set(meeting, rec);
  client.onRawRtp = (buf, rtp) => {
    const o = client.ownerOf(rtp.ssrc);
    if (!o || o.kind === 'screen') return;
    track(rec, meeting, o.p).then((t) => {
      if (Date.now() < t.ready) return; // FFmpeg still opening its sockets
      out.send(buf, o.kind === 'video' ? t.vport : t.aport, '127.0.0.1');
    });
  };
  await client.join(meeting, null, { recorderToken: token });
  log(`${meeting}: recorder joined via ${client.sfu.id} (${client.transport})`);
}

async function stop(meeting) {
  const rec = active.get(meeting);
  if (!rec) return;
  active.delete(meeting);
  // Stop FFmpeg while packets still flow: it only notices 'q' between packets, and must write the
  // WebM cues/duration on the way out. Then leave the meeting. (SIGINT = graceful fallback.)
  await Promise.all([...rec.tracks.values()].map((t) => new Promise((r) => {
    t.proc.on('exit', r);
    t.proc.stdin.end('q');
    setTimeout(() => t.proc.kill('SIGINT'), 3000);
    setTimeout(r, 8000);
  })));
  await rec.client.leave();
  for (const [pid, t] of rec.tracks) {
    await rename(`${t.file}.part`, t.file).catch(() => {}); // only finished files are listed / downloadable
    const bytes = (await stat(t.file).catch(() => ({ size: 0 }))).size;
    await pool.query('INSERT INTO recordings (meeting_id, pid, name, file, bytes) VALUES ($1, $2, $3, $4, $5)', [meeting, pid, t.name, t.file, bytes]);
  }
  log(`${meeting}: recording stopped, ${rec.tracks.size} track(s)`);
}

await sub.subscribe('recorder');
sub.on('message', (_ch, raw) => {
  const m = JSON.parse(raw);
  (m.action === 'start' ? start(m.meeting) : stop(m.meeting)).catch((e) => log(`${m.meeting} ${m.action} failed: ${e.message}`));
});
log('waiting for recording requests');
