// Pure rules (no I/O) - unit-tested in test/rules.test.js.
import { createHash } from 'node:crypto';

// ------------------------------------------------------------------ pre-signed upload URLs
/** nginx secure_link compatible: md5(expires + uri + " " + secret), base64url. The storage gateway checks it. */
export function signPath(uri, expires, secret) {
  const md5 = createHash('md5').update(`${expires}${uri} ${secret}`).digest('base64url');
  return `${uri}?md5=${md5}&expires=${expires}`;
}

// ------------------------------------------------------------------ content fingerprint (dedup / "Content ID")
// One 16x9 grayscale thumbnail per sampled frame (every 2 s). Re-encoding, rescaling or a lower bitrate
// moves each pixel a little (mean abs. difference ~2-3 of 255); different content moves whole regions
// (~10+). (An 8x8 dHash was tried first: it keeps only left/right brightness ORDER and hashed different
// test videos identically - see README.)
export const FP_W = 16;
export const FP_H = 9;
export function frameDistance(a, b) {
  let s = 0;
  for (let i = 0; i < a.length; i++) s += Math.abs(a[i] - b[i]);
  return s / a.length;
}
/** Fraction of aligned frames within maxDistance (sequences sampled at the same rate, base64 frames). */
export function similarity(fpA, fpB, maxDistance = 6) {
  const n = Math.min(fpA.length, fpB.length);
  if (!n || Math.abs(fpA.length - fpB.length) > 1) return 0;
  let same = 0;
  for (let i = 0; i < n; i++) if (frameDistance(Buffer.from(fpA[i], 'base64'), Buffer.from(fpB[i], 'base64')) <= maxDistance) same++;
  return same / n;
}

// ------------------------------------------------------------------ playlists
export function masterPlaylist(rungs, uriFor = (r) => `${r.name}/index.m3u8`) {
  const out = ['#EXTM3U', '#EXT-X-VERSION:3', '#EXT-X-INDEPENDENT-SEGMENTS'];
  for (const r of [...rungs].sort((a, b) => a.height - b.height)) {
    out.push(`#EXT-X-STREAM-INF:BANDWIDTH=${(r.kbps + 128) * 1000},RESOLUTION=${Math.round((r.height * 16) / 9 / 2) * 2}x${r.height},CODECS="avc1.64001f,mp4a.40.2"`, uriFor(r));
  }
  return `${out.join('\n')}\n`;
}
/**
 * Live media playlist: the last `window` segments (sliding window), MEDIA-SEQUENCE = index of the
 * first one, PROGRAM-DATE-TIME per segment (players and the demo measure live latency with it).
 * ended=true -> the full list + ENDLIST (the replay).
 */
export function livePlaylist(segments, { window = 6, ended = false } = {}) {
  const list = ended ? segments : segments.slice(-window);
  const first = ended ? 0 : Math.max(0, segments.length - window);
  const target = Math.ceil(Math.max(2, ...list.map((s) => s.duration)));
  const out = ['#EXTM3U', '#EXT-X-VERSION:3', `#EXT-X-TARGETDURATION:${target}`, `#EXT-X-MEDIA-SEQUENCE:${first}`];
  if (ended) out.push('#EXT-X-PLAYLIST-TYPE:VOD');
  for (const s of list) out.push(`#EXT-X-PROGRAM-DATE-TIME:${new Date(s.pdt).toISOString()}`, `#EXTINF:${s.duration.toFixed(3)},`, s.uri);
  if (ended) out.push('#EXT-X-ENDLIST');
  return `${out.join('\n')}\n`;
}

/** Storyboard: one sprite image + WebVTT cues pointing at tile offsets (#xywh) - one HTTP request, not N. */
export function storyboardVtt({ duration, every, cols, tileW, tileH, sprite }) {
  const ts = (s) => `${String(Math.floor(s / 3600)).padStart(2, '0')}:${String(Math.floor((s % 3600) / 60)).padStart(2, '0')}:${(s % 60).toFixed(3).padStart(6, '0')}`;
  const lines = ['WEBVTT', ''];
  for (let i = 0, t = 0; t < duration; i++, t += every) {
    lines.push(`${ts(t)} --> ${ts(Math.min(t + every, duration))}`, `${sprite}#xywh=${(i % cols) * tileW},${Math.floor(i / cols) * tileH},${tileW},${tileH}`, '');
  }
  return lines.join('\n');
}

// ------------------------------------------------------------------ RTMP stream key
/**
 * Find the stream key in client->server RTMP bytes: the AMF0 command
 *   string "publish" | number transactionId | null | string <streamKey> | string "live"
 * Returns null until the publish command has arrived.
 */
export function rtmpPublishKey(buf) {
  const needle = Buffer.from([0x02, 0x00, 0x07, ...Buffer.from('publish')]);
  const i = buf.indexOf(needle);
  if (i < 0) return null;
  let p = i + needle.length;
  if (buf[p] !== 0x00 || p + 9 > buf.length) return null; // number marker + 8 bytes
  p += 9;
  if (buf[p] !== 0x05) return null;                          // null (command object)
  p += 1;
  if (buf[p] !== 0x02 || p + 3 > buf.length) return null;    // string marker
  const len = buf.readUInt16BE(p + 1);
  if (p + 3 + len > buf.length) return null;
  return buf.subarray(p + 3, p + 3 + len).toString();
}

// ------------------------------------------------------------------ feeds
/** Hybrid fan-out: pushed inbox items (small channels) + pulled recent uploads of big channels, newest first. */
export function mergeFeed(inbox, pulled, limit = 30) {
  const seen = new Set();
  return [...inbox, ...pulled].sort((a, b) => new Date(b.published_at) - new Date(a.published_at))
    .filter((v) => (seen.has(v.video_id) ? false : seen.add(v.video_id))).slice(0, limit);
}

// ------------------------------------------------------------------ trending
export const hourBucket = (now = Date.now()) => Math.floor(now / 3600_000);
export function trendingWeights(now = Date.now(), { hours = 24, halfLifeH = 6 } = {}) {
  const h = hourBucket(now);
  return Array.from({ length: hours }, (_, i) => ({ bucket: h - i, weight: Number((0.5 ** (i / halfLifeH)).toFixed(6)) }));
}
