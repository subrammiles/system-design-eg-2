// Headless HLS player (what the Netflix app does, minus decoding pixels):
//   master playlist -> pick audio track -> media playlists -> license (AES-128 key) ->
//   for each segment: ABR choice -> download from the CDN edge -> decrypt -> verify MPEG-TS.
// The NETWORK is simulated (a bandwidth trace drives download time, buffer and rebuffering) while the
// bytes are real: every segment is actually fetched from the edge and decrypted.
import { chooseVariant, decryptSegment, looksLikeTs } from '../src/shared/rules.js';

const attrs = (s) => Object.fromEntries([...s.matchAll(/([A-Z-]+)=("[^"]*"|[^,]*)/g)].map(([, k, v]) => [k, v.replace(/^"|"$/g, '')]));

export function parseMaster(text) {
  const lines = text.split('\n');
  const variants = []; const media = [];
  for (let i = 0; i < lines.length; i++) {
    if (lines[i].startsWith('#EXT-X-STREAM-INF:')) {
      const a = attrs(lines[i].slice(18));
      variants.push({ bandwidth: Number(a.BANDWIDTH), height: Number(a.RESOLUTION.split('x')[1]), name: `${a.RESOLUTION.split('x')[1]}p`, uri: lines[i + 1].trim() });
    } else if (lines[i].startsWith('#EXT-X-MEDIA:')) media.push(attrs(lines[i].slice(13)));
  }
  return { variants: variants.sort((a, b) => a.bandwidth - b.bandwidth), audio: media.filter((m) => m.TYPE === 'AUDIO'), subtitles: media.filter((m) => m.TYPE === 'SUBTITLES') };
}
export function parseMedia(text) {
  const lines = text.split('\n');
  const segments = [];
  let key = null;
  for (let i = 0; i < lines.length; i++) {
    if (lines[i].startsWith('#EXT-X-KEY:')) { const a = attrs(lines[i].slice(11)); key = { uri: a.URI, iv: Buffer.from(a.IV.slice(2), 'hex') }; }
    if (lines[i].startsWith('#EXTINF:')) segments.push({ duration: Number(lines[i].slice(8).split(',')[0]), uri: lines[i + 1].trim() });
  }
  return { segments, key };
}
const text = async (url) => { const r = await fetch(url); if (!r.ok) throw Object.assign(new Error(`${url.split('?')[0]} -> ${r.status}`), { status: r.status }); return r.text(); };

/**
 * @param manifestUrl  master playlist (from /play)
 * @param o.bandwidth  (simSeconds) => bits per second of the simulated network
 * @param o.maxSegments  stop after N video segments
 * @param o.maxBufferS   forward-buffer cap: once full the player idles (so simulated time tracks playback)
 */
export async function playStream(manifestUrl, { bandwidth = () => 20e6, maxSegments = Infinity, maxBufferS = 12, onSegment } = {}) {
  const t0 = Date.now();
  const master = parseMaster(await text(manifestUrl));
  const audio = master.audio.find((a) => a.DEFAULT === 'YES') ?? master.audio[0];
  const playlists = new Map();
  const mediaFor = async (uri) => { if (!playlists.has(uri)) playlists.set(uri, parseMedia(await text(uri))); return playlists.get(uri); };
  const aPl = await mediaFor(audio.URI);
  const keyRes = await fetch(aPl.key.uri);
  if (!keyRes.ok) throw Object.assign(new Error(`license -> ${keyRes.status}`), { status: keyRes.status });
  const key = Buffer.from(await keyRes.arrayBuffer());

  const stats = { startupMs: null, played: [], switches: 0, rebufferS: 0, bytes: 0, allDecrypted: true, cache: [], edges: new Set(), audio: audio.LANGUAGE,
    variants: master.variants.map((v) => v.name), subtitles: master.subtitles.map((s) => s.LANGUAGE) };
  let clock = 0; let buffer = 0; let throughput = 0; let prev = null;
  const first = await mediaFor(master.variants[0].uri);
  const n = Math.min(first.segments.length, maxSegments);
  for (let i = 0; i < n; i++) {
    const v = chooseVariant(master.variants, { throughputBps: throughput, bufferS: buffer, startup: i === 0 });
    const pl = await mediaFor(v.uri);
    const seg = pl.segments[i];
    const [vr, ar] = await Promise.all([fetch(seg.uri), fetch(aPl.segments[i].uri)]);
    if (!vr.ok || !ar.ok) throw Object.assign(new Error(`segment ${i} -> ${vr.status}/${ar.status}`), { status: vr.ok ? ar.status : vr.status });
    const vb = Buffer.from(await vr.arrayBuffer()); const ab = Buffer.from(await ar.arrayBuffer());
    const ok = looksLikeTs(decryptSegment(vb, key, pl.key.iv)) && looksLikeTs(decryptSegment(ab, key, aPl.key.iv));
    stats.allDecrypted &&= ok;
    stats.cache.push(vr.headers.get('x-cache-status'));
    stats.edges.add(vr.headers.get('x-edge'));
    // Simulated network: time to download this segment at the current bandwidth.
    const bits = (vb.length + ab.length) * 8;
    const dl = bits / bandwidth(clock);
    if (i > 0 && dl > buffer) stats.rebufferS += dl - buffer; // buffer ran dry: stall
    buffer = Math.max(0, buffer - dl) + seg.duration;
    clock += dl;
    if (buffer > maxBufferS) { clock += buffer - maxBufferS; buffer = maxBufferS; } // buffer full: wait while playing
    const measured = bits / dl;
    // Conservative estimate: smoothed throughput, but never above the last sample (react fast to drops).
    throughput = throughput ? Math.min(0.7 * throughput + 0.3 * measured, measured) : measured;
    if (prev && prev !== v.name) stats.switches++;
    prev = v.name;
    stats.played.push(v.name);
    stats.bytes += vb.length + ab.length;
    if (i === 0) stats.startupMs = Date.now() - t0; // manifest + license + first segments, real wall time
    onSegment?.({ i, rendition: v.name, cache: vr.headers.get('x-cache-status'), bufferS: buffer });
  }
  stats.edges = [...stats.edges];
  return stats;
}
