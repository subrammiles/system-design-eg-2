// Headless HLS player: VOD with ABR (simulated network, real bytes) and LIVE (polls the sliding playlist).
// Every segment is really downloaded and checked to be MPEG-TS.

const attrs = (s) => Object.fromEntries([...s.matchAll(/([A-Z-]+)=("[^"]*"|[^,]*)/g)].map(([, k, v]) => [k, v.replace(/^"|"$/g, '')]));
const resolve = (base, uri) => new URL(uri, base).toString();
export function looksLikeTs(buf) {
  if (buf.length < 188 || buf.length % 188 !== 0) return false;
  for (let i = 0; i < buf.length; i += 188) if (buf[i] !== 0x47) return false;
  return true;
}
export function parseMaster(text, base) {
  const lines = text.split('\n');
  const variants = [];
  for (let i = 0; i < lines.length; i++) {
    if (lines[i].startsWith('#EXT-X-STREAM-INF:')) {
      const a = attrs(lines[i].slice(18));
      const h = Number(a.RESOLUTION.split('x')[1]);
      variants.push({ bandwidth: Number(a.BANDWIDTH), height: h, name: `${h}p`, uri: resolve(base, lines[i + 1].trim()) });
    }
  }
  return variants.sort((a, b) => a.bandwidth - b.bandwidth);
}
export function parseMedia(text, base) {
  const out = { segments: [], mediaSequence: 0, ended: text.includes('#EXT-X-ENDLIST') };
  let d = 0; let pdt = null;
  for (const line of text.split('\n')) {
    if (line.startsWith('#EXT-X-MEDIA-SEQUENCE:')) out.mediaSequence = Number(line.slice(22));
    else if (line.startsWith('#EXT-X-PROGRAM-DATE-TIME:')) pdt = Date.parse(line.slice(25).trim());
    else if (line.startsWith('#EXTINF:')) d = Number(line.slice(8).split(',')[0]);
    else if (line && !line.startsWith('#')) { out.segments.push({ uri: resolve(base, line.trim()), duration: d, pdt }); pdt = null; }
  }
  return out;
}
async function get(url) {
  const r = await fetch(url);
  if (!r.ok) throw Object.assign(new Error(`${url} -> ${r.status}`), { status: r.status });
  return r;
}

export function chooseVariant(variants, { throughputBps, bufferS, startup }) {
  if (startup || !throughputBps) return variants[0];
  const fit = variants.filter((v) => v.bandwidth <= throughputBps * (bufferS < 8 ? 0.6 : 0.85));
  return fit.length ? fit[fit.length - 1] : variants[0];
}

/** VOD playback. bandwidth(simSeconds) -> bits/s. */
export async function playVod(masterUrl, { bandwidth = () => 20e6, maxSegments = Infinity, maxBufferS = 12 } = {}) {
  const t0 = Date.now();
  const variants = parseMaster(await (await get(masterUrl)).text(), masterUrl);
  const pls = new Map();
  const pl = async (v) => { if (!pls.has(v.uri)) pls.set(v.uri, parseMedia(await (await get(v.uri)).text(), v.uri)); return pls.get(v.uri); };
  const stats = { startupMs: null, played: [], rebufferS: 0, allTs: true, cache: [], tiers: new Set(), bytes: 0, seconds: 0 };
  let clock = 0; let buffer = 0; let tput = 0;
  const n = Math.min((await pl(variants[0])).segments.length, maxSegments);
  for (let i = 0; i < n; i++) {
    const v = chooseVariant(variants, { throughputBps: tput, bufferS: buffer, startup: i === 0 });
    const seg = (await pl(v)).segments[i];
    const r = await get(seg.uri);
    const b = Buffer.from(await r.arrayBuffer());
    stats.allTs &&= looksLikeTs(b);
    stats.cache.push(r.headers.get('x-cache-status') ?? `origin:${r.headers.get('x-origin-cache')}`);
    stats.tiers.add(r.headers.get('x-edge') ? `edge:${r.headers.get('x-edge')}` : 'origin');
    const dl = (b.length * 8) / bandwidth(clock);
    if (i > 0 && dl > buffer) stats.rebufferS += dl - buffer;
    buffer = Math.max(0, buffer - dl) + seg.duration;
    clock += dl;
    if (buffer > maxBufferS) { clock += buffer - maxBufferS; buffer = maxBufferS; }
    const m = (b.length * 8) / dl;
    tput = tput ? Math.min(0.7 * tput + 0.3 * m, m) : m;
    stats.played.push(v.name);
    stats.bytes += b.length;
    stats.seconds += seg.duration;
    if (i === 0) stats.startupMs = Date.now() - t0;
  }
  stats.tiers = [...stats.tiers];
  return stats;
}

/**
 * LIVE: poll the lowest rendition's live playlist, fetch new segments as they appear.
 * Latency = how far the newest available media is behind real time since the streamer started
 * (streamStart, wall clock): elapsed - (media sequence x segment length + window duration).
 */
export async function watchLive(masterUrl, { seconds = 10, rendition = 0, streamStart } = {}) {
  const variants = parseMaster(await (await get(masterUrl)).text(), masterUrl);
  const v = variants[rendition];
  const seen = new Set();
  const stats = { polls: 0, playlistCache: [], sequences: [], segments: 0, allTs: true, latencyS: [], windowSizes: [], ended: false };
  const until = Date.now() + seconds * 1000;
  while (Date.now() < until) {
    const r = await get(v.uri);
    stats.polls++;
    stats.playlistCache.push(r.headers.get('x-cache-status'));
    const p = parseMedia(await r.text(), v.uri);
    stats.sequences.push(p.mediaSequence);
    stats.windowSizes.push(p.segments.length);
    if (streamStart && p.segments.length) {
      const seg = p.segments[0].duration;
      const newestEnd = p.mediaSequence * seg + p.segments.reduce((x, y) => x + y.duration, 0);
      stats.latencyS.push((Date.now() - streamStart) / 1000 - newestEnd);
    }
    for (const s of p.segments) {
      if (seen.has(s.uri)) continue;
      seen.add(s.uri);
      const b = Buffer.from(await (await get(s.uri)).arrayBuffer());
      stats.allTs &&= looksLikeTs(b);
      stats.segments++;
    }
    if (p.ended) { stats.ended = true; break; }
    await new Promise((res) => setTimeout(res, 1000));
  }
  return stats;
}
