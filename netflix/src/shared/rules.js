// Pure rules (no I/O) - unit-tested in test/rules.test.js.
import { createCipheriv, createDecipheriv, createHash, createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
import { MATURITY } from './config.js';

// ------------------------------------------------------------------ entitlement
export const maturityAllowed = (profile, video) => MATURITY.indexOf(video) <= MATURITY.indexOf(profile);

/** Licensing windows: available in `country` right now? windows: [{country, available_from, available_to}] */
export function isAvailable(windows, country, now = Date.now()) {
  return windows.some((w) => w.country === country
    && (!w.available_from || new Date(w.available_from).getTime() <= now)
    && (!w.available_to || now < new Date(w.available_to).getTime()));
}

/** Renditions the user may receive: encoded AND within the plan AND within what the device can show. */
export function allowedRenditions(renditions, { planMaxHeight, deviceMaxHeight = Infinity }) {
  return renditions.filter((r) => r.height <= planMaxHeight && r.height <= deviceMaxHeight).sort((a, b) => a.height - b.height);
}

// ------------------------------------------------------------------ URL signing
/** nginx secure_link compatible: md5( expires + uri + " " + secret ) base64url, checked at the edge. */
export function signCdnPath(uri, expires, secret) {
  const md5 = createHash('md5').update(`${expires}${uri} ${secret}`).digest('base64url');
  return `${uri}?md5=${md5}&expires=${expires}`;
}
/** Playback-session token for manifest / license URLs. */
export function signSession(sid, exp, secret) {
  return `${exp}.${createHmac('sha256', secret).update(`${sid}.${exp}`).digest('base64url')}`;
}
export function verifySession(sid, token, secret, now = Date.now()) {
  const [exp, sig] = String(token ?? '').split('.');
  if (!exp || !sig || Number(exp) * 1000 < now) return false;
  const want = Buffer.from(createHmac('sha256', secret).update(`${sid}.${exp}`).digest('base64url'));
  const got = Buffer.from(sig);
  return want.length === got.length && timingSafeEqual(want, got);
}

// ------------------------------------------------------------------ content keys (envelope encryption)
const kekBytes = (kek) => createHash('sha256').update(kek).digest();
export function newContentKey() { return { key: randomBytes(16), iv: randomBytes(16) }; }
/** Content key at rest = AES-256-GCM(KEK, key). Only the encoder and the license server unwrap it. */
export function wrapKey(key, kek) {
  const nonce = randomBytes(12);
  const c = createCipheriv('aes-256-gcm', kekBytes(kek), nonce);
  const body = Buffer.concat([c.update(key), c.final()]);
  return Buffer.concat([nonce, c.getAuthTag(), body]);
}
export function unwrapKey(wrapped, kek) {
  const d = createDecipheriv('aes-256-gcm', kekBytes(kek), wrapped.subarray(0, 12));
  d.setAuthTag(wrapped.subarray(12, 28));
  return Buffer.concat([d.update(wrapped.subarray(28)), d.final()]);
}
/** HLS AES-128: whole segment, CBC, PKCS7 - exactly what players decrypt with the licensed key. */
export function encryptSegment(buf, key, iv) {
  const c = createCipheriv('aes-128-cbc', key, iv);
  return Buffer.concat([c.update(buf), c.final()]);
}
export function decryptSegment(buf, key, iv) {
  const d = createDecipheriv('aes-128-cbc', key, iv);
  return Buffer.concat([d.update(buf), d.final()]);
}
/** MPEG-TS sanity: 188-byte packets, each starting with sync byte 0x47. */
export function looksLikeTs(buf) {
  if (buf.length < 188 || buf.length % 188 !== 0) return false;
  for (let i = 0; i < buf.length; i += 188) if (buf[i] !== 0x47) return false;
  return true;
}

// ------------------------------------------------------------------ dynamic manifests (HLS)
const LANG_NAMES = { en: 'English', hi: 'Hindi', es: 'Spanish', ta: 'Tamil', ko: 'Korean', fr: 'French' };
/**
 * Master playlist generated per playback session: only the renditions this user/device may get,
 * audio + subtitle tracks with the profile's preferred language as default.
 */
export function masterPlaylist({ renditions, audio, subtitles, preferredLangs = [], uri }) {
  const pick = (langs) => preferredLangs.find((l) => langs.includes(l)) ?? langs[0];
  const defA = pick(audio);
  const defS = preferredLangs.find((l) => subtitles.includes(l) && l !== defA);
  const out = ['#EXTM3U', '#EXT-X-VERSION:4', '#EXT-X-INDEPENDENT-SEGMENTS'];
  for (const l of audio) out.push(`#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID="aud",LANGUAGE="${l}",NAME="${LANG_NAMES[l] ?? l}",DEFAULT=${l === defA ? 'YES' : 'NO'},AUTOSELECT=YES,URI="${uri(`a/${l}`)}"`);
  for (const l of subtitles) out.push(`#EXT-X-MEDIA:TYPE=SUBTITLES,GROUP-ID="subs",LANGUAGE="${l}",NAME="${LANG_NAMES[l] ?? l}",DEFAULT=${l === defS ? 'YES' : 'NO'},AUTOSELECT=YES,URI="${uri(`s/${l}`)}"`);
  for (const r of renditions) {
    const bw = (r.kbps + 128) * 1000;
    out.push(`#EXT-X-STREAM-INF:BANDWIDTH=${bw},AVERAGE-BANDWIDTH=${Math.round(bw * 0.9)},RESOLUTION=${Math.round((r.height * 16) / 9 / 2) * 2}x${r.height},CODECS="avc1.64001f,mp4a.40.2",AUDIO="aud"${subtitles.length ? ',SUBTITLES="subs"' : ''}`);
    out.push(uri(`v/${r.name}`));
  }
  return `${out.join('\n')}\n`;
}
/** Media playlist: encrypted segments on the chosen edge, key from the license server. */
export function mediaPlaylist({ segments, keyUri, iv, segmentUrl }) {
  const target = Math.ceil(Math.max(...segments.map((s) => s.duration)));
  const out = ['#EXTM3U', '#EXT-X-VERSION:4', `#EXT-X-TARGETDURATION:${target}`, '#EXT-X-MEDIA-SEQUENCE:0', '#EXT-X-PLAYLIST-TYPE:VOD'];
  if (keyUri) out.push(`#EXT-X-KEY:METHOD=AES-128,URI="${keyUri}",IV=0x${iv.toString('hex')}`);
  for (const s of segments) out.push(`#EXTINF:${Number(s.duration).toFixed(3)},`, segmentUrl(s.path));
  out.push('#EXT-X-ENDLIST');
  return `${out.join('\n')}\n`;
}

// ------------------------------------------------------------------ CDN steering
/** Preferred edge for the client's region, unless it is down or its QoE is degraded; then the healthiest other. */
export function pickEdge(edges, region, { down = new Set(), degraded = new Set() } = {}) {
  const healthy = edges.filter((e) => !down.has(e.id));
  const good = healthy.filter((e) => !degraded.has(e.id));
  const pool = good.length ? good : healthy.length ? healthy : edges;
  return pool.find((e) => e.region === region) ?? pool[0];
}

// ------------------------------------------------------------------ trending
// Plays are counted in hourly buckets (trend:{country}:{hour}); "trending" = the last 24 buckets
// combined with exponentially decaying weights (ZUNIONSTORE ... WEIGHTS). (A single ever-growing
// increment 2^(t/halfLife) is the classic trick, but it overflows a double after ~1024 half-lives.)
export const hourBucket = (now = Date.now()) => Math.floor(now / 3600_000);
export function trendingWeights(now = Date.now(), { hours = 24, halfLifeH = 6 } = {}) {
  const h = hourBucket(now);
  return Array.from({ length: hours }, (_, i) => ({ bucket: h - i, weight: Number((0.5 ** (i / halfLifeH)).toFixed(6)) }));
}

// ------------------------------------------------------------------ ABR (player side)
/**
 * Throughput + buffer based rendition choice (simplified BOLA/throughput hybrid):
 *   startup (buffer empty)  -> lowest rendition that fits a conservative estimate: fast first frame
 *   low buffer (< 8 s)      -> use 60% of measured throughput (protect against stalls)
 *   healthy buffer          -> use 85% of measured throughput
 * variants sorted by bandwidth ascending.
 */
export function chooseVariant(variants, { throughputBps, bufferS, startup = false }) {
  if (startup || !throughputBps) return variants[0];
  const safety = bufferS < 8 ? 0.6 : 0.85;
  const fit = variants.filter((v) => v.bandwidth <= throughputBps * safety);
  return fit.length ? fit[fit.length - 1] : variants[0];
}
