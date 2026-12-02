// RTP (RFC 3550) + the header extensions and RTCP feedback a WebRTC SFU needs.
//
//   RTP header ext (RFC 8285 one-byte form, profile 0xBEDE):
//     id 1  audio level   (RFC 6464: V bit + level in -dBov, 0 = loudest, 127 = silence)
//     id 2  capture time  (ms since epoch, 6 bytes) - end-to-end latency measurement
//     id 3  simulcast layer of this packet (0 = low, 1 = mid, 2 = high) - set by the publisher
//   RTCP: RR (201), NACK (205/1, RFC 4585), PLI (206/1), REMB (206/15 'REMB' bitrate estimate)
// Demux on a single UDP port follows RFC 7983: first byte 0-3 STUN, 128-191 RTP/RTCP
// (RTCP = payload type 192-223 in the second byte).

export const PT = { VP8: 96, OPUS: 111 };
export const CLOCK = { 96: 90_000, 111: 48_000 };

export function packetKind(buf) {
  if (buf.length < 2) return 'unknown';
  if (buf[0] < 4) return 'stun';
  if (buf[0] >= 128 && buf[0] <= 191) return buf[1] >= 192 && buf[1] <= 223 ? 'rtcp' : 'rtp';
  return 'unknown';
}

/** @param p {pt, seq, ts, ssrc, marker, payload, ext?: {level?, captureMs?, layer?}} */
export function buildRtp({ pt, seq, ts, ssrc, marker = false, payload, ext = {} }) {
  const elems = [];
  if (ext.level !== undefined) elems.push(Buffer.from([(1 << 4) | 0, ext.voice ? 0x80 | ext.level : ext.level]));
  if (ext.captureMs !== undefined) { const b = Buffer.alloc(7); b[0] = (2 << 4) | 5; b.writeUIntBE(ext.captureMs, 1, 6); elems.push(b); }
  if (ext.layer !== undefined) elems.push(Buffer.from([(3 << 4) | 0, ext.layer]));
  let extBuf = Buffer.alloc(0);
  if (elems.length) {
    let body = Buffer.concat(elems);
    const pad = (4 - (body.length % 4)) % 4;
    body = Buffer.concat([body, Buffer.alloc(pad)]);
    extBuf = Buffer.alloc(4 + body.length);
    extBuf.writeUInt16BE(0xbede, 0);
    extBuf.writeUInt16BE(body.length / 4, 2);
    body.copy(extBuf, 4);
  }
  const h = Buffer.alloc(12);
  h[0] = 0x80 | (elems.length ? 0x10 : 0);
  h[1] = (marker ? 0x80 : 0) | pt;
  h.writeUInt16BE(seq & 0xffff, 2);
  h.writeUInt32BE(ts >>> 0, 4);
  h.writeUInt32BE(ssrc >>> 0, 8);
  return Buffer.concat([h, extBuf, payload]);
}

export function parseRtp(buf) {
  const x = (buf[0] >> 4) & 1;
  const cc = buf[0] & 0x0f;
  let off = 12 + cc * 4;
  const ext = {};
  let extStart = -1;
  if (x) {
    extStart = off;
    const words = buf.readUInt16BE(off + 2);
    let p = off + 4;
    const end = p + words * 4;
    while (p < end) {
      const b = buf[p];
      if (b === 0) { p++; continue; }
      const id = b >> 4; const len = (b & 0x0f) + 1;
      if (id === 1) { ext.voice = Boolean(buf[p + 1] & 0x80); ext.level = buf[p + 1] & 0x7f; }
      if (id === 2) ext.captureMs = buf.readUIntBE(p + 1, 6);
      if (id === 3) ext.layer = buf[p + 1];
      p += 1 + len;
    }
    off = end;
  }
  return {
    pt: buf[1] & 0x7f, marker: Boolean(buf[1] & 0x80), seq: buf.readUInt16BE(2), ts: buf.readUInt32BE(4), ssrc: buf.readUInt32BE(8),
    ext, payloadOffset: off, payload: buf.subarray(off),
  };
}

/** Rewrite SSRC / sequence / timestamp in place (an SFU's only "processing" of media packets). */
export function rewriteRtp(buf, { ssrc, seq, ts }) {
  const out = Buffer.from(buf);
  out.writeUInt16BE(seq & 0xffff, 2);
  out.writeUInt32BE(ts >>> 0, 4);
  out.writeUInt32BE(ssrc >>> 0, 8);
  return out;
}

// ------------------------------------------------------------------ RTCP
function rtcpHeader(fmtOrCount, pt, lengthWords) {
  const b = Buffer.alloc(4);
  b[0] = 0x80 | fmtOrCount; b[1] = pt; b.writeUInt16BE(lengthWords, 2);
  return b;
}
/** Generic NACK: lost sequence numbers -> (PID, BLP) pairs. */
export function buildNack(senderSsrc, mediaSsrc, lost) {
  const pairs = [];
  const sorted = [...new Set(lost)].sort((a, b) => a - b);
  for (let i = 0; i < sorted.length;) {
    const pid = sorted[i]; let blp = 0; i++;
    while (i < sorted.length && sorted[i] - pid <= 16) { blp |= 1 << (sorted[i] - pid - 1); i++; }
    pairs.push([pid & 0xffff, blp]);
  }
  const fci = Buffer.alloc(pairs.length * 4);
  pairs.forEach(([pid, blp], k) => { fci.writeUInt16BE(pid, k * 4); fci.writeUInt16BE(blp, k * 4 + 2); });
  const body = Buffer.alloc(8); body.writeUInt32BE(senderSsrc >>> 0, 0); body.writeUInt32BE(mediaSsrc >>> 0, 4);
  return Buffer.concat([rtcpHeader(1, 205, 2 + pairs.length), body, fci]);
}
export function buildPli(senderSsrc, mediaSsrc) {
  const body = Buffer.alloc(8); body.writeUInt32BE(senderSsrc >>> 0, 0); body.writeUInt32BE(mediaSsrc >>> 0, 4);
  return Buffer.concat([rtcpHeader(1, 206, 2), body]);
}
/** REMB: receiver-estimated max bitrate (bps), mantissa/exponent encoded. */
export function buildRemb(senderSsrc, bitrate, ssrcs = []) {
  let exp = 0; let mant = Math.max(0, Math.floor(bitrate));
  while (mant > 0x3ffff) { mant >>= 1; exp++; }
  const b = Buffer.alloc(16 + ssrcs.length * 4);
  b.writeUInt32BE(senderSsrc >>> 0, 0); b.writeUInt32BE(0, 4); b.write('REMB', 8);
  b[12] = ssrcs.length; b[13] = (exp << 2) | (mant >> 16); b.writeUInt16BE(mant & 0xffff, 14);
  ssrcs.forEach((s, i) => b.writeUInt32BE(s >>> 0, 16 + i * 4));
  return Buffer.concat([rtcpHeader(15, 206, b.length / 4), b]);
}
/** Receiver report with one report block (fraction lost, cumulative lost, highest seq, jitter). */
export function buildRr(senderSsrc, { ssrc, fractionLost, cumulativeLost, highestSeq, jitter }) {
  const b = Buffer.alloc(28);
  b.writeUInt32BE(senderSsrc >>> 0, 0); b.writeUInt32BE(ssrc >>> 0, 4);
  b[8] = Math.min(255, Math.round(fractionLost * 256)); b.writeUIntBE(Math.min(0x7fffff, cumulativeLost), 9, 3);
  b.writeUInt32BE(highestSeq >>> 0, 12); b.writeUInt32BE(Math.round(jitter) >>> 0, 16);
  return Buffer.concat([rtcpHeader(1, 201, 7), b]);
}

/** Parse a (possibly compound) RTCP packet into feedback items. */
export function parseRtcp(buf) {
  const out = [];
  for (let off = 0; off + 4 <= buf.length;) {
    const fmt = buf[off] & 0x1f; const pt = buf[off + 1]; const len = (buf.readUInt16BE(off + 2) + 1) * 4;
    const p = buf.subarray(off, off + len);
    if (pt === 205 && fmt === 1) {
      const lost = [];
      for (let k = 12; k + 4 <= p.length; k += 4) {
        const pid = p.readUInt16BE(k); const blp = p.readUInt16BE(k + 2);
        lost.push(pid);
        for (let bit = 0; bit < 16; bit++) if (blp & (1 << bit)) lost.push((pid + bit + 1) & 0xffff);
      }
      out.push({ type: 'nack', sender: p.readUInt32BE(4), media: p.readUInt32BE(8), lost });
    } else if (pt === 206 && fmt === 1) out.push({ type: 'pli', sender: p.readUInt32BE(4), media: p.readUInt32BE(8) });
    else if (pt === 206 && fmt === 15 && p.toString('ascii', 12, 16) === 'REMB') {
      const exp = p[17] >> 2; const mant = ((p[17] & 3) << 16) | p.readUInt16BE(18);
      out.push({ type: 'remb', sender: p.readUInt32BE(4), bitrate: mant * 2 ** exp });
    } else if (pt === 201) out.push({ type: 'rr', sender: p.readUInt32BE(4), ssrc: p.readUInt32BE(8), fractionLost: p[12] / 256, jitter: p.readUInt32BE(20) });
    off += len;
  }
  return out;
}

/** Sequence-number arithmetic with 16-bit wrap. */
export const seqDiff = (a, b) => ((a - b + 0x8000) & 0xffff) - 0x8000;
