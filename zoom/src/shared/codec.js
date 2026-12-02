// Codec framing: VP8 in IVF files + RTP payload (RFC 7741), Opus in Ogg files.
// Publishers stream pre-encoded VP8/Opus (what a camera + encoder would produce); the SFU never
// touches the payload; receivers reassemble frames and can write them back to IVF to decode.

// ------------------------------------------------------------------ IVF (VP8 elementary stream container)
export function readIvf(buf) {
  if (buf.toString('ascii', 0, 4) !== 'DKIF') throw new Error('not an IVF file');
  const headerLen = buf.readUInt16LE(6);
  const width = buf.readUInt16LE(12); const height = buf.readUInt16LE(14);
  const rate = buf.readUInt32LE(16); const scale = buf.readUInt32LE(20);
  const frames = [];
  for (let off = headerLen; off + 12 <= buf.length;) {
    const size = buf.readUInt32LE(off);
    const data = buf.subarray(off + 12, off + 12 + size);
    frames.push({ data, key: isVp8Keyframe(data) });
    off += 12 + size;
  }
  return { width, height, fps: rate / scale, frames };
}
export function writeIvf(frames, { width, height, fps }) {
  const h = Buffer.alloc(32);
  h.write('DKIF', 0); h.writeUInt16LE(0, 4); h.writeUInt16LE(32, 6); h.write('VP80', 8);
  h.writeUInt16LE(width, 12); h.writeUInt16LE(height, 14); h.writeUInt32LE(fps, 16); h.writeUInt32LE(1, 20); h.writeUInt32LE(frames.length, 24);
  const parts = [h];
  frames.forEach((f, i) => { const fh = Buffer.alloc(12); fh.writeUInt32LE(f.length, 0); fh.writeBigUInt64LE(BigInt(i), 4); parts.push(fh, f); });
  return Buffer.concat(parts);
}
/** VP8 frame tag: bit 0 of the first byte is 0 for a key frame (RFC 6386). */
export const isVp8Keyframe = (frame) => (frame[0] & 1) === 0;

// ------------------------------------------------------------------ VP8 RTP payload (RFC 7741)
/** Split one frame into RTP payloads: 1-byte descriptor (S bit on the first), <= mtu bytes each. */
export function packetizeVp8(frame, mtu = 1100) {
  const out = [];
  for (let off = 0; off < frame.length; off += mtu) {
    out.push(Buffer.concat([Buffer.from([off === 0 ? 0x10 : 0x00]), frame.subarray(off, off + mtu)]));
  }
  return out;
}
/** Payload descriptor -> {start, headerLen}; handles the extended (X) form too. */
export function vp8Descriptor(payload) {
  const b0 = payload[0];
  let len = 1;
  if (b0 & 0x80) { // X: extension byte follows
    const x = payload[1]; len = 2;
    if (x & 0x80) len += (payload[len] & 0x80) ? 2 : 1; // I: picture id (7 or 15 bit)
    if (x & 0x40) len += 1; // L: tl0picidx
    if (x & 0x30) len += 1; // T/K
  }
  return { start: Boolean(b0 & 0x10) && (b0 & 0x0f) === 0, headerLen: len };
}
/** Is this RTP payload the first packet of a VP8 key frame? (what an SFU checks before switching layers) */
export function startsVp8Keyframe(payload) {
  const d = vp8Descriptor(payload);
  return d.start && isVp8Keyframe(payload.subarray(d.headerLen));
}

// ------------------------------------------------------------------ Ogg Opus
/** Ogg pages -> Opus packets (skipping the OpusHead / OpusTags header packets). */
export function readOggOpus(buf) {
  const packets = [];
  let cur = [];
  for (let off = 0; off + 27 <= buf.length;) {
    if (buf.toString('ascii', off, off + 4) !== 'OggS') throw new Error('bad Ogg page');
    const nseg = buf[off + 26];
    const lacing = buf.subarray(off + 27, off + 27 + nseg);
    let p = off + 27 + nseg;
    for (const l of lacing) {
      cur.push(buf.subarray(p, p + l));
      p += l;
      if (l < 255) { packets.push(Buffer.concat(cur)); cur = []; }
    }
    off = p;
  }
  return packets.filter((pk) => !pk.toString('ascii', 0, 8).startsWith('OpusHead') && !pk.toString('ascii', 0, 8).startsWith('OpusTags'));
}
