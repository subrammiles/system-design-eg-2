// Splitting files into blocks.
//
// FIXED-SIZE chunking (cut every N bytes) is simple, but inserting one byte at the start of a file
// shifts every boundary: every block changes and the whole file is uploaded again.
//
// CONTENT-DEFINED chunking (CDC) cuts where the CONTENT says so: a rolling hash over the last
// 32 bytes, and a cut wherever it matches a bit pattern (on average every `avg` bytes). After an
// insert, boundaries re-synchronise within a block or two, so only those blocks change.
// This is the Gear hash used by FastCDC; restic, borg and many sync and backup tools use CDC.
// (Dropbox itself uses fixed 4 MB blocks; CDC is the stronger answer in an interview.)
import { createHash } from 'node:crypto';

// 256 pseudo-random 32-bit values, from a fixed seed so every client and server agrees.
const GEAR = new Uint32Array(256);
let seed = 0x9e3779b9;
for (let i = 0; i < 256; i++) {
  seed ^= seed << 13; seed >>>= 0; seed ^= seed >>> 17; seed ^= seed << 5; seed >>>= 0;
  GEAR[i] = seed;
}

export const DEFAULTS = { min: 2048, avg: 8192, max: 65536 }; // demo sizes; ~1-4 MB average in production

export function cdcChunks(buf, { min, avg, max } = DEFAULTS) {
  const bits = Math.round(Math.log2(avg));
  const mask = ((1 << bits) - 1) << (32 - bits) >>> 0; // test the HIGH bits: they depend on all 32 bytes in the window
  const out = [];
  let start = 0;
  let h = 0;
  for (let i = 0; i < buf.length; i++) {
    h = ((h << 1) + GEAR[buf[i]]) >>> 0;
    const len = i - start + 1;
    if ((len >= min && (h & mask) === 0) || len >= max) {
      out.push(buf.subarray(start, i + 1));
      start = i + 1;
      h = 0;
    }
  }
  if (start < buf.length) out.push(buf.subarray(start));
  return out;
}

export function fixedChunks(buf, size = DEFAULTS.avg) {
  const out = [];
  for (let i = 0; i < buf.length; i += size) out.push(buf.subarray(i, i + size));
  return out;
}

export const sha256 = (data) => createHash('sha256').update(data).digest('hex');

/** File -> blocks with their content hashes (the block's address). */
export const toBlocks = (buf, chunker = cdcChunks) => chunker(buf).map((data) => ({ hash: sha256(data), data }));
