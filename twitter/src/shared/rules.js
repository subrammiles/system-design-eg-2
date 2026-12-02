// Pure rules (unit-tested in test/rules.test.js).

// ------------------------------------------------------------------ Snowflake IDs
// 64-bit, k-sorted: 41 bits ms since a custom epoch | 10 bits machine | 12 bits per-ms sequence.
// IDs from many machines sort by creation time without coordination - the timeline's cursor IS the id.
export const EPOCH = 1767225600000n; // 2026-01-01T00:00:00Z
export class Snowflake {
  constructor(machineId) {
    if (machineId < 0 || machineId > 1023) throw new Error('machine id must be 0-1023');
    Object.assign(this, { machine: BigInt(machineId), lastMs: -1n, seq: 0n });
  }
  next(nowMs = Date.now()) {
    let ms = BigInt(nowMs);
    if (ms < this.lastMs) ms = this.lastMs;          // clock went backwards: never reuse / reorder
    if (ms === this.lastMs) {
      this.seq = (this.seq + 1n) & 4095n;
      if (this.seq === 0n) ms = this.lastMs + 1n;     // 4096 ids used this ms: borrow the next ms
    } else this.seq = 0n;
    this.lastMs = ms;
    return (((ms - EPOCH) << 22n) | (this.machine << 12n) | this.seq).toString();
  }
}
export function decodeSnowflake(id) {
  const v = BigInt(id);
  return { ms: Number((v >> 22n) + EPOCH), machine: Number((v >> 12n) & 1023n), seq: Number(v & 4095n) };
}
/** Smallest id at a given time: a range bound ("tweets since 3 days ago"), not a new id. */
export const idForTime = (ms) => ((BigInt(ms) - EPOCH) << 22n).toString();
/** Compare two decimal id strings numerically (ids have different lengths only across eras). */
export const cmpId = (a, b) => (a.length !== b.length ? a.length - b.length : a < b ? -1 : a > b ? 1 : 0);

// ------------------------------------------------------------------ text
export const hashtags = (text) => [...new Set((text.match(/#[\p{L}\p{N}_]+/gu) ?? []).map((h) => h.slice(1).toLowerCase()))];
export const mentions = (text) => [...new Set((text.match(/@[a-z0-9_]{2,30}/gi) ?? []).map((m) => m.slice(1).toLowerCase()))];

// ------------------------------------------------------------------ fan-out decision
/** The real question isn't "celebrity or not" but "is the fan-out cost acceptable?" */
export const fanoutStrategy = (followers, threshold) => (followers >= threshold ? 'pull' : 'push');

// ------------------------------------------------------------------ ranking ("For You", stage 2)
/**
 * score = 0.4 engagement + 0.3 recency + 0.2 affinity + 0.1 content type   (each normalised to 0..1)
 *   engagement  log-scaled likes + 2x retweets + replies
 *   recency     exponential decay, half-life 6 h
 *   affinity    how much this viewer interacts with the author
 */
export function forYouScore({ likes = 0, retweets = 0, replies = 0, ageMs, affinity = 0, hasMedia = false, isReply = false }) {
  const engagement = Math.min(1, Math.log10(1 + likes + 2 * retweets + replies) / 4);
  const recency = 0.5 ** (ageMs / (6 * 3600_000));
  const aff = Math.min(1, Math.log10(1 + affinity) / 2);
  const type = isReply ? 0.2 : hasMedia ? 1 : 0.6;
  return Number((0.4 * engagement + 0.3 * recency + 0.2 * aff + 0.1 * type).toFixed(5));
}

// ------------------------------------------------------------------ notifications
export const PRIORITY = { FOLLOW: 'high', REPLY: 'high', MENTION: 'high', LIKE: 'low', RETWEET: 'low' };
/** Batched digest text: "bob and 23 others liked your tweet". */
export function digestText(kind, actors) {
  const verb = { LIKE: 'liked', RETWEET: 'retweeted' }[kind];
  const uniq = [...new Set(actors)];
  if (uniq.length === 1) return `${uniq[0]} ${verb} your tweet`;
  return `${uniq[0]} and ${uniq.length - 1} other${uniq.length > 2 ? 's' : ''} ${verb} your tweet`;
}
