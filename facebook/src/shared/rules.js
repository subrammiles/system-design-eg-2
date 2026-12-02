// Pure rules (unit-tested in test/rules.test.js).
import { createHash } from 'node:crypto';

// ------------------------------------------------------------------ friend requests (handshake model)
export const pair = (a, b) => (a < b ? [a, b] : [b, a]);
export class TransitionError extends Error { constructor(code, message) { super(message); this.code = code; } }
/** conn: null | {status: PENDING|ACCEPTED|REJECTED|BLOCKED, requester (= blocker when BLOCKED)}. */
export function transition(conn, action, actor) {
  const s = conn?.status ?? null;
  const mine = conn?.requester === actor;
  const same = { status: s, requester: conn?.requester ?? null, event: null };
  if (s === 'BLOCKED' && !(action === 'unblock' && mine)) throw new TransitionError('BLOCKED', 'this person is unavailable');
  switch (action) {
    case 'request':
      if (s === null || s === 'REJECTED') return { status: 'PENDING', requester: actor, event: 'FRIEND_REQUEST' };
      if (s === 'PENDING' && !mine) return { status: 'ACCEPTED', requester: conn.requester, event: 'FRIEND_ACCEPTED' };
      return same;
    case 'accept':
      if (s === 'ACCEPTED') return same;
      if (s === 'PENDING' && !mine) return { status: 'ACCEPTED', requester: conn.requester, event: 'FRIEND_ACCEPTED' };
      throw new TransitionError('NO_REQUEST', 'no pending request from this person');
    case 'reject':
      if (s === 'PENDING' && !mine) return { status: 'REJECTED', requester: conn.requester, event: null };
      throw new TransitionError('NO_REQUEST', 'no pending request from this person');
    case 'unfriend':
      if (s === 'ACCEPTED') return { status: null, requester: null, event: null };
      throw new TransitionError('NOT_FRIENDS', 'not friends');
    case 'block':
      return { status: 'BLOCKED', requester: actor, event: null };
    case 'unblock':
      if (s === 'BLOCKED' && mine) return { status: null, requester: null, event: null };
      throw new TransitionError('NOT_BLOCKED', 'not blocked');
    default:
      throw new TransitionError('BAD_ACTION', `unknown action ${action}`);
  }
}

// ------------------------------------------------------------------ Bloom filter (mutual-friend prefilter)
/**
 * A compact, probabilistic set: "definitely not in it" or "probably in it". A user's friend list as a
 * ~1.2 KB filter (1,000 friends, 1% false positives) is cheap to cache and ship; testing someone else's
 * friends against it tells us whether ANY mutual friend can exist before running the expensive join.
 */
export class Bloom {
  constructor(m, k, bits) { this.m = m; this.k = k; this.bits = bits ?? new Uint8Array(Math.ceil(m / 8)); }
  static forCapacity(n, fpr = 0.01) {
    const m = Math.max(64, Math.ceil((-Math.max(n, 1) * Math.log(fpr)) / Math.LN2 ** 2));
    return new Bloom(m, Math.max(1, Math.round((m / Math.max(n, 1)) * Math.LN2)));
  }
  #idx(x) { // double hashing: h1 + i*h2 from one SHA-256
    const h = createHash('sha256').update(String(x)).digest();
    const a = h.readUInt32BE(0); const b = (h.readUInt32BE(4) | 1) >>> 0; // ">>> 0": "| 1" makes a SIGNED int32
    return Array.from({ length: this.k }, (_, i) => (a + i * b) % this.m);
  }
  add(x) { for (const i of this.#idx(x)) this.bits[i >> 3] |= 1 << (i & 7); return this; }
  has(x) { return this.#idx(x).every((i) => (this.bits[i >> 3] & (1 << (i & 7))) !== 0); }
  serialize() { return Buffer.concat([Buffer.from(Uint32Array.of(this.m, this.k).buffer), Buffer.from(this.bits)]); }
  static deserialize(buf) { const [m, k] = new Uint32Array(buf.buffer.slice(buf.byteOffset, buf.byteOffset + 8)); return new Bloom(m, k, new Uint8Array(buf.subarray(8))); }
}

// ------------------------------------------------------------------ People You May Know
/**
 * Triadic closure weighted by relationship strength: a friend-of-a-friend reached through a CLOSE
 * friend counts more than one reached through an acquaintance. Plus contacts and same city.
 * friendsOf: Map<friendId, Set<id>>; affinity: Map<friendId, interactions>.
 */
export function pymk(me, myFriends, friendsOf, { affinity = new Map(), contacts = new Set(), city = new Map(), myCity, exclude = new Set(), k = 20 } = {}) {
  const cand = new Map();
  const get = (c) => cand.get(c) ?? cand.set(c, { user_id: c, mutual: [], weight: 0 }).get(c);
  for (const f of myFriends) {
    const w = 1 + Math.log(1 + (affinity.get(f) ?? 0));
    for (const c of friendsOf.get(f) ?? []) {
      if (c === me || myFriends.has(c) || exclude.has(c)) continue;
      const e = get(c); e.mutual.push(f); e.weight += w;
    }
  }
  for (const c of contacts) if (c !== me && !myFriends.has(c) && !exclude.has(c)) get(c);
  return [...cand.values()].map((e) => {
    const inContacts = contacts.has(e.user_id); const sameCity = !!myCity && city.get(e.user_id) === myCity;
    const reasons = [];
    if (e.mutual.length) reasons.push(`${e.mutual.length} mutual friend${e.mutual.length > 1 ? 's' : ''}`);
    if (inContacts) reasons.push('in your contacts');
    if (sameCity) reasons.push(`lives in ${myCity}`);
    return { user_id: e.user_id, mutuals: e.mutual.length, via: e.mutual, reasons, score: Number((2 * Math.log(1 + e.weight) + 3 * inContacts + 1 * sameCity).toFixed(4)) };
  }).sort((a, b) => b.score - a.score || (a.user_id < b.user_id ? -1 : 1)).slice(0, k);
}

// ------------------------------------------------------------------ privacy
/** Who may see a post: PUBLIC, FRIENDS_OF_FRIENDS, FRIENDS, ONLY_ME. Blocking beats everything. */
export function canSee({ viewer, author, audience, isFriend, isFriendOfFriend, blocked }) {
  if (blocked) return false;
  if (viewer === author) return true;
  if (audience === 'PUBLIC') return true;
  if (audience === 'FRIENDS') return isFriend;
  if (audience === 'FRIENDS_OF_FRIENDS') return isFriend || isFriendOfFriend;
  return false; // ONLY_ME or unknown
}

// ------------------------------------------------------------------ feed: EdgeRank + MSI
export const CONTENT_WEIGHT = { VIDEO: 2, PHOTO: 1.5, LINK: 1.2, SHARE: 1.1, STATUS: 1 };
/**
 * EdgeRank: affinity x weight x time decay, summed over the post's edges (here: its creation edge).
 *   affinity    how much the viewer interacts with the author (comments > likes)
 *   weight      content type (video > photo > link > status)
 *   decay       1 / (1 + age/12h)^2  - the notes' 1/t^2, shifted so a brand-new post isn't infinite
 * x MSI ("meaningful social interactions"): comments and shares count more than likes.
 */
export function edgeRank({ affinity = 0, type = 'STATUS', ageMs, likes = 0, comments = 0, shares = 0 }) {
  const a = 1 + Math.log(1 + affinity);
  const w = CONTENT_WEIGHT[type] ?? 1;
  const decay = 1 / (1 + ageMs / (12 * 3600_000)) ** 2;
  const msi = 1 + Math.log10(1 + likes + 4 * comments + 6 * shares) / 2;
  return Number((a * w * decay * msi).toFixed(6));
}
/** Stage 1 (candidate generation): a cheap heuristic to cut thousands of posts to a few hundred. */
export const candidateScore = ({ affinity = 0, ageMs }) => (1 + Math.log(1 + affinity)) / (1 + ageMs / 3600_000);

// ------------------------------------------------------------------ notifications: priority triage
export const PRI = { HIGH: 0, MEDIUM: 1, LOW: 2 };
/**
 * "Friend requested you" -> HIGH (immediate). A friend liking your recent post -> MEDIUM. Someone you
 * don't know liking a years-old photo -> LOW (batched into a digest).
 */
export function classify(e, { oldPostDays = 30 } = {}) {
  if (e.type === 'FRIEND_REQUEST' || e.type === 'FRIEND_ACCEPTED') return 'HIGH';
  if (e.type === 'COMMENT') return e.role === 'author' ? 'HIGH' : 'MEDIUM';
  if (e.type === 'SHARE') return 'MEDIUM';
  if (e.type === 'LIKE') return e.actorIsFriend && e.postAgeDays < oldPostDays ? 'MEDIUM' : 'LOW';
  return 'LOW';
}
/** Priority-queue score: class first, then arrival time (FIFO within a class). */
export const queueScore = (cls, at) => PRI[cls] * 1e13 + at;
export function digestText(kind, actors, what) {
  const verb = { LIKE: 'liked', SHARE: 'shared', COMMENT: 'commented on' }[kind] ?? kind.toLowerCase();
  return actors.length === 1 ? `${actors[0]} ${verb} ${what}` : `${actors[0]} and ${actors.length - 1} others ${verb} ${what}`;
}
