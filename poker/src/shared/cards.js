// Cards, the hand evaluator and the provably fair shuffle. Pure and deterministic.
import { createHash, createHmac } from 'node:crypto';

export const RANKS = '23456789TJQKA';
export const SUITS = 'shdc';
export const DECK = [...SUITS].flatMap((s) => [...RANKS].map((r) => r + s));
const rank = (c) => RANKS.indexOf(c[0]) + 2; // 2..14
export const CATEGORY = ['High Card', 'One Pair', 'Two Pair', 'Three of a Kind', 'Straight', 'Flush', 'Full House', 'Four of a Kind', 'Straight Flush', 'Royal Flush'];

/** Highest straight in a set of ranks (14..2, with A-2-3-4-5 as 5-high), or 0. */
function straightHigh(ranks) {
  const set = new Set(ranks);
  if (set.has(14)) set.add(1);
  for (let hi = 14; hi >= 5; hi--) if ([0, 1, 2, 3, 4].every((d) => set.has(hi - d))) return hi;
  return 0;
}
/**
 * Best 5-card hand from 5-7 cards -> comparable score [category, ...tiebreakers] and a description.
 * Categories: 0 high card .. 8 straight flush (a royal flush is the ace-high straight flush).
 */
export function evaluate(cards) {
  const bySuit = new Map();
  for (const c of cards) (bySuit.get(c[1]) ?? bySuit.set(c[1], []).get(c[1])).push(rank(c));
  const flushSuit = [...bySuit].find(([, rs]) => rs.length >= 5);
  if (flushSuit) {
    const sf = straightHigh(flushSuit[1]);
    if (sf) return { score: [8, sf], name: sf === 14 ? 'Royal Flush' : 'Straight Flush' };
  }
  const counts = new Map();
  for (const c of cards) counts.set(rank(c), (counts.get(rank(c)) ?? 0) + 1);
  const groups = [...counts].sort((a, b) => b[1] - a[1] || b[0] - a[0]); // by count, then rank
  const desc = [...counts.keys()].sort((a, b) => b - a);
  const kick = (exclude, n) => desc.filter((r) => !exclude.includes(r)).slice(0, n);
  if (groups[0][1] === 4) return { score: [7, groups[0][0], ...kick([groups[0][0]], 1)], name: 'Four of a Kind' };
  const trips = groups.filter((g) => g[1] === 3).map((g) => g[0]);
  const pairs = groups.filter((g) => g[1] === 2).map((g) => g[0]);
  // the 'pair' part is the higher of a second three-of-a-kind and the best pair (999 555 KK -> nines full of kings)
  if (trips.length && (trips.length > 1 || pairs.length)) return { score: [6, trips[0], Math.max(trips[1] ?? 0, pairs[0] ?? 0)], name: 'Full House' };
  if (flushSuit) return { score: [5, ...flushSuit[1].sort((a, b) => b - a).slice(0, 5)], name: 'Flush' };
  const st = straightHigh(desc);
  if (st) return { score: [4, st], name: 'Straight' };
  if (trips.length) return { score: [3, trips[0], ...kick([trips[0]], 2)], name: 'Three of a Kind' };
  if (pairs.length >= 2) return { score: [2, pairs[0], pairs[1], ...kick([pairs[0], pairs[1]], 1)], name: 'Two Pair' };
  if (pairs.length) return { score: [1, pairs[0], ...kick([pairs[0]], 3)], name: 'One Pair' };
  return { score: [0, ...desc.slice(0, 5)], name: 'High Card' };
}
export function compare(a, b) {
  for (let i = 0; i < Math.max(a.length, b.length); i++) if ((a[i] ?? 0) !== (b[i] ?? 0)) return (a[i] ?? 0) - (b[i] ?? 0);
  return 0;
}

// ------------------------------------------------------------------ provably fair shuffle
export const commitment = (serverSeed) => createHash('sha256').update(serverSeed).digest('hex');
/**
 * Fisher-Yates driven by HMAC-SHA256(serverSeed, clientSeeds:handNo:counter) - a deterministic
 * random bit generator. The server seed comes from the OS CSPRNG and is COMMITTED (its hash is
 * published) before any card is dealt; players add their own client seeds; after the hand the server
 * seed is revealed, so anyone can recompute the deck and check the hash. Neither side alone controls it.
 * Rejection sampling avoids modulo bias.
 */
export function shuffle(serverSeed, clientSeeds, handNo) {
  const deck = [...DECK];
  const msg = `${[...clientSeeds].join(',')}:${handNo}`;
  let counter = 0; let buf = Buffer.alloc(0);
  const u32 = () => {
    if (buf.length < 4) buf = Buffer.concat([buf, createHmac('sha256', serverSeed).update(`${msg}:${counter++}`).digest()]);
    const v = buf.readUInt32BE(0); buf = buf.subarray(4); return v;
  };
  for (let i = deck.length - 1; i > 0; i--) {
    const n = i + 1; const limit = 2 ** 32 - (2 ** 32 % n);
    let v; do v = u32(); while (v >= limit);
    const j = v % n;
    [deck[i], deck[j]] = [deck[j], deck[i]];
  }
  return deck;
}
