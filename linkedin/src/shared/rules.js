// Pure rules (unit-tested in test/rules.test.js).

// ------------------------------------------------------------------ connection state machine
/** One row per unordered pair: (lo, hi). A->B and B->A are the SAME row, so duplicates are impossible. */
export const pair = (a, b) => (a < b ? [a, b] : [b, a]);

export class TransitionError extends Error { constructor(code, message) { super(message); this.code = code; } }

/**
 * conn: null | { status: PENDING|ACCEPTED|REJECTED|BLOCKED, requester }  (requester = blocker for BLOCKED)
 * Returns the next { status, requester } (status null = row deleted) and the event to publish, if any.
 * Idempotent where a retry or a double click is plausible (request twice, accept twice).
 */
export function transition(conn, action, actor) {
  const s = conn?.status ?? null;
  const mine = conn?.requester === actor;
  const same = { status: s, requester: conn?.requester ?? null, event: null };
  if (s === 'BLOCKED' && !(action === 'unblock' && mine)) throw new TransitionError('BLOCKED', 'this member is unavailable');
  switch (action) {
    case 'request':
      if (s === null || s === 'REJECTED') return { status: 'PENDING', requester: actor, event: 'CONNECTION_REQUESTED' };
      if (s === 'PENDING' && !mine) return { status: 'ACCEPTED', requester: conn.requester, event: 'CONNECTION_ACCEPTED' }; // they asked me first: crossing requests = accept
      return same; // already pending from me / already connected
    case 'accept':
      if (s === 'ACCEPTED') return same; // second click / concurrent accept: no-op, not a second edge
      if (s === 'PENDING' && !mine) return { status: 'ACCEPTED', requester: conn.requester, event: 'CONNECTION_ACCEPTED' };
      throw new TransitionError('NO_REQUEST', 'no pending request from this member');
    case 'reject':
      if (s === 'PENDING' && !mine) return { status: 'REJECTED', requester: conn.requester, event: null };
      throw new TransitionError('NO_REQUEST', 'no pending request from this member');
    case 'withdraw':
      if (s === 'PENDING' && mine) return { status: null, requester: null, event: null };
      throw new TransitionError('NO_REQUEST', 'you have no pending request to this member');
    case 'remove':
      if (s === 'ACCEPTED') return { status: null, requester: null, event: 'CONNECTION_REMOVED' };
      throw new TransitionError('NOT_CONNECTED', 'not connected');
    case 'block':
      return { status: 'BLOCKED', requester: actor, event: s === 'ACCEPTED' ? 'CONNECTION_REMOVED' : null };
    case 'unblock':
      if (s === 'BLOCKED' && mine) return { status: null, requester: null, event: null };
      throw new TransitionError('NOT_BLOCKED', 'not blocked');
    default:
      throw new TransitionError('BAD_ACTION', `unknown action ${action}`);
  }
}

// ------------------------------------------------------------------ degrees
/**
 * Bi-directional BFS: grow a frontier from BOTH users, always expanding the smaller one, and stop when
 * they meet. With branching factor b and distance d it touches ~2*b^(d/2) nodes instead of b^d.
 * getNeighbors(ids[]) -> Promise<Map<id, id[]>> (one batched fetch per level).
 * Returns { degree, path, fetched } or { degree: null } when farther than maxDepth.
 */
export async function bidirectionalBfs(src, dst, getNeighbors, maxDepth = 3) {
  if (src === dst) return { degree: 0, path: [src], fetched: 0 };
  const side = (root) => ({ parent: new Map([[root, null]]), dist: new Map([[root, 0]]), frontier: [root], depth: 0 });
  const A = side(src); const B = side(dst);
  let fetched = 0;
  while (A.depth + B.depth < maxDepth && A.frontier.length && B.frontier.length) {
    const [me, other] = A.frontier.length <= B.frontier.length ? [A, B] : [B, A];
    const nb = await getNeighbors(me.frontier);
    fetched += me.frontier.length;
    const next = [];
    let best = null;
    for (const u of me.frontier) {
      for (const v of nb.get(u) ?? []) {
        if (me.dist.has(v)) continue;
        me.dist.set(v, me.depth + 1); me.parent.set(v, u); next.push(v);
        if (other.dist.has(v)) { const total = me.depth + 1 + other.dist.get(v); if (!best || total < best.total) best = { total, meet: v }; }
      }
    }
    me.frontier = next; me.depth++;
    if (best) {
      const walk = (s, n) => { const out = []; for (let x = n; x !== null; x = s.parent.get(x)) out.push(x); return out; };
      const path = [...walk(A, best.meet).reverse(), ...walk(B, best.meet).slice(1)];
      return { degree: best.total, path, fetched };
    }
  }
  return { degree: null, path: null, fetched };
}
/** Plain BFS from one side only (for comparison). */
export async function bfs(src, dst, getNeighbors, maxDepth = 3) {
  const parent = new Map([[src, null]]);
  let frontier = [src]; let fetched = 0;
  for (let d = 1; d <= maxDepth && frontier.length; d++) {
    const nb = await getNeighbors(frontier);
    fetched += frontier.length;
    const next = [];
    for (const u of frontier) for (const v of nb.get(u) ?? []) {
      if (parent.has(v)) continue;
      parent.set(v, u); next.push(v);
      if (v === dst) { const path = []; for (let x = v; x !== null; x = parent.get(x)) path.unshift(x); return { degree: d, path, fetched }; }
    }
    frontier = next;
  }
  return { degree: null, path: null, fetched };
}

// ------------------------------------------------------------------ People You May Know
/**
 * BFS to depth 2 = triadic closure: every friend-of-a-friend is an "open triangle" me-F-C, and the
 * number of distinct F (mutual connections) is how many triangles connecting C would close.
 * adj: Map<id, Set<id>>; profiles: Map<id, {company, school, industry}>; exclude: ids never to suggest.
 */
export function pymk(me, adj, profiles, exclude = new Set(), k = 20) {
  const mine = adj.get(me) ?? new Set();
  const mutual = new Map();
  for (const f of mine) for (const c of adj.get(f) ?? []) {
    if (c === me || mine.has(c) || exclude.has(c)) continue;
    (mutual.get(c) ?? mutual.set(c, []).get(c)).push(f);
  }
  const p = profiles.get(me) ?? {};
  // same company/school also surfaces people with NO path yet (colleagues who just joined)
  for (const [c, q] of profiles) {
    if (c !== me && !mine.has(c) && !exclude.has(c) && !mutual.has(c) && ((p.company && q.company === p.company) || (p.school && q.school === p.school))) mutual.set(c, []);
  }
  return [...mutual].map(([c, via]) => {
    const q = profiles.get(c) ?? {};
    const reasons = [];
    if (via.length) reasons.push(`${via.length} mutual connection${via.length > 1 ? 's' : ''}`);
    const sameCompany = !!p.company && q.company === p.company; if (sameCompany) reasons.push(`also works at ${q.company}`);
    const sameSchool = !!p.school && q.school === p.school; if (sameSchool) reasons.push(`also studied at ${q.school}`);
    const sameIndustry = !!p.industry && q.industry === p.industry; if (sameIndustry) reasons.push(`${q.industry}`);
    const score = 2 * Math.log(1 + via.length) + 2.5 * sameCompany + 1.5 * sameSchool + 0.5 * sameIndustry;
    return { user_id: c, mutuals: via.length, via: via.slice(0, 3), reasons, score: Number(score.toFixed(4)) };
  }).sort((a, b) => b.score - a.score || b.mutuals - a.mutuals || (a.user_id < b.user_id ? -1 : 1)).slice(0, k);
}

// ------------------------------------------------------------------ feed relevance
/** LinkedIn's feed is relevance-first: who (degree, mutuals, same company/school) beats when. */
export function feedScore({ degree, mutuals = 0, sameCompany = false, sameSchool = false, reactions = 0, comments = 0, ageMs }) {
  const closeness = degree === 1 ? 1 : degree === 2 ? 0.5 : 0.2;
  const trust = Math.min(1, Math.log10(1 + mutuals) / 1.5);
  const engagement = Math.min(1, Math.log10(1 + reactions + 2 * comments) / 3);
  const recency = 0.5 ** (ageMs / (24 * 3600_000));
  return Number((0.25 * closeness + 0.1 * trust + 0.2 * sameCompany + 0.1 * sameSchool + 0.2 * engagement + 0.15 * recency).toFixed(5));
}

// ------------------------------------------------------------------ jobs
const words = (s) => new Set(String(s).toLowerCase().split(/[^a-z0-9+#]+/).filter((w) => w.length > 1));
const jaccard = (a, b) => { const A = words(a); const B = words(b); const i = [...A].filter((x) => B.has(x)).length; return i / (A.size + B.size - i || 1); };
/** Profile-to-job match: skills coverage, title similarity (to headline + past applications), seniority, location. */
export function jobScore(profile, job, appliedTitles = []) {
  const have = new Set((profile.skills ?? []).map((s) => s.toLowerCase()));
  const need = (job.skills ?? []).map((s) => s.toLowerCase());
  const coverage = need.length ? need.filter((s) => have.has(s)).length / need.length : 0;
  const title = Math.max(jaccard(job.title, profile.headline ?? ''), ...appliedTitles.map((t) => jaccard(job.title, t)));
  const years = profile.years ?? 0;
  const seniority = years >= (job.min_years ?? 0) ? 1 : Math.max(0, 1 - ((job.min_years - years) / 3));
  const location = job.remote || !job.location || job.location === profile.location ? 1 : 0.3;
  return { score: Number((0.45 * coverage + 0.2 * title + 0.2 * seniority + 0.15 * location).toFixed(4)), coverage: Number(coverage.toFixed(2)), title_sim: Number(title.toFixed(2)) };
}

// ------------------------------------------------------------------ notifications
export const PRIORITY = { CONNECTION_REQUESTED: 'high', CONNECTION_ACCEPTED: 'high', MESSAGE: 'high', JOB_MATCH: 'low' };
export const jobDigest = (titles) => (titles.length === 1 ? `New job for you: ${titles[0]}` : `${titles.length} new jobs match your skills, including ${titles[0]}`);
