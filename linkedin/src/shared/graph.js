// Graph service: adjacency lists cached in Redis (source of truth: PostgreSQL `connections`).
//   conn:{user}  SET of 1st-degree connections   (loaded from PG on miss, write-through on accept/remove)
//   deg2:{user}  SET of 2nd-degree connections   (computed on demand, cached, invalidated on graph change)
// Both sets carry a sentinel member so "loaded, but empty" differs from "not cached".
import { config } from './config.js';
import { bfs, bidirectionalBfs, pymk } from './rules.js';

const NIL = '·';
const strip = (xs) => xs.filter((x) => x !== NIL);

export class Graph {
  constructor(pool, redis) { this.pool = pool; this.redis = redis; }

  /** Adjacency lists for many users in one round trip (+ one SQL query for the cache misses). */
  async neighbors(ids) {
    const r = await this.redis.pipeline(ids.map((id) => ['smembers', `conn:${id}`])).exec();
    const out = new Map();
    const miss = [];
    ids.forEach((id, i) => (r[i][1].length ? out.set(id, strip(r[i][1])) : miss.push(id)));
    if (miss.length) {
      const rows = (await this.pool.query(`SELECT user_lo, user_hi FROM connections WHERE status = 'ACCEPTED' AND (user_lo = ANY($1) OR user_hi = ANY($1))`, [miss])).rows;
      const want = new Set(miss);
      for (const id of miss) out.set(id, []);
      for (const { user_lo: a, user_hi: b } of rows) { if (want.has(a)) out.get(a).push(b); if (want.has(b)) out.get(b).push(a); }
      const p = this.redis.pipeline();
      for (const id of miss) p.sadd(`conn:${id}`, NIL, ...out.get(id)).expire(`conn:${id}`, config.graph.adjTtlS);
      await p.exec();
    }
    return out;
  }
  async connections(id) { return (await this.neighbors([id])).get(id); }

  /** Write-through after a committed accept/remove; every 2nd-degree set that could change is dropped. */
  async edgeChanged(a, b, added) {
    const [na, nb] = [await this.connections(a), await this.connections(b)];
    const p = this.redis.pipeline();
    for (const [x, y] of [[a, b], [b, a]]) {
      if (added) p.sadd(`conn:${x}`, y); else p.srem(`conn:${x}`, y);
    }
    // a's 2nd degree changes, and so does that of everyone directly connected to a or b
    p.del(...[a, b, ...na, ...nb].map((x) => `deg2:${x}`));
    await p.exec();
  }

  /** 2nd-degree set: union of my connections' connections, minus me and my 1st degree. Cached. */
  async secondDegree(id) {
    const cached = await this.redis.smembers(`deg2:${id}`);
    if (cached.length) return { set: new Set(strip(cached)), cached: true };
    const first = await this.connections(id);
    const firstSet = new Set(first);
    const set = new Set();
    if (first.length) for (const ns of (await this.neighbors(first)).values()) for (const x of ns) if (x !== id && !firstSet.has(x)) set.add(x);
    await this.redis.multi().sadd(`deg2:${id}`, NIL, ...set).expire(`deg2:${id}`, config.graph.deg2TtlS).exec();
    return { set, cached: false };
  }

  async mutuals(a, b) {
    const [na, nb] = [new Set(await this.connections(a)), await this.connections(b)];
    return nb.filter((x) => na.has(x));
  }

  /** 1st: adjacency lookup. 2nd: cached 2nd-degree set. 3rd: bi-directional BFS. Farther: out of network. */
  async degree(a, b, { compare = false } = {}) {
    if (a === b) return { degree: 0, path: [a], via: 'self' };
    if ((await this.connections(a)).includes(b)) return { degree: 1, path: [a, b], via: 'adjacency list' };
    const d2 = await this.secondDegree(a);
    if (d2.set.has(b)) return { degree: 2, path: [a, (await this.mutuals(a, b))[0], b], via: `2nd-degree set (${d2.cached ? 'cache hit' : 'computed + cached'})` };
    const get = (ids) => this.neighbors(ids);
    const r = await bidirectionalBfs(a, b, get, config.graph.maxDegree);
    const out = { degree: r.degree, path: r.path, via: 'bi-directional BFS', lists_fetched: r.fetched };
    if (compare) out.unidirectional_lists_fetched = (await bfs(a, b, get, config.graph.maxDegree)).fetched;
    return out;
  }

  /** People You May Know for one user (used by the PYMK worker, and inline on a cold read). */
  async computePymk(id) {
    const first = await this.connections(id);
    const adj = new Map([[id, new Set(first)]]);
    for (const [u, ns] of await this.neighbors(first)) adj.set(u, new Set(ns));
    const me = (await this.pool.query('SELECT company, school, industry FROM users WHERE user_id = $1', [id])).rows[0] ?? {};
    const twoHop = new Set([...adj.values()].flatMap((s) => [...s]));
    const rows = (await this.pool.query(`SELECT user_id, company, school, industry FROM users
      WHERE user_id = ANY($1) OR (company IS NOT NULL AND company = $2) OR (school IS NOT NULL AND school = $3) LIMIT 5000`, [[...twoHop], me.company, me.school])).rows;
    const profiles = new Map(rows.map((r) => [r.user_id, r]));
    profiles.set(id, me);
    // never suggest people with a pending/rejected request either way, or anyone blocked
    const exclude = new Set((await this.pool.query(`SELECT CASE WHEN user_lo = $1 THEN user_hi ELSE user_lo END AS other FROM connections
      WHERE (user_lo = $1 OR user_hi = $1) AND status <> 'ACCEPTED'`, [id])).rows.map((r) => r.other));
    return pymk(id, adj, profiles, exclude, config.pymk.size);
  }
}
