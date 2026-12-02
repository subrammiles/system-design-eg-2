// TAO-style graph store: objects + associations in PostgreSQL behind a Redis cache tier.
//   reads:  read-through (miss -> load from PG -> fill cache); hit/miss counters in stats:tao
//   writes: inside a PG transaction; cache changes are applied only AFTER the commit (write-through),
//           so readers never see an edge the database rolled back
//   cache keys:  obj:{id} (JSON)   al:{id1}:{atype} (ZSET id2 -> time ms, with a sentinel)   ac:{id1}:{atype}
import { randomBytes } from 'node:crypto';
import { config } from './config.js';
import { withTx } from './clients.js';

const NIL = '·';
export const INVERSE = { FRIEND: 'FRIEND', AUTHORED: 'AUTHORED_BY', AUTHORED_BY: 'AUTHORED', LIKES: 'LIKED_BY', LIKED_BY: 'LIKES',
  HAS_COMMENT: 'COMMENT_ON', COMMENT_ON: 'HAS_COMMENT', SHARED_AS: 'SHARE_OF', SHARE_OF: 'SHARED_AS', FOLLOWS: 'FOLLOWED_BY', FOLLOWED_BY: 'FOLLOWS' };
const SHARDED = new Set(['LIKED_BY', 'SHARED_AS']); // counts that can get hot: spread over rows

export class Tao {
  constructor(pool, redis) { this.pool = pool; this.redis = redis; }
  #stat(field, n = 1) { return n ? this.redis.hincrby('stats:tao', field, n) : null; }

  // ---------------------------------------------------------------- objects
  async objGet(ids) {
    if (!ids.length) return new Map();
    const cached = await this.redis.mget(ids.map((i) => `obj:${i}`));
    const out = new Map();
    const miss = [];
    ids.forEach((id, i) => (cached[i] ? out.set(id, JSON.parse(cached[i])) : miss.push(id)));
    if (miss.length) {
      const rows = (await this.pool.query('SELECT id, otype, data, created_at, deleted FROM objects WHERE id = ANY($1)', [miss])).rows;
      const p = this.redis.pipeline();
      for (const r of rows) {
        const o = { id: r.id, otype: r.otype, ...r.data, created_at: r.created_at.getTime(), deleted: r.deleted };
        out.set(r.id, o); p.set(`obj:${r.id}`, JSON.stringify(o), 'EX', config.tao.objTtlS);
      }
      await p.exec();
    }
    await this.#stat('obj_hit', ids.length - miss.length); await this.#stat('obj_miss', miss.length);
    return out;
  }
  async obj(id) { return (await this.objGet([id])).get(id) ?? null; }

  // ---------------------------------------------------------------- associations
  /** id2s of (id1, atype), newest first, optionally only newer than sinceMs. Batched for many id1s. */
  async assocRangeMany(id1s, atype, { sinceMs = 0, limit = 10_000 } = {}) {
    if (!id1s.length) return new Map();
    const keys = id1s.map((i) => `al:${i}:${atype}`);
    const ex = await this.redis.pipeline(keys.map((k) => ['exists', k])).exec();
    const miss = id1s.filter((_, i) => !ex[i][1]);
    if (miss.length) {
      const rows = (await this.pool.query('SELECT id1, id2, time FROM assocs WHERE id1 = ANY($1) AND atype = $2 ORDER BY time DESC', [miss, atype])).rows;
      const p = this.redis.pipeline();
      for (const id of miss) p.zadd(`al:${id}:${atype}`, -1, NIL).expire(`al:${id}:${atype}`, config.tao.assocTtlS);
      for (const r of rows) p.zadd(`al:${r.id1}:${atype}`, r.time.getTime(), r.id2);
      await p.exec();
    }
    await this.#stat('assoc_hit', id1s.length - miss.length); await this.#stat('assoc_miss', miss.length);
    const r = await this.redis.pipeline(keys.map((k) => ['zrevrangebyscore', k, '+inf', sinceMs || 0, 'WITHSCORES', 'LIMIT', 0, limit])).exec();
    return new Map(id1s.map((id, i) => {
      const flat = r[i][1]; const out = [];
      for (let j = 0; j < flat.length; j += 2) if (flat[j] !== NIL) out.push({ id2: flat[j], time: Number(flat[j + 1]) });
      return [id, out];
    }));
  }
  async assocRange(id1, atype, opts) { return (await this.assocRangeMany([id1], atype, opts)).get(id1); }
  async assocIds(id1, atype) { return (await this.assocRange(id1, atype)).map((x) => x.id2); }
  async assocExists(id1, atype, id2) { await this.assocRange(id1, atype); return (await this.redis.zscore(`al:${id1}:${atype}`, id2)) !== null; }
  async assocCount(id1, atype) {
    const c = await this.redis.get(`ac:${id1}:${atype}`);
    if (c !== null) { await this.#stat('count_hit'); return Number(c); }
    await this.#stat('count_miss');
    const n = Number((await this.pool.query('SELECT COALESCE(sum(n), 0)::bigint AS n FROM assoc_counts WHERE id1 = $1 AND atype = $2', [id1, atype])).rows[0].n);
    await this.redis.set(`ac:${id1}:${atype}`, n, 'EX', config.tao.assocTtlS, 'NX');
    return n;
  }

  // ---------------------------------------------------------------- writes
  /** Run fn(w) in one PG transaction; w.objAdd / w.assocAdd / w.assocDel queue cache updates applied after COMMIT. */
  async write(fn) {
    const after = [];
    const run = async (c) => {
      const w = {
        c,
        objAdd: async (otype, data, id = `${otype[0].toLowerCase()}${Date.now().toString(36)}${randomBytes(4).toString('hex')}`) => {
          const r = (await c.query('INSERT INTO objects (id, otype, data) VALUES ($1, $2, $3) RETURNING created_at', [id, otype, data])).rows[0];
          return { id, otype, ...data, created_at: r.created_at.getTime(), deleted: false };
        },
        objUpdate: async (id, patch, deleted) => {
          await c.query('UPDATE objects SET data = data || $2, deleted = COALESCE($3, deleted) WHERE id = $1', [id, patch, deleted ?? null]);
          after.push(['del', `obj:${id}`]);
        },
        assocAdd: async (id1, atype, id2, data = {}) => {
          let added = false;
          for (const [a, t, b] of [[id1, atype, id2], ...(INVERSE[atype] ? [[id2, INVERSE[atype], id1]] : [])]) {
            const r = await c.query('INSERT INTO assocs (id1, atype, id2, data) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING RETURNING time', [a, t, b, data]);
            if (!r.rowCount) continue;
            added = true;
            const shard = SHARDED.has(t) ? Math.floor(Math.random() * config.counterShards) : 0;
            await c.query('INSERT INTO assoc_counts (id1, atype, shard, n) VALUES ($1, $2, $3, 1) ON CONFLICT (id1, atype, shard) DO UPDATE SET n = assoc_counts.n + 1', [a, t, shard]);
            after.push(['zaddxx', `al:${a}:${t}`, r.rows[0].time.getTime(), b], ['incrxx', `ac:${a}:${t}`, 1]);
          }
          return added;
        },
        assocDel: async (id1, atype, id2) => {
          for (const [a, t, b] of [[id1, atype, id2], ...(INVERSE[atype] ? [[id2, INVERSE[atype], id1]] : [])]) {
            const r = await c.query('DELETE FROM assocs WHERE id1 = $1 AND atype = $2 AND id2 = $3', [a, t, b]);
            if (!r.rowCount) continue;
            await c.query('UPDATE assoc_counts SET n = n - 1 WHERE id1 = $1 AND atype = $2 AND shard = (SELECT shard FROM assoc_counts WHERE id1 = $1 AND atype = $2 AND n > 0 LIMIT 1)', [a, t]);
            after.push(['zrem', `al:${a}:${t}`, b], ['incrxx', `ac:${a}:${t}`, -1]);
          }
        },
      };
      return fn(w);
    };
    const out = await withTx(this.pool, run);
    if (after.length) {
      const p = this.redis.pipeline();
      // update cached lists/counts in place only if they're cached; otherwise the next read loads fresh rows
      for (const [op, key, a, b] of after) {
        if (op === 'del') p.del(key);
        else if (op === 'zaddxx') p.eval("if redis.call('exists', KEYS[1]) == 1 then return redis.call('zadd', KEYS[1], ARGV[1], ARGV[2]) end return 0", 1, key, a, b);
        else if (op === 'incrxx') p.eval("if redis.call('exists', KEYS[1]) == 1 then return redis.call('incrby', KEYS[1], ARGV[1]) end return 0", 1, key, a);
        else if (op === 'zrem') p.zrem(key, a);
      }
      await p.exec();
    }
    return out;
  }
}
