// Tweet store: Cassandra (source of truth) + Redis cache, and "hydration" (ids -> renderable tweets).
//   tweets       by id
//   user_tweets  a user's tweets newest first: profile, pull model, feed rebuild
//   replies      thread under a tweet
// A retweet is a POINTER (kind RETWEET, parent_id): no text copied. Deleting the original makes every
// retweet render as "unavailable".
import cassandra from 'cassandra-driver';
import { decodeSnowflake } from './rules.js';

const Long = cassandra.types.Long;
const L = (id) => Long.fromString(String(id));

export class TweetStore {
  constructor({ cass, redis, pool }) { Object.assign(this, { cass, redis, pool }); }

  async insert(t) {
    const q = [
      { query: 'INSERT INTO tweets (tweet_id, user_id, handle, text, kind, parent_id, created_at, deleted) VALUES (?, ?, ?, ?, ?, ?, ?, false)',
        params: [L(t.tweet_id), t.user_id, t.handle, t.text ?? null, t.kind, t.parent_id ? L(t.parent_id) : null, new Date(decodeSnowflake(t.tweet_id).ms)] },
      { query: 'INSERT INTO user_tweets (user_id, tweet_id, kind) VALUES (?, ?, ?)', params: [t.user_id, L(t.tweet_id), t.kind] },
    ];
    if (t.kind === 'REPLY') q.push({ query: 'INSERT INTO replies (parent_id, tweet_id) VALUES (?, ?)', params: [L(t.parent_id), L(t.tweet_id)] });
    await this.cass.batch(q, { prepare: true, logged: false });
    await this.redis.set(`tw:${t.tweet_id}`, JSON.stringify({ ...t, deleted: false, created_at: decodeSnowflake(t.tweet_id).ms }), 'EX', 3600);
  }

  async markDeleted(id) {
    await this.cass.execute('UPDATE tweets SET deleted = true WHERE tweet_id = ?', [L(id)], { prepare: true });
    await this.redis.del(`tw:${id}`);
  }

  /** Raw tweets by id (cache, then Cassandra). */
  async raw(ids) {
    if (!ids.length) return new Map();
    const cached = await this.redis.mget(ids.map((i) => `tw:${i}`));
    const out = new Map();
    const miss = [];
    ids.forEach((id, i) => (cached[i] ? out.set(id, JSON.parse(cached[i])) : miss.push(id)));
    if (miss.length) {
      const rows = (await this.cass.execute('SELECT * FROM tweets WHERE tweet_id IN ?', [miss.map(L)], { prepare: true })).rows;
      const m = this.redis.multi();
      for (const r of rows) {
        const t = { tweet_id: r.tweet_id.toString(), user_id: r.user_id, handle: r.handle, text: r.text, kind: r.kind, parent_id: r.parent_id?.toString() ?? null,
          created_at: r.created_at.getTime(), deleted: Boolean(r.deleted) };
        out.set(t.tweet_id, t);
        m.set(`tw:${t.tweet_id}`, JSON.stringify(t), 'EX', 3600);
      }
      await m.exec();
    }
    return out;
  }

  /** Sharded counter read: SUM over the shards. */
  async likeCounts(ids) {
    if (!ids.length) return new Map();
    const rows = (await this.pool.query('SELECT tweet_id, sum(n)::bigint AS n FROM like_counter WHERE tweet_id = ANY($1) GROUP BY tweet_id', [ids])).rows;
    return new Map(rows.map((r) => [r.tweet_id, Number(r.n)]));
  }

  /** ids -> renderable tweets (retweet pointers resolved, counts attached), in the given order. */
  async hydrate(ids) {
    const base = await this.raw(ids);
    const parents = [...base.values()].filter((t) => t.kind === 'RETWEET' && t.parent_id).map((t) => t.parent_id);
    const par = await this.raw([...new Set(parents)]);
    const all = [...new Set([...ids, ...parents])];
    const [likes, stats] = await Promise.all([this.likeCounts(all), Promise.all(all.map((id) => this.redis.hgetall(`stats:${id}`)))]);
    const st = new Map(all.map((id, i) => [id, stats[i]]));
    const view = (t) => ({ tweet_id: t.tweet_id, user_id: t.user_id, handle: t.handle, text: t.text, kind: t.kind, parent_id: t.parent_id,
      created_at: t.created_at, likes: likes.get(t.tweet_id) ?? 0, retweets: Number(st.get(t.tweet_id)?.retweets ?? 0), replies: Number(st.get(t.tweet_id)?.replies ?? 0) });
    const out = [];
    for (const id of ids) {
      const t = base.get(id);
      if (!t || t.deleted) continue;
      if (t.kind === 'RETWEET') {
        const p = par.get(t.parent_id);
        out.push({ ...view(t), original: p && !p.deleted ? view(p) : { unavailable: true, text: 'This post is unavailable' } });
      } else out.push(view(t));
    }
    return out;
  }

  /** A user's tweet ids, newest first, optionally older than `before` / newer than `after`. */
  async userTweetIds(userId, { before, after, limit = 50 } = {}) {
    let q = 'SELECT tweet_id, kind FROM user_tweets WHERE user_id = ?';
    const p = [userId];
    if (before) { q += ' AND tweet_id < ?'; p.push(L(before)); }
    if (after) { q += ' AND tweet_id > ?'; p.push(L(after)); }
    q += ` LIMIT ${limit}`;
    return (await this.cass.execute(q, p, { prepare: true })).rows.filter((r) => r.kind !== 'REPLY').map((r) => r.tweet_id.toString());
  }

  async replyIds(parentId, limit = 50) {
    return (await this.cass.execute(`SELECT tweet_id FROM replies WHERE parent_id = ? LIMIT ${limit}`, [L(parentId)], { prepare: true })).rows.map((r) => r.tweet_id.toString());
  }
}
