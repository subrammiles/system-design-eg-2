// Feed fan-out: POST_CREATED -> push the post id into each follower's precomputed feed (Redis ZSET),
// unless the author is a celebrity (then followers pull at read time). Idempotent (ZADD).
import { config } from '../shared/config.js';
import { consume, createPg, createRedis, retry } from '../shared/clients.js';

const pool = createPg(3);
await retry('postgres', () => pool.query('SELECT 1 FROM follows LIMIT 1'));
const redis = createRedis();
await consume('fanout', [config.topics.posts], async (e) => {
  const { followers_count: n } = (await pool.query('SELECT followers_count FROM users WHERE user_id = $1', [e.user_id])).rows[0];
  if (n >= config.feed.celebrityFollowers) { await redis.hincrby('stats:fanout', 'pull', 1); return; }
  const followers = (await pool.query('SELECT follower_id FROM follows WHERE followee_id = $1', [e.user_id])).rows.map((r) => r.follower_id);
  const m = redis.pipeline();
  for (const f of [...followers, e.user_id]) m.zadd(`tl:${f}`, e.at, e.post_id).zremrangebyrank(`tl:${f}`, 0, -(config.feed.size + 1));
  await m.exec();
  await redis.hincrby('stats:fanout', 'pushed_writes', followers.length + 1);
});
console.log('[fanout] consuming', config.topics.posts);
