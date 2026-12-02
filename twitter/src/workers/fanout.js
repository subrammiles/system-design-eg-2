// Fan-out workers (run N; Kafka spreads the author-keyed partitions).
//
//   TWEET_CREATED  author below the threshold -> PUSH: page through the followers (keyset) and ZADD the
//                  id into each ACTIVE follower's home timeline (tl:{uid}, capped at 800). Idempotent:
//                  a redelivered event re-adds the same member - no duplicates.
//                  author at/above the threshold (celebrity) -> nothing written; followers PULL at read.
//                  Replies are not fanned out (they live in the thread).
//   FOLLOWED       backfill the new followee's recent tweets into the follower's timeline
//   UNFOLLOWED     remove them again
import { config } from '../shared/config.js';
import { consume, createCassandra, createPg, createRedis, retry } from '../shared/clients.js';
import { decodeSnowflake, fanoutStrategy } from '../shared/rules.js';
import { TweetStore } from '../shared/tweets.js';

const pool = createPg(5);
await retry('postgres', () => pool.query('SELECT 1 FROM follows LIMIT 1'));
const redis = createRedis();
const cass = createCassandra();
await retry('cassandra', () => cass.connect());
const store = new TweetStore({ cass, redis, pool });
const F = config.feed;
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), '[fanout]', ...a);

async function push(timelineOwners, id) {
  const ms = decodeSnowflake(id).ms;
  const m = redis.pipeline();
  for (const u of timelineOwners) m.zadd(`tl:${u}`, ms, id).zremrangebyrank(`tl:${u}`, 0, -(F.timelineSize + 1));
  await m.exec();
}

await consume('fanout', [config.topics.tweets], async (e) => {
  if (e.type === 'TWEET_CREATED') {
    const t = e.tweet;
    if (t.kind === 'REPLY') return;
    if (await redis.exists(`tlbuilt:${t.user_id}`)) await push([t.user_id], t.tweet_id); // own timeline
    const { followers_count: n } = (await pool.query('SELECT followers_count FROM users WHERE user_id = $1', [t.user_id])).rows[0];
    if (fanoutStrategy(n, F.celebrityFollowers) === 'pull') {
      await redis.hincrby('stats:fanout', 'pull_skipped_writes', n);
      log(`${t.handle} has ${n} followers -> no fan-out (pulled at read time), ${n} writes avoided`);
      return;
    }
    let cursor = ''; let written = 0; let skipped = 0;
    for (;;) {
      const page = (await pool.query('SELECT follower_id FROM follows WHERE followee_id = $1 AND follower_id > $2 ORDER BY follower_id LIMIT 1000', [t.user_id, cursor])).rows.map((r) => r.follower_id);
      if (!page.length) break;
      cursor = page.at(-1);
      // only active users have a materialised timeline; inactive ones get rebuilt on their next visit
      const active = await redis.pipeline(page.map((f) => ['exists', `tlbuilt:${f}`])).exec();
      const targets = page.filter((_, i) => active[i][1]);
      skipped += page.length - targets.length;
      await push(targets, t.tweet_id);
      written += targets.length;
    }
    await redis.hincrby('stats:fanout', 'pushed_writes', written);
    await redis.hincrby('stats:fanout', 'inactive_skipped', skipped);
  } else if (e.type === 'FOLLOWED') {
    if (!(await redis.exists(`tlbuilt:${e.follower}`)) || (await redis.sismember('celebs', e.followee))) return;
    for (const id of await store.userTweetIds(e.followee, { limit: 20 })) await push([e.follower], id);
  } else if (e.type === 'UNFOLLOWED') {
    const recent = await store.userTweetIds(e.followee, { limit: F.timelineSize });
    if (recent.length) await redis.zrem(`tl:${e.follower}`, ...recent);
  }
}, { concurrency: 3 });
log('consuming', config.topics.tweets);
