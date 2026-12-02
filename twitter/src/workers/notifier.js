// Notification service: engagement events -> PRIORITY TRIAGE.
//   high (FOLLOW, REPLY, MENTION)  -> delivered immediately (stored + real-time push)
//   low  (LIKE, RETWEET)           -> collected and delivered as ONE digest per tweet every DIGEST_MS
//                                     ("bob and 23 others liked your tweet") - a viral tweet must not
//                                     buzz its author's phone a thousand times a minute
import { config } from '../shared/config.js';
import { consume, createPg, createRedis, retry } from '../shared/clients.js';
import { PRIORITY, digestText } from '../shared/rules.js';

const pool = createPg(3);
await retry('postgres', () => pool.query('SELECT 1 FROM notifications LIMIT 1'));
const redis = createRedis();
const TEXT = { FOLLOW: (e) => `${e.actor} followed you`, REPLY: (e) => `${e.actor} replied to your tweet`, MENTION: (e) => `${e.actor} mentioned you` };

async function deliver(userId, kind, priority, text, tweetId) {
  await pool.query('INSERT INTO notifications (user_id, kind, priority, text, tweet_id) VALUES ($1, $2, $3, $4, $5)', [userId, kind, priority, text, tweetId ?? null]);
  await redis.publish(`notify:${userId}`, JSON.stringify({ kind, priority, text, tweet_id: tweetId, at: Date.now() }));
}

await consume('notifier', [config.topics.engagements], async (e) => {
  const p = PRIORITY[e.type];
  if (!p) return;
  if (p === 'high') return deliver(e.target_user, e.type, 'high', TEXT[e.type](e), e.tweet_id);
  const k = `digest:${e.target_user}:${e.type}:${e.tweet_id}`;
  await redis.multi().rpush(k, e.actor).sadd('digest:pending', k).exec();
  return undefined;
});

setInterval(async () => {
  for (const k of await redis.smembers('digest:pending')) {
    const [actors] = (await redis.multi().lrange(k, 0, -1).del(k).srem('digest:pending', k).exec()).map((x) => x[1]);
    if (!actors?.length) continue;
    const [, user, kind, tweet] = k.split(':');
    await deliver(user, kind, 'low', digestText(kind, actors), tweet);
  }
}, config.notifications.digestMs).unref();
console.log(`[notifier] consuming ${config.topics.engagements} (low-priority digest every ${config.notifications.digestMs / 1000}s)`);
