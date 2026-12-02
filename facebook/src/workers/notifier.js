// Notification service.
//   OBSERVER: a post is the subject; its SUBSCRIBER edges (author + everyone who commented) are the
//   observers. A new comment notifies every observer except the actor.
//   TRIAGE + PRIORITY QUEUE: every notification gets HIGH / MEDIUM / LOW.
//     HIGH, MEDIUM -> a Redis sorted set scored (class, arrival): the dispatcher always pops the most
//                     urgent first, so a friend request jumps a backlog of likes
//     LOW          -> folded into a per-post digest, flushed every DIGEST_MS
import { config } from '../shared/config.js';
import { consume, createPg, createRedis, retry, sleep } from '../shared/clients.js';
import { classify, digestText, queueScore } from '../shared/rules.js';
import { Tao } from '../shared/tao.js';

const pool = createPg(4);
await retry('postgres', () => pool.query('SELECT 1 FROM notifications LIMIT 1'));
const redis = createRedis();
const blocking = createRedis('redis-blocking');
const tao = new Tao(pool, redis);
const N = config.notifications;
let seq = 0;

async function enqueue(cls, user, kind, text) {
  if (cls === 'LOW') throw new Error('low priority goes to the digest');
  const at = Date.now();
  await redis.zadd('pq', queueScore(cls, at), JSON.stringify({ user, kind, cls, text, at, n: seq++ }));
}
const handle = async (id) => (await tao.obj(id))?.handle ?? id;

await consume('notifier', [config.topics.events], async (e) => {
  if (e.type === 'FRIEND_REQUEST') return enqueue('HIGH', e.target, e.type, `${e.actor_name} sent you a friend request`);
  if (e.type === 'FRIEND_ACCEPTED') return enqueue('HIGH', e.target, e.type, `${e.actor_name} accepted your friend request`);
  if (e.type === 'SHARE') return enqueue(classify(e), e.target, e.type, `${e.actor_name} shared your post`);
  if (e.type === 'COMMENT') {
    const observers = (await tao.assocIds(e.post_id, 'SUBSCRIBER')).filter((u) => u !== e.actor);
    const author = await handle(e.post_author);
    for (const u of observers) {
      const role = u === e.post_author ? 'author' : 'subscriber';
      await enqueue(classify({ ...e, role }), u, 'COMMENT', role === 'author' ? `${e.actor_name} commented on your post` : `${e.actor_name} also commented on ${author}'s post`);
    }
    return undefined;
  }
  if (e.type === 'LIKE') {
    const cls = classify(e, { oldPostDays: N.oldPostDays });
    if (cls !== 'LOW') return enqueue(cls, e.target, 'LIKE', `${e.actor_name} liked ${e.what}`);
    const k = `digest:${e.target}:${e.post_id}`;
    await redis.multi().rpush(k, e.actor_name).hset('digest:what', k, e.what).sadd('digest:pending', k).exec();
  }
  return undefined;
});

async function deliver(user, kind, priority, text, queuedAt) {
  await sleep(N.pushMs); // the push provider (APNs / FCM) round trip: this is why a backlog forms
  await pool.query('INSERT INTO notifications (user_id, kind, priority, text, queued_at) VALUES ($1, $2, $3, $4, $5)', [user, kind, priority, text, queuedAt ? new Date(queuedAt) : null]);
  await redis.hincrby('stats:notify', priority, 1);
}
(async function dispatcher() {
  for (;;) {
    try {
      const r = await blocking.bzpopmin('pq', 5);
      if (!r) continue;
      const m = JSON.parse(r[1]);
      await deliver(m.user, m.kind, m.cls, m.text, m.at);
    } catch (err) { console.error('[dispatcher]', err.message); await sleep(500); }
  }
})();
setInterval(async () => {
  for (const k of await redis.smembers('digest:pending')) {
    const [actors, what] = (await redis.multi().lrange(k, 0, -1).hget('digest:what', k).del(k).hdel('digest:what', k).srem('digest:pending', k).exec()).map((x) => x[1]);
    if (actors?.length) await deliver(k.split(':')[1], 'LIKE', 'LOW', digestText('LIKE', actors, what));
  }
}, N.digestMs).unref();
console.log(`[notifier] consuming ${config.topics.events}; push ${N.pushMs} ms; digest every ${N.digestMs / 1000}s`);
