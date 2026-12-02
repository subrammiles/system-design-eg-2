// Notification service: events -> PRIORITY TRIAGE.
//   high (connection request/accept, message while offline) -> stored + pushed immediately
//   low  (job matches)                                       -> one digest per member per window
import { config } from '../shared/config.js';
import { consume, createPg, createRedis, retry } from '../shared/clients.js';
import { PRIORITY, jobDigest } from '../shared/rules.js';

const pool = createPg(3);
await retry('postgres', () => pool.query('SELECT 1 FROM notifications LIMIT 1'));
const redis = createRedis();
const TEXT = {
  CONNECTION_REQUESTED: (e) => `${e.actor_handle} wants to connect`,
  CONNECTION_ACCEPTED: (e) => `${e.actor_handle} accepted your invitation`,
  MESSAGE: (e) => `${e.actor_handle} sent you a message`,
};
async function deliver(userId, kind, priority, text) {
  await pool.query('INSERT INTO notifications (user_id, kind, priority, text) VALUES ($1, $2, $3, $4)', [userId, kind, priority, text]);
  await redis.publish(`notify:${userId}`, JSON.stringify({ type: 'notification', kind, priority, text, at: Date.now() }));
}

await consume('notifier', [config.topics.graph, config.topics.messages, config.topics.jobs], async (e) => {
  if (PRIORITY[e.type] === 'high') return deliver(e.target, e.type, 'high', TEXT[e.type](e));
  if (e.type === 'JOB_POSTED') {
    // members with at least 2 of the job's skills (GIN index on users.skills); queued for the digest
    const users = (await pool.query(`SELECT user_id FROM users WHERE skills && $1 AND cardinality(ARRAY(SELECT unnest(skills) INTERSECT SELECT unnest($1::text[]))) >= 2`, [e.skills])).rows;
    const m = redis.multi();
    for (const { user_id: u } of users) m.rpush(`jobdigest:${u}`, `${e.title} at ${e.company}`).sadd('jobdigest:pending', u);
    await m.exec();
  }
  return undefined;
});
setInterval(async () => {
  for (const u of await redis.smembers('jobdigest:pending')) {
    const [titles] = (await redis.multi().lrange(`jobdigest:${u}`, 0, -1).del(`jobdigest:${u}`).srem('jobdigest:pending', u).exec()).map((x) => x[1]);
    if (titles?.length) await deliver(u, 'JOB_MATCH', 'low', jobDigest(titles));
  }
}, config.notifications.digestMs).unref();
console.log(`[notifier] consuming (job digest every ${config.notifications.digestMs / 1000}s)`);
