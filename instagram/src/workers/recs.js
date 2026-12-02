// Offline recommendation job ("Spark"): runs on a schedule (or when triggered), NOT per request.
//   1. interactions = follows + likes (user liked a post by account X = interest in X)
//   2. matrix factorization (SGD, implicit feedback) -> a vector per user and per account
//   3. per user: suggested accounts = highest dot product among accounts not yet followed
//              explore = the most-liked recent posts of those accounts
//   4. results -> Redis; the app just reads them (no ML on the request path)
import { config } from '../shared/config.js';
import { createPg, createRedis, retry } from '../shared/clients.js';
import { recommend, trainMF } from '../shared/rules.js';

const pool = createPg(3);
await retry('postgres', () => pool.query('SELECT 1 FROM follows LIMIT 1'));
const redis = createRedis();
const sub = createRedis('redis-sub');

async function run() {
  const t0 = Date.now();
  const follows = (await pool.query('SELECT follower_id, followee_id FROM follows')).rows.map((r) => [r.follower_id, r.followee_id]);
  const likes = (await pool.query('SELECT l.user_id, p.user_id AS author FROM likes l JOIN posts p USING (post_id) WHERE l.user_id <> p.user_id')).rows.map((r) => [r.user_id, r.author]);
  if (!follows.length) return;
  const model = trainMF([...follows, ...likes], { dims: config.recs.dims, epochs: config.recs.epochs });
  const followingOf = new Map();
  for (const [u, f] of follows) (followingOf.get(u) ?? followingOf.set(u, new Set()).get(u)).add(f);
  const m = redis.multi();
  let users = 0;
  for (const u of model.U.keys()) {
    const sugg = recommend(model, u, followingOf.get(u) ?? new Set(), 20);
    const top = sugg.slice(0, 5);
    const explore = top.length ? (await pool.query(`SELECT p.post_id FROM posts p LEFT JOIN likes l USING (post_id) WHERE p.user_id = ANY($1) AND p.created_at > now() - interval '7 days'
      GROUP BY p.post_id ORDER BY count(l.user_id) DESC, max(p.created_at) DESC LIMIT 20`, [top])).rows.map((r) => r.post_id) : [];
    m.set(`suggest:${u}`, JSON.stringify(sugg)).set(`explore:${u}`, JSON.stringify(explore));
    users++;
  }
  await m.set('recs:computed_at', new Date().toISOString()).exec();
  console.log(`[recs] ${follows.length + likes.length} interactions, ${model.V.size} accounts -> suggestions for ${users} users in ${Date.now() - t0} ms`);
}
let busy = false;
const go = () => { if (busy) return; busy = true; run().catch((e) => console.error('[recs]', e.message)).finally(() => { busy = false; }); };
await sub.subscribe('recs:run');
sub.on('message', go);
setInterval(go, config.recs.everyMs).unref();
console.log(`[recs] batch job every ${config.recs.everyMs / 1000}s (or on demand)`);
