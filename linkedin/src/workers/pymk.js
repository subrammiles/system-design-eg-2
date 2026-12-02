// People You May Know - precomputed, not computed per page view.
//   graph change (request / accept / remove) -> recompute for both members and their connections
//   profile change (new company / school)    -> recompute for that member
// Result: pymk:{user} in Redis; the API just reads it.
import { config } from '../shared/config.js';
import { consume, createPg, createRedis, retry } from '../shared/clients.js';
import { Graph } from '../shared/graph.js';

const pool = createPg(5);
await retry('postgres', () => pool.query('SELECT 1 FROM connections LIMIT 1'));
const redis = createRedis();
const graph = new Graph(pool, redis);

async function recompute(ids) {
  for (const u of ids) {
    const list = await graph.computePymk(u);
    await redis.set(`pymk:${u}`, JSON.stringify({ computed_at: new Date().toISOString(), source: 'pymk worker', list }), 'EX', 24 * 3600);
  }
  await redis.hincrby('stats:pymk', 'recomputed', ids.length);
}
await consume('pymk', [config.topics.graph, config.topics.profiles], async (e) => {
  if (e.type === 'PROFILE_UPSERTED') return recompute([e.user_id]);
  const affected = new Set(e.users);
  if (e.type !== 'CONNECTION_REQUESTED') for (const u of e.users) for (const c of (await graph.connections(u)).slice(0, 200)) affected.add(c);
  return recompute([...affected]);
}, { concurrency: 3 });
console.log('[pymk] consuming graph, profiles');
