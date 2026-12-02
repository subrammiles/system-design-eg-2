// Search indexer + trends: tweet events -> Elasticsearch (text, hashtags) and per-minute hashtag counts
// in Redis (trending = sum over the last 15 one-minute buckets).
import { config } from '../shared/config.js';
import { consume, createRedis, es, retry } from '../shared/clients.js';
import { decodeSnowflake } from '../shared/rules.js';

const redis = createRedis();
await retry('elasticsearch', () => es('GET', '/tweets/_count'));
await consume('indexer', [config.topics.tweets], async (e) => {
  if (e.type === 'TWEET_DELETED') { await es('DELETE', `/tweets/_doc/${e.tweet_id}`).catch(() => {}); return; }
  if (e.type !== 'TWEET_CREATED' || e.tweet.kind === 'RETWEET') return;
  const t = e.tweet;
  await es('PUT', `/tweets/_doc/${t.tweet_id}`, { tweet_id: t.tweet_id, text: t.text, hashtags: e.hashtags, handle: t.handle, created_at: decodeSnowflake(t.tweet_id).ms });
  const minute = Math.floor(Date.now() / 60_000);
  const m = redis.multi();
  for (const h of e.hashtags) m.zincrby(`trend:${minute}`, 1, h);
  await m.expire(`trend:${minute}`, 3600).exec();
}, { concurrency: 3 });
console.log('[indexer] consuming', config.topics.tweets);
