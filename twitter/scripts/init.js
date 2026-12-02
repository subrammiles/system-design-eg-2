// One-shot setup (idempotent): PostgreSQL schema, Cassandra keyspace, Elasticsearch index, Kafka topics.
import cassandra from 'cassandra-driver';
import { readFile } from 'node:fs/promises';
import { createPg, es, kafka, retry } from '../src/shared/clients.js';
import { config } from '../src/shared/config.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1'));
await pool.query(await readFile(new URL('./schema.sql', import.meta.url), 'utf8'));
await pool.end();
console.log('postgres: schema ready');

const cass = new cassandra.Client({ contactPoints: config.cassandra.contactPoints, localDataCenter: 'datacenter1' });
await retry('cassandra', () => cass.connect());
for (const q of [
  `CREATE KEYSPACE IF NOT EXISTS twitter WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}`,
  // the tweet itself, by id
  `CREATE TABLE IF NOT EXISTS twitter.tweets (tweet_id bigint PRIMARY KEY, user_id text, handle text, text text, kind text, parent_id bigint, created_at timestamp, deleted boolean)`,
  // a user's tweets, newest first (profile page + pull model for celebrities + feed rebuild)
  `CREATE TABLE IF NOT EXISTS twitter.user_tweets (user_id text, tweet_id bigint, kind text, PRIMARY KEY ((user_id), tweet_id)) WITH CLUSTERING ORDER BY (tweet_id DESC)`,
  // a conversation thread
  `CREATE TABLE IF NOT EXISTS twitter.replies (parent_id bigint, tweet_id bigint, PRIMARY KEY ((parent_id), tweet_id))`,
]) await cass.execute(q);
await cass.shutdown();
console.log('cassandra: twitter.tweets, user_tweets, replies');

await retry('elasticsearch', () => es('GET', '/_cluster/health?wait_for_status=yellow&timeout=5s'));
if ((await fetch(`${config.esUrl}/tweets`, { method: 'HEAD' })).status === 404) {
  await es('PUT', '/tweets', { settings: { number_of_shards: 1, number_of_replicas: 0, refresh_interval: '1s' },
    mappings: { properties: { tweet_id: { type: 'keyword' }, text: { type: 'text', analyzer: 'english' }, hashtags: { type: 'keyword' }, handle: { type: 'keyword' }, created_at: { type: 'date' } } } });
}
console.log('elasticsearch: tweets');

const admin = kafka.admin();
await retry('kafka', () => admin.connect());
const have = new Set(await admin.listTopics());
const want = Object.values(config.topics).filter((t) => !have.has(t));
if (want.length) await admin.createTopics({ waitForLeaders: true, topics: want.map((topic) => ({ topic, numPartitions: config.partitions, replicationFactor: 1 })) });
await admin.disconnect();
console.log(`kafka: ${Object.values(config.topics).join(', ')}`);
