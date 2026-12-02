// One-shot setup (idempotent): schema, buckets, search index, topics, and seed content.
// Seed: 3 creators x 3 short videos, put into the uploads bucket exactly like a pre-signed PUT, so
// they go through the real pipeline (storage event -> dedup -> transcode) when the workers start.
import { CreateBucketCommand, HeadBucketCommand } from '@aws-sdk/client-s3';
import { mkdtemp, readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { INDEX, INDEX_DEFINITION } from '../src/shared/catalog.js';
import { createPg, createS3, es, kafka, retry, s3Put, withTx } from '../src/shared/clients.js';
import { config } from '../src/shared/config.js';
import { makeMezzanine } from '../src/shared/media.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1'));
await pool.query(await readFile(new URL('./schema.sql', import.meta.url), 'utf8'));
console.log('postgres: schema ready');

const s3 = createS3();
for (const b of [config.s3.uploads, config.s3.media]) {
  await retry('s3', () => s3.send(new HeadBucketCommand({ Bucket: b })).catch(async (e) => {
    if (e.$metadata?.httpStatusCode === 404 || e.name === 'NotFound') return s3.send(new CreateBucketCommand({ Bucket: b }));
    throw e;
  }));
}
console.log('object storage: buckets uploads, media');

await retry('elasticsearch', () => es('GET', '/_cluster/health?wait_for_status=yellow&timeout=5s'));
if ((await fetch(`${config.esUrl}/${INDEX}`, { method: 'HEAD' })).status === 404) await es('PUT', `/${INDEX}`, INDEX_DEFINITION);
console.log(`elasticsearch: ${INDEX}`);

const admin = kafka.admin();
await retry('kafka', () => admin.connect());
const have = new Set(await admin.listTopics());
const want = Object.values(config.topics).filter((t) => !have.has(t));
if (want.length) await admin.createTopics({ waitForLeaders: true, topics: want.map((topic) => ({ topic, numPartitions: topic === config.topics.tasks ? 12 : config.partitions, replicationFactor: 1 })) });
await admin.disconnect();
console.log(`kafka: ${Object.values(config.topics).join(', ')}`);

if ((await pool.query('SELECT count(*)::int AS n FROM users')).rows[0].n === 0) {
  const creators = [['techwithtara', 'Tech with Tara', ['programming', 'react', 'javascript', 'tutorial']], ['cookingkabir', 'Cooking with Kabir', ['cooking', 'recipe', 'biryani', 'street food']],
    ['gamerzoe', 'Zoe Plays', ['gaming', 'speedrun', 'minecraft', 'walkthrough']]];
  const dir = await mkdtemp(join(tmpdir(), 'seed-'));
  let n = 0;
  for (const [handle, name, tags] of creators) {
    const uid = `usr_${handle}`;
    await pool.query('INSERT INTO users (user_id, handle, name) VALUES ($1, $2, $3)', [uid, handle, name]);
    for (let i = 0; i < 3; i++) {
      const vid = `vid_seed${n}`;
      const file = join(dir, `${vid}.mp4`);
      await makeMezzanine(file, { seconds: 10 + 3 * n, pattern: n % 6, audioLangs: ['en'] }); // distinct lengths: no accidental duplicates
      const key = `${vid}/upload.mp4`;
      await withTx(pool, async (c) => {
        await c.query(`INSERT INTO videos (video_id, channel_id, title, description, tags, status) VALUES ($1, $2, $3, $4, $5, 'UPLOADING')`,
          [vid, uid, `${tags[i]} ${['basics', 'deep dive', 'tips'][i]} with ${name.split(' ').at(-1)}`, `Episode ${i + 1} from ${name}.`, tags]);
        await c.query('INSERT INTO uploads (upload_id, video_id, object_key, expires_at) VALUES ($1, $2, $3, now() + interval \'1 hour\')', [`upl_seed${n}`, vid, key]);
      });
      await s3Put(s3, config.s3.uploads, key, await readFile(file), 'video/mp4'); // what a pre-signed PUT does
      n++;
    }
  }
  console.log(`seed: 3 channels, ${n} uploads -> storage events -> pipeline`);
}

await pool.end();
