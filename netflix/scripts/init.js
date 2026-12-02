// One-shot setup (idempotent): schema, buckets, keyspace, search index, topics, and seed content.
//
// Seed: 4 synthetic 1080p mezzanines (2 audio languages, 3 subtitle languages) are uploaded and go
// through the REAL encoding pipeline once the workers start. 120 catalog titles share those 4
// encoded assets (so search, browse and recommendations have a realistic catalog without encoding
// 120 files); the demo uploads and encodes its own titles end to end.
import { CreateBucketCommand, HeadBucketCommand } from '@aws-sdk/client-s3';
import cassandra from 'cassandra-driver';
import { randomBytes } from 'node:crypto';
import { mkdtemp, readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { INDEX, INDEX_DEFINITION } from '../src/shared/catalog.js';
import { createPg, createS3, es, kafka, outbox, retry, s3Put, withTx } from '../src/shared/clients.js';
import { config } from '../src/shared/config.js';
import { makeMezzanine, makeVtt } from '../src/shared/media.js';

const pool = createPg();
await retry('postgres', () => pool.query('SELECT 1'));
await pool.query(await readFile(new URL('./schema.sql', import.meta.url), 'utf8'));
console.log('postgres: schema ready');

const s3 = createS3();
for (const b of [config.s3.mezzanine, config.s3.media]) {
  await retry('s3', () => s3.send(new HeadBucketCommand({ Bucket: b })).catch(async (e) => {
    if (e.$metadata?.httpStatusCode === 404 || e.name === 'NotFound') return s3.send(new CreateBucketCommand({ Bucket: b }));
    throw e;
  }));
}
console.log('object storage: buckets mezzanine, media');

const cass = new cassandra.Client({ contactPoints: config.cassandra.contactPoints, localDataCenter: 'datacenter1' });
await retry('cassandra', () => cass.connect());
await cass.execute(`CREATE KEYSPACE IF NOT EXISTS netflix WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}`);
// One partition per profile: "everything I'm watching" is a single-partition read.
await cass.execute(`CREATE TABLE IF NOT EXISTS netflix.viewing_state (profile_id text, video_id text, position_s int, duration_s int, device text, updated_at timestamp,
  PRIMARY KEY ((profile_id), video_id))`);
await cass.shutdown();
console.log('cassandra: netflix.viewing_state');

await retry('elasticsearch', () => es('GET', '/_cluster/health?wait_for_status=yellow&timeout=5s'));
if ((await fetch(`${config.esUrl}/${INDEX}`, { method: 'HEAD' })).status === 404) await es('PUT', `/${INDEX}`, INDEX_DEFINITION);
console.log(`elasticsearch: ${INDEX}`);

const admin = kafka.admin();
await retry('kafka', () => admin.connect());
const have = new Set(await admin.listTopics());
const parts = { [config.topics.tasks]: 12 };
const want = Object.values(config.topics).filter((t) => !have.has(t));
if (want.length) await admin.createTopics({ waitForLeaders: true, topics: want.map((topic) => ({ topic, numPartitions: parts[topic] ?? config.partitions, replicationFactor: 1 })) });
await admin.disconnect();
console.log(`kafka: ${Object.values(config.topics).join(', ')}`);

// ---------------------------------------------------------------- seed content
if ((await pool.query('SELECT count(*)::int AS n FROM videos')).rows[0].n === 0) {
  const dir = await mkdtemp(join(tmpdir(), 'seed-'));
  const mediaIds = [];
  for (let i = 0; i < 4; i++) {
    const mid = `med_seed${i}`;
    const file = join(dir, `m${i}.mp4`);
    await makeMezzanine(file, { seconds: 32, pattern: i, audioLangs: ['en', 'hi'] });
    const key = `${mid}/source/seed.mp4`;
    await s3Put(s3, config.s3.mezzanine, key, await readFile(file), 'video/mp4');
    for (const l of ['en', 'hi', 'es']) await s3Put(s3, config.s3.media, `${mid}/subs/${l}.vtt`, makeVtt(32, l, `Seed ${i}`), 'text/vtt');
    await withTx(pool, async (c) => {
      await c.query(`INSERT INTO media (media_id, status, source_key, subtitle_langs) VALUES ($1, 'UPLOADED', $2, '{en,hi,es}') ON CONFLICT DO NOTHING`, [mid, key]);
      await outbox(c, config.topics.uploads, mid, { type: 'MEDIA_UPLOADED', media_id: mid });
    });
    mediaIds.push(mid);
  }
  console.log('seed: 4 mezzanines uploaded (32 s, 1080p, audio en+hi, subtitles en/hi/es) -> encoding pipeline');

  let seed = 21;
  const rand = () => (seed = (seed * 16807) % 2147483647) / 2147483647;
  const pick = (a) => a[Math.floor(rand() * a.length)];
  const ADJ = ['Midnight', 'Silent', 'Crimson', 'Hidden', 'Broken', 'Golden', 'Electric', 'Frozen', 'Wild', 'Last', 'Distant', 'Hollow', 'Neon', 'Paper', 'Iron', 'Velvet'];
  const NOUN = ['Orbit', 'Harbor', 'Monsoon', 'Kingdom', 'Signal', 'Garden', 'Frontier', 'Lantern', 'Empire', 'Tide', 'Circuit', 'Atlas', 'Mirage', 'Verdict', 'Compass', 'Echo'];
  const GENRES = { Thriller: 'ADULT', 'Sci-Fi': 'TEEN', Drama: 'TEEN', Comedy: 'TEEN', Romance: 'TEEN', Documentary: 'KIDS', Animation: 'KIDS', Crime: 'ADULT', Horror: 'ADULT', Action: 'TEEN' };
  const used = new Set();
  for (let i = 0; i < 120; i++) {
    let title;
    do { title = `${rand() < 0.3 ? 'The ' : ''}${pick(ADJ)} ${pick(NOUN)}`; } while (used.has(title));
    used.add(title);
    const g1 = pick(Object.keys(GENRES)); const g2 = pick(Object.keys(GENRES));
    const genres = [...new Set([g1, g2])];
    const maturity = genres.map((g) => GENRES[g]).sort((a, b) => ['KIDS', 'TEEN', 'ADULT'].indexOf(b) - ['KIDS', 'TEEN', 'ADULT'].indexOf(a))[0];
    const vid = `vid_${randomBytes(5).toString('hex')}`;
    const r = rand();
    const countries = r < 0.7 ? ['IN', 'US', 'GB'] : r < 0.85 ? ['IN'] : ['US', 'GB'];
    await pool.query(`INSERT INTO videos (video_id, title, synopsis, genres, tags, language, maturity, release_year, media_id, popularity)
                      VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
    [vid, title, `A ${genres.join(' / ').toLowerCase()} story about the ${title.toLowerCase().replace('the ', '')}.`, genres,
      [pick(['slow-burn', 'feel-good', 'mind-bending', 'gritty', 'heartfelt', 'binge-worthy'])], pick(['en', 'en', 'hi', 'es', 'ko', 'ta']), maturity,
      2010 + Math.floor(rand() * 17), mediaIds[i % 4], Number((rand() ** 2).toFixed(3))]);
    for (const c of countries) await pool.query('INSERT INTO content_availability (video_id, country) VALUES ($1, $2)', [vid, c]);
  }
  console.log('seed: 120 catalog titles (indexed when their media is READY)');
}
await pool.end();
