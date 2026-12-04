import { S3Client } from '@aws-sdk/client-s3';
import pg from 'pg';
import Redis from 'ioredis';

export const config = {
  port: Number(process.env.PORT ?? 3000),
  instance: process.env.INSTANCE ?? 'local',
  databaseUrl: process.env.DATABASE_URL ?? 'postgres://dbx:dbx@localhost:5457/dropbox',
  redisUrl: process.env.REDIS_URL ?? 'redis://localhost:6408',
  s3Endpoint: process.env.S3_ENDPOINT ?? 'http://localhost:9090',
  bucket: process.env.BLOCK_BUCKET ?? 'blocks',
  maxBlockBytes: 4 * 1024 * 1024,
};

export const createPg = (max = 20) => new pg.Pool({ connectionString: config.databaseUrl, max });

export function createRedis() {
  const r = new Redis(config.redisUrl, { maxRetriesPerRequest: 3 });
  r.on('error', (err) => console.error('[redis]', err.message));
  return r;
}

export const createS3 = () => new S3Client({
  region: 'us-east-1', endpoint: config.s3Endpoint, forcePathStyle: true,
  credentials: { accessKeyId: 'local', secretAccessKey: 'local' },
});

export async function retry(what, fn, attempts = 60) {
  for (let i = 1; ; i++) {
    try { return await fn(); } catch (err) {
      if (i >= attempts) throw err;
      console.log(`waiting for ${what} (${err.message})...`);
      await new Promise((r) => setTimeout(r, 1000));
    }
  }
}
