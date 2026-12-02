import { GetObjectCommand, PutObjectCommand, S3Client } from '@aws-sdk/client-s3';
import cassandra from 'cassandra-driver';
import Redis from 'ioredis';
import { Kafka, logLevel } from 'kafkajs';
import { createWriteStream } from 'node:fs';
import { pipeline } from 'node:stream/promises';
import pg from 'pg';
import { config } from './config.js';

pg.types.setTypeParser(20, (v) => Number(v));
pg.types.setTypeParser(1700, (v) => Number(v));

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

export async function retry(name, fn, attempts = 120) {
  for (let i = 1; ; i++) {
    try {
      return await fn();
    } catch (err) {
      if (i >= attempts) throw err;
      console.log(`[${name}] not ready (${String(err.message).slice(0, 80)}), retrying...`);
      await sleep(2000);
    }
  }
}

export function createPg(max = 10) {
  const pool = new pg.Pool({ connectionString: config.databaseUrl, max });
  pool.on('error', (err) => console.error('[pg]', err.message));
  return pool;
}

export function createRedis(name = 'redis') {
  const r = new Redis(config.redisUrl, { maxRetriesPerRequest: 3, enableReadyCheck: !name.endsWith('-sub') });
  r.on('error', (err) => console.error(`[${name}]`, err.message));
  return r;
}

export async function withTx(pool, fn) {
  const c = await pool.connect();
  try {
    await c.query('BEGIN');
    const out = await fn(c);
    await c.query('COMMIT');
    return out;
  } catch (err) {
    await c.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    c.release();
  }
}

/** Transactional outbox: the event commits together with the state change. */
export function outbox(c, topic, key, payload, traceId) {
  return c.query('INSERT INTO outbox (topic, key, payload, trace_id) VALUES ($1, $2, $3, $4)',
    [topic, String(key), { ...payload, at: Date.now() }, traceId ?? null]);
}

export const kafka = new Kafka({ clientId: 'netflix', brokers: config.kafkaBrokers, logLevel: logLevel.ERROR });

export async function createProducer() {
  const p = kafka.producer({ allowAutoTopicCreation: false });
  await retry('kafka', () => p.connect());
  return {
    raw: p,
    send: (topic, key, value, traceId) => p.send({
      topic, messages: [{ key: String(key), value: JSON.stringify(value), headers: traceId ? { trace_id: traceId } : {} }],
    }),
  };
}

/** Kafka consumer; handler(event, meta). A failing message is retried a few times, then logged and skipped. */
export async function consume(groupId, topics, handler, opts = {}) {
  const { concurrency = 1, ...rest } = opts;
  const consumer = kafka.consumer({ groupId, sessionTimeout: 30_000, heartbeatInterval: 3000, ...rest });
  await retry('kafka', () => consumer.connect());
  // A brand-new group must start at the beginning: events published before the service first started
  // (e.g. by init) would otherwise be skipped. Committed offsets win afterwards.
  await consumer.subscribe({ topics, fromBeginning: true });
  await consumer.run({
    partitionsConsumedConcurrently: concurrency,
    eachMessage: async ({ topic, partition, message, heartbeat }) => {
      const e = JSON.parse(message.value.toString());
      const traceId = message.headers?.trace_id?.toString();
      for (let attempt = 1; ; attempt++) {
        try {
          return await handler(e, { topic, partition, traceId, heartbeat });
        } catch (err) {
          console.error(`[${groupId}] ${e.type ?? topic} attempt ${attempt}:`, err.message);
          if (attempt >= 3) return undefined;
          await sleep(500 * attempt);
        }
      }
    },
  });
  return consumer;
}

export async function es(method, path, body, { ndjson = false } = {}) {
  const res = await fetch(`${config.esUrl}${path}`, {
    method, headers: { 'content-type': ndjson ? 'application/x-ndjson' : 'application/json' },
    body: body === undefined ? undefined : ndjson ? body : JSON.stringify(body),
  });
  const json = await res.json().catch(() => ({}));
  if (!res.ok) {
    const err = new Error(`ES ${method} ${path} -> ${res.status} ${JSON.stringify(json.error ?? json).slice(0, 300)}`);
    err.status = res.status;
    throw err;
  }
  return json;
}

export function createS3() {
  return new S3Client({ region: 'us-east-1', endpoint: config.s3.endpoint, forcePathStyle: true, credentials: { accessKeyId: 'local', secretAccessKey: 'local' } });
}
export async function s3Download(s3, bucket, key, file) {
  const r = await s3.send(new GetObjectCommand({ Bucket: bucket, Key: key }));
  await pipeline(r.Body, createWriteStream(file));
}
export const s3Put = (s3, bucket, key, body, contentType) => s3.send(new PutObjectCommand({ Bucket: bucket, Key: key, Body: body, ContentType: contentType }));

export function createCassandra() {
  return new cassandra.Client({
    contactPoints: config.cassandra.contactPoints, localDataCenter: 'datacenter1', keyspace: config.cassandra.keyspace,
    queryOptions: { prepare: true, consistency: cassandra.types.consistencies.localQuorum },
  });
}

/** Minimal tracing: spans appended to trace:{id}; the id travels in HTTP headers and Kafka headers. */
export function tracer(redis, service) {
  return (traceId, op, detail = {}) => {
    if (!traceId) return Promise.resolve();
    return redis.multi().rpush(`trace:${traceId}`, JSON.stringify({ at: Date.now(), service, op, ...detail }))
      .expire(`trace:${traceId}`, 3600).exec().catch(() => {});
  };
}
