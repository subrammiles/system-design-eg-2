// "S3 event notifications" -> Kafka. Clients upload straight to object storage with a pre-signed URL,
// so no backend sees the upload finish; the storage layer has to announce it. Amazon S3 does this with
// bucket notifications (ObjectCreated -> SQS/SNS/EventBridge). The local S3 stand-in has none, so this
// bridge lists the uploads bucket and emits ObjectCreated for each new object (exactly once: a Redis
// set remembers what was announced). An object is only listed once its PUT has fully completed.
import { ListObjectsV2Command } from '@aws-sdk/client-s3';
import { config } from '../shared/config.js';
import { createProducer, createRedis, createS3, sleep } from '../shared/clients.js';

const s3 = createS3();
const redis = createRedis();
const producer = await createProducer();
console.log('[storage-events] watching bucket', config.s3.uploads);
for (;;) {
  try {
    let token;
    do {
      const r = await s3.send(new ListObjectsV2Command({ Bucket: config.s3.uploads, ContinuationToken: token }));
      for (const o of r.Contents ?? []) {
        if (await redis.sadd('storage:announced', o.Key)) {
          await producer.send(config.topics.storage, o.Key, { type: 'ObjectCreated', bucket: config.s3.uploads, key: o.Key, size: o.Size, at: Date.now() });
          console.log(`[storage-events] ObjectCreated ${o.Key} (${o.Size} bytes)`);
        }
      }
      token = r.IsTruncated ? r.NextContinuationToken : undefined;
    } while (token);
  } catch (err) { console.error('[storage-events]', err.message); }
  await sleep(500);
}
