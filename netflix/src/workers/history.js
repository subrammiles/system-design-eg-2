// Viewing history writer: playback-events -> Cassandra viewing_state (the "Continue Watching" store).
//
// Pause on the TV, resume on the phone: every heartbeat/progress write is stamped USING TIMESTAMP
// = the DEVICE's clock, so Cassandra keeps the latest position by when it happened, not by when it
// arrived. A delayed/out-of-order event from the TV can't rewind what the phone wrote later.
// (High write volume, multi-region, tunable consistency: why this lives in Cassandra, not SQL.)
import { config } from '../shared/config.js';
import { consume, createCassandra, retry } from '../shared/clients.js';

const cass = createCassandra();
await retry('cassandra', () => cass.connect());
let writes = 0;
await consume('history', [config.topics.playback], async (e) => {
  if (!['HEARTBEAT', 'PROGRESS'].includes(e.type) || !e.video_id) return;
  const tsMicros = Math.round((e.client_ts ?? Date.now()) * 1000);
  await cass.execute(`INSERT INTO viewing_state (profile_id, video_id, position_s, duration_s, device, updated_at) VALUES (?, ?, ?, ?, ?, ?) USING TIMESTAMP ${tsMicros}`,
    [e.profile_id, e.video_id, e.position_s, e.duration_s, e.device ?? 'unknown', new Date(e.client_ts ?? Date.now())]);
  writes++;
}, { concurrency: 3 });
setInterval(() => { if (writes) console.log(`[history] ${writes} viewing-state writes`); writes = 0; }, 60_000).unref();
console.log('[history] consuming', config.topics.playback);
