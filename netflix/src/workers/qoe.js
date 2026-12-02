// Quality of Experience: client telemetry -> per-edge health -> CDN steering.
//
// Players report every heartbeat: played ms, rebuffer ms, bitrate, edge. Over a sliding 60 s window
// per edge: rebuffer ratio = rebuffer / (played + rebuffer). Above 5% (with enough samples) the edge
// is flagged DEGRADED in Redis and the Playback service sends NEW sessions in that region elsewhere.
// (One instance: windows are per edge, the topic is keyed by profile. Production: key by edge, or
// aggregate in a stream processor.)
import { config } from '../shared/config.js';
import { consume, createRedis } from '../shared/clients.js';

const redis = createRedis();
const Q = config.qoe;
const win = new Map(config.edges.map((e) => [e.id, []])); // edge -> [{at, played, rebuffer, bitrate, startup}]

setInterval(async () => {
  const now = Date.now();
  for (const [edge, list] of win) {
    while (list.length && now - list[0].at > Q.windowMs) list.shift();
    const played = list.reduce((s, x) => s + x.played, 0);
    const rebuf = list.reduce((s, x) => s + x.rebuffer, 0);
    const ratio = played + rebuf ? rebuf / (played + rebuf) : 0;
    const bitrate = list.length ? Math.round(list.reduce((s, x) => s + x.bitrate, 0) / list.length) : 0;
    const startups = list.filter((x) => x.startup).map((x) => x.startup);
    await redis.hset(`qoe:${edge}`, { samples: list.length, rebuffer_ratio: ratio.toFixed(4), avg_bitrate_kbps: bitrate,
      avg_startup_ms: startups.length ? Math.round(startups.reduce((a, b) => a + b, 0) / startups.length) : 0, at: now });
    if (list.length >= Q.minSamples && ratio > Q.rebufferThreshold) {
      if (!(await redis.exists(`edge:degraded:${edge}`))) console.log(`[qoe] edge ${edge} DEGRADED: rebuffer ${(ratio * 100).toFixed(1)}% over ${list.length} heartbeats`);
      await redis.set(`edge:degraded:${edge}`, ratio.toFixed(4), 'EX', 20);
    } else await redis.del(`edge:degraded:${edge}`);
  }
}, 2000).unref();

await consume('qoe', [config.topics.playback], async (e) => {
  if (e.type !== 'HEARTBEAT' || !win.has(e.edge)) return;
  win.get(e.edge).push({ at: Date.now(), played: e.played_ms ?? 0, rebuffer: e.rebuffer_ms ?? 0, bitrate: e.bitrate_kbps ?? 0, startup: e.startup_ms });
});
console.log('[qoe] consuming', config.topics.playback);
