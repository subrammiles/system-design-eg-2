// Simulated members: background viewing so trending, co-watch, taste and QoE have real data.
// Members fall into taste clusters (e.g. thriller/crime fans, animation/comedy fans), browse, search
// their genres, play, send heartbeats (10x compressed time), and finish or abandon titles.
// Control plane only: they don't download segments (the demo's player does).
import { config } from '../src/shared/config.js';
import { retry, sleep } from '../src/shared/clients.js';

const G = process.env.GATEWAY_URL ?? 'http://localhost:8090';
const N = Number(process.env.SIM_MEMBERS ?? 16);
const CLUSTERS = [['Thriller', 'Crime'], ['Animation', 'Comedy'], ['Sci-Fi', 'Action'], ['Romance', 'Drama']];
let seed = 5;
const rand = () => (seed = (seed * 16807) % 2147483647) / 2147483647;
const pick = (a) => a[Math.floor(rand() * a.length)];
const internal = (url) => url.replace(config.publicGatewayUrl, G);

async function call(method, path, { token, body, geo } = {}) {
  const r = await fetch(path.startsWith('http') ? path : `${G}${path}`, {
    method, body: body && JSON.stringify(body),
    headers: { 'content-type': 'application/json', ...(token && { authorization: `Bearer ${token}` }), 'x-geo-country': geo?.country ?? 'IN', 'x-geo-region': geo?.region ?? 'south' },
  });
  return { status: r.status, json: await r.json().catch(() => null) };
}

async function member(i) {
  const geo = { country: i % 4 === 3 ? 'US' : 'IN', region: i % 2 ? 'west' : 'south' };
  const taste = CLUSTERS[i % CLUSTERS.length];
  const s = (await call('POST', '/api/signup', { body: { email: `sim${i}-${Date.now()}@example.test`, password: 'simulated-pw', plan: 'PREMIUM', country: geo.country }, geo })).json;
  const prof = (await call('POST', `/api/profiles/${s.profiles[0].profile_id}/select`, { token: s.token, geo })).json;
  const token = prof.token;
  for (;;) {
    try {
      let candidates = [];
      if (rand() < 0.7) candidates = (await call('GET', `/api/search?genre=${encodeURIComponent(pick(taste))}`, { token, geo })).json?.results ?? [];
      if (!candidates.length) {
        const rows = (await call('GET', '/api/browse', { token, geo })).json?.rows ?? [];
        candidates = rows.flatMap((r) => r.items ?? []);
      }
      if (!candidates.length) { await sleep(5000); continue; }
      const v = pick(candidates.slice(0, 8));
      const play = await call('GET', `/playback/play/${v.video_id}?device=${pick(['tv', 'phone', 'web'])}`, { token, geo });
      if (play.status !== 200) { await sleep(3000); continue; }
      const p = play.json;
      const duration = 32 * 60; // pretend the 32 s seed asset is a 32-minute episode (10x+ compressed time)
      const stopAt = rand() < 0.5 ? duration : Math.floor(duration * (0.3 + rand() * 0.4));
      for (let pos = p.resume_position_s; pos < stopAt; pos += 120) {
        await call('POST', internal(p.heartbeat_url), { body: { position_s: Math.min(pos + 120, stopAt), duration_s: duration, bitrate_kbps: 2500 + Math.floor(rand() * 2500),
          played_ms: 2000, rebuffer_ms: rand() < 0.05 ? 40 : 0, client_ts: Date.now() }, geo });
        await sleep(2000);
      }
      await call('DELETE', internal(p.heartbeat_url.replace('/heartbeat', '')), { geo });
      await sleep(1000 + rand() * 3000);
    } catch (err) {
      console.error(`[sim ${i}]`, err.message);
      await sleep(5000);
    }
  }
}

await retry('gateway', async () => { const r = await fetch(`${G}/api/health`); if (!r.ok) throw new Error(`HTTP ${r.status}`); });
// Wait until the seed titles are encoded and searchable.
await retry('catalog', async () => {
  const s = (await call('POST', '/api/signup', { body: { email: `probe-${Date.now()}@example.test`, password: 'simulated-pw' } })).json;
  const t = (await call('POST', `/api/profiles/${s.profiles[0].profile_id}/select`, { token: s.token })).json.token;
  const r = (await call('GET', '/api/search?q=', { token: t })).json;
  if (!r?.total) throw new Error('catalog not indexed yet');
}, 300);
for (let i = 0; i < N; i++) { member(i); await sleep(300); }
console.log(`[sim] ${N} members watching (taste clusters: ${CLUSTERS.map((c) => c.join('/')).join(', ')})`);
