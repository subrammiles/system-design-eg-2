// Background audience: anonymous and signed-in viewers browse trending/search, watch, like and comment,
// so trending, co-watch ("up next") and the counters have live traffic. Control plane only.
import { retry, sleep } from '../src/shared/clients.js';

const G = process.env.GATEWAY_URL ?? 'http://localhost:8190';
const N = Number(process.env.SIM_VIEWERS ?? 12);
let seed = 3;
const rand = () => (seed = (seed * 16807) % 2147483647) / 2147483647;
const pick = (a) => a[Math.floor(rand() * a.length)];
const call = async (method, path, token, body) => {
  const r = await fetch(`${G}/api${path}`, { method, headers: { 'content-type': 'application/json', ...(token && { authorization: `Bearer ${token}` }) }, body: body && JSON.stringify(body) });
  return { status: r.status, json: await r.json().catch(() => null) };
};

async function viewer(i) {
  const u = (await call('POST', '/users', null, { handle: `sim_${i}_${Date.now() % 100000}` })).json;
  const interests = [['react', 'programming'], ['biryani', 'cooking'], ['minecraft', 'gaming']][i % 3];
  for (;;) {
    try {
      let list = (await call('GET', `/search?q=${encodeURIComponent(pick(interests))}`)).json?.results ?? [];
      if (rand() < 0.3) list = (await call('GET', '/trending')).json ?? list;
      let v = list.length ? pick(list.slice(0, 5)) : null;
      for (let hop = 0; v && hop < 3; hop++) {             // watch, then follow "up next" a couple of times
        await call('POST', `/videos/${v.video_id}/view`, u.token, {});
        if (rand() < 0.3) await call('POST', `/videos/${v.video_id}/like`, u.token);
        if (rand() < 0.05) await call('POST', `/videos/${v.video_id}/comments`, u.token, { text: pick(['great video!', 'thanks, very clear', 'more of this please', 'first']) });
        await sleep(1500 + rand() * 2000);
        const next = (await call('GET', `/videos/${v.video_id}/next`)).json ?? [];
        v = next.length ? pick(next.slice(0, 3)) : null;
      }
      await sleep(2000 + rand() * 3000);
    } catch (err) { console.error(`[sim ${i}]`, err.message); await sleep(5000); }
  }
}

await retry('gateway', async () => { const r = await fetch(`${G}/api/health`); if (!r.ok) throw new Error(String(r.status)); });
await retry('catalog', async () => { const r = (await call('GET', '/search?q=')).json; if (!r?.total) throw new Error('nothing published yet'); }, 300);
for (let i = 0; i < N; i++) { viewer(i); await sleep(250); }
console.log(`[sim] ${N} viewers watching`);
