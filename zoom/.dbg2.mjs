import { readFile } from 'node:fs/promises';
import { MeetingClient, loadAssets } from './src/shared/client.js';
import { makeAssets } from './scripts/assets.js';
const dir='/tmp/claude-1000/-home-subrammiles-Documents-public-repos-system-design-eg-1/b4a1e79e-3114-436f-af79-92f350ccce95/scratchpad/zassets';
const assets = await loadAssets(await makeAssets(dir), readFile);
const m = await (await fetch('http://localhost:8290/meetings',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({topic:'d',passcode:'1234'})})).json();
const net={delayMs:40,jitterMs:10};
const a = await new MeetingClient({name:'Alice', assets, net}).join(m.meeting_id,'1234',{hostToken:m.host_token});
const b = await new MeetingClient({name:'Bob', assets, net}).join(m.meeting_id,'1234');
const c = await new MeetingClient({name:'Carol', assets, net:{...net, downKbps:700}}).join(m.meeting_id,'1234');
for (let i=0;i<10;i++){ await new Promise(r=>setTimeout(r,1000));
 const s=c.stats().peers; const sf=(await (await fetch('http://127.0.0.1:8291/stats')).json()).sessions.find(x=>x.name==='Carol');
 console.log(i, 'est',Math.round(c.estimate/1000),'loss',c.lastLoss?.toFixed(2),'target',sf.targetLayer,'sfuEst',Math.round(sf.estimate/1000), 'A', JSON.stringify(s.Alice?.video && {f:s.Alice.video.frames,k:s.Alice.video.keyframes,l:s.Alice.video.lastLayer,lost:s.Alice.video.lost,fr:s.Alice.video.freezes,n:s.Alice.video.nacksSent}), 'streams', JSON.stringify(sf.streams.filter(x=>x.kind==='video').map(x=>[x.layer,x.switches])));}
await a.leave(); await b.leave(); await c.leave(); process.exit(0);
