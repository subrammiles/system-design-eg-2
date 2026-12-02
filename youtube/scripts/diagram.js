// Generates docs/architecture.drawio - the architecture as this code actually runs it.
//   node scripts/diagram.js        (open the output in draw.io / diagrams.net)
import { writeFileSync } from 'node:fs';

const C = {
  client: 'fillColor=#dae8fc;strokeColor=#6c8ebf;',
  edge: 'fillColor=#f8cecc;strokeColor=#b85450;',
  svc: 'fillColor=#d5e8d4;strokeColor=#82b366;',
  worker: 'fillColor=#fff2cc;strokeColor=#d6b656;',
  hot: 'fillColor=#ffe6cc;strokeColor=#d79b00;',
  stream: 'fillColor=#e1d5e7;strokeColor=#9673a6;',
  store: 'fillColor=#f5f5f5;strokeColor=#666666;',
  ext: 'fillColor=#ffffff;strokeColor=#999999;dashed=1;',
  note: 'fillColor=#fffbe6;strokeColor=#d6b656;align=left;spacingLeft=8;',
};

// [id, label, x, y, w, h, style]
const nodes = [
  ['creator', '<b>Creator</b><br>upload · go live (OBS / ffmpeg)', 40, 40, 200, 60, C.client],
  ['viewer', '<b>Viewer app</b><br>search · watch (ABR) · like · comment<br>subscribe · feed · live', 40, 320, 200, 80, C.client],

  ['gw', '<b>API gateway</b><br>routing · rate limit · region', 300, 300, 200, 70, C.edge],
  ['storage', '<b>Storage gateway</b><br>pre-signed PUT (secure_link)', 300, 40, 200, 60, C.edge],

  ['api', '<b>API</b> ×2<br>videos (L1 → Redis ×4 replicas → PG)<br>/play tiering · views/likes pre-aggregated<br>comments · feed · search · up next · live', 570, 280, 270, 110, C.svc],
  ['live', '<b>Live ingest</b><br>RTMP key check · real-time transcode<br>sliding-window HLS · replay', 570, 470, 270, 80, C.svc],

  ['s3', '<b>Object storage</b><br>uploads/ · media/ (HLS, sprites, live)', 920, 40, 260, 60, C.store],
  ['bridge', '<b>Storage events</b><br>ObjectCreated → Kafka', 920, 130, 260, 50, C.worker],
  ['kafka', '<b>Kafka</b><br>storage-events · encode-results<br>catalog-events · engagement · live-events', 920, 230, 280, 80, C.stream],
  ['pg', '<b>PostgreSQL</b><br>videos · assets (sha256, fingerprint)<br>task queue · comments · subs · inbox', 920, 340, 280, 80, C.store],
  ['redis', '<b>Redis</b><br>meta replicas · counters · trending<br>co-watch · view dedup', 920, 440, 280, 70, C.hot],
  ['es', '<b>Elasticsearch</b><br>fuzzy · autocomplete · views × recency', 920, 530, 280, 50, C.hot],

  ['orch', '<b>Orchestrator</b><br>sha256 + fingerprint dedup · plan · finalize', 1270, 60, 260, 60, C.worker],
  ['enc', '<b>Encoders</b> ×3 (pull queue)<br>renditions · storyboard sprite', 1270, 140, 260, 60, C.worker],
  ['workers', '<b>Stream workers</b><br>counters (batch UPDATE, hot) · indexer (CDC)<br>fanout (hybrid) · jobs (outbox, edge push)', 1270, 240, 260, 80, C.worker],

  ['origin', '<b>Origin tier</b><br>long tail on demand · 1 s live micro-cache', 1270, 420, 260, 60, C.edge],
  ['edges', '<b>Edge PoPs</b> in · us<br>hot videos pushed · live playlists collapsed', 1270, 520, 260, 60, C.edge],
];

// [from, to, label, dashed?]
const edges = [
  ['creator', 'storage', 'PUT file'], ['creator', 'live', 'RTMP'], ['viewer', 'gw', 'API'], ['viewer', 'edges', 'hot / live'], ['viewer', 'origin', 'long tail', true],
  ['gw', 'api', ''], ['storage', 's3', ''], ['s3', 'bridge', 'list'], ['bridge', 'kafka', 'ObjectCreated'],
  ['kafka', 'orch', ''], ['orch', 'pg', 'tasks', true], ['enc', 'pg', 'claim (SKIP LOCKED)', true], ['enc', 's3', 'HLS'],
  ['api', 'kafka', 'deltas / outbox'], ['api', 'redis', ''], ['api', 'es', ''], ['kafka', 'workers', ''], ['workers', 'edges', 'push', true],
  ['live', 's3', 'segments'], ['edges', 'origin', 'miss'], ['origin', 's3', 'miss'],
];

const esc = (s) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
const cells = [
  '<mxCell id="title" value="&lt;b&gt;YouTube-style platform — architecture as implemented (upload · processing · tiered delivery · live · engagement)&lt;/b&gt;" style="text;html=1;fontSize=20;align=left;" vertex="1" parent="1"><mxGeometry x="40" y="-20" width="1200" height="40" as="geometry"/></mxCell>',
  ...nodes.map(([id, label, x, y, w, h, style]) =>
    `<mxCell id="${id}" value="${esc(label)}" style="rounded=1;whiteSpace=wrap;html=1;arcSize=8;fontSize=12;${style}" vertex="1" parent="1"><mxGeometry x="${x}" y="${y}" width="${w}" height="${h}" as="geometry"/></mxCell>`),
  ...edges.map(([from, to, label, dashed], i) =>
    `<mxCell id="e${i}" value="${esc(label)}" style="edgeStyle=orthogonalEdgeStyle;rounded=1;html=1;fontSize=10;endArrow=block;labelBackgroundColor=#ffffff;${dashed ? 'dashed=1;' : ''}" edge="1" parent="1" source="${from}" target="${to}"><mxGeometry relative="1" as="geometry"/></mxCell>`),
];
const xml = `<mxfile host="generated" agent="youtube/scripts/diagram.js">
  <diagram name="Architecture" id="youtube-architecture">
    <mxGraphModel dx="1600" dy="900" grid="1" gridSize="10" guides="1" tooltips="1" connect="1" arrows="1" fold="1" page="1" pageScale="1" pageWidth="1950" pageHeight="1000" math="0" shadow="0">
      <root>
        <mxCell id="0"/>
        <mxCell id="1" parent="0"/>
        ${cells.join('\n        ')}
      </root>
    </mxGraphModel>
  </diagram>
</mxfile>
`;
const out = new URL('../docs/architecture.drawio', import.meta.url);
writeFileSync(out, xml);
console.log(`wrote ${out.pathname} (${nodes.length} boxes, ${edges.length} arrows)`);
