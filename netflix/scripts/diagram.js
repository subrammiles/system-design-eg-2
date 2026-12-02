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
  ['client', '<b>Netflix app</b> (TV / phone / web)<br>browse · search · play<br>ABR player · decrypts with licensed key<br>heartbeats: progress + QoE', 40, 60, 220, 100, C.client],
  ['studio', '<b>Studio / content ops</b><br>resumable mezzanine upload<br>titles · licensing windows', 40, 520, 220, 80, C.client],

  ['zuul', '<b>Gateway ("Zuul")</b><br>routing · GeoIP → X-Country/X-Region<br>rate limits · request ids', 320, 150, 230, 90, C.edge],

  ['api', '<b>API</b> (control plane)<br>auth · profiles · catalog (Redis)<br>search · browse · progress · admin', 620, 30, 240, 90, C.svc],
  ['breaker', '<b>Circuit breaker</b><br>fallback: popular titles', 640, 130, 200, 50, C.note],
  ['playback', '<b>Playback</b><br>entitlement: plan · screens · geo · maturity<br>edge steering · dynamic manifests<br><b>license server</b> (AES-128 key)', 620, 200, 240, 100, C.svc],
  ['recs', '<b>Recommendations</b><br>trending · co-watch · taste rows', 620, 320, 240, 60, C.svc],
  ['upload', '<b>Upload</b><br>multipart parts streamed to S3', 620, 520, 240, 60, C.svc],

  ['pg', '<b>PostgreSQL</b><br>accounts · profiles · titles<br>availability windows · media<br>encode DAG · segments · keys (wrapped)', 940, 20, 250, 100, C.store],
  ['redis', '<b>Redis</b><br>title cache · sessions · stream slots<br>trend/cowatch/aff · QoE · edge health', 940, 135, 250, 80, C.hot],
  ['es', '<b>Elasticsearch</b><br>fuzzy · autocomplete · popularity × taste', 940, 230, 250, 60, C.hot],
  ['cass', '<b>Cassandra</b><br>viewing_state (LWW by device clock)', 940, 305, 250, 60, C.store],
  ['kafka', '<b>Kafka</b><br>media-uploaded · encode-tasks · encode-results<br>catalog-events · playback-events', 940, 400, 280, 80, C.stream],

  ['orch', '<b>Orchestrator</b> ("Archer")<br>probe · split 8 s chunks · DAG<br>lease sweeper · merge → READY', 1290, 380, 230, 90, C.worker],
  ['enc', '<b>Encoder fleet</b> ×3 (FFmpeg)<br>chunk × rung · audio per language · thumbs<br>inspection · AES-128 encrypt', 1290, 490, 230, 90, C.worker],
  ['workers', '<b>Stream workers</b><br>indexer · history · QoE · recs updater<br>jobs: outbox · windows · prefill', 1290, 200, 230, 90, C.worker],

  ['s3', '<b>Object storage</b> (S3)<br>mezzanine · encrypted HLS · subs · images', 940, 560, 280, 60, C.store],
  ['origin', '<b>Origin shield</b><br>one S3 read per object', 1290, 640, 230, 60, C.edge],
  ['edges', '<b>CDN edges</b> (Open Connect) blr · mum<br>signed URLs (secure_link) · cache<br>prefilled before launch', 1600, 380, 250, 90, C.edge],

  ['legend', '<b>Play</b>: /play → entitlement → session → master.m3u8 (only entitled renditions, preferred audio/subs)<br>→ media playlists with SIGNED edge URLs + license URI → key (live session only)<br>→ segments from the edge (cache, else origin shield, else S3) → decrypt → ABR per segment<br><b>Ingest</b>: upload parts → S3 → split → parallel encodes → inspect → encrypt → merge → index → prefill', 40, 740, 820, 90, C.note],
];

// [from, to, label, dashed?]
const edges = [
  ['client', 'zuul', 'API / manifests / license'], ['client', 'edges', 'segments (HTTP)'], ['studio', 'zuul', 'upload parts'],
  ['zuul', 'api', '/api'], ['zuul', 'playback', '/playback'], ['zuul', 'upload', '/upload'],
  ['api', 'recs', 'rows (breaker)', true], ['api', 'es', 'search'], ['api', 'pg', ''], ['api', 'cass', 'continue watching', true],
  ['playback', 'redis', 'sessions · slots · edge health'], ['playback', 'kafka', 'heartbeats'],
  ['upload', 's3', 'multipart'], ['upload', 'kafka', 'MEDIA_UPLOADED (outbox)', true],
  ['kafka', 'orch', 'uploads · results'], ['orch', 'kafka', 'tasks (outbox)', true], ['kafka', 'enc', 'encode-tasks'], ['enc', 's3', 'encrypted segments'],
  ['kafka', 'workers', 'catalog · playback events'], ['workers', 'es', 'index', true], ['workers', 'cass', 'progress', true], ['workers', 'edges', 'prefill', true],
  ['edges', 'origin', 'miss'], ['origin', 's3', 'miss'],
];

const esc = (s) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
const cells = [
  '<mxCell id="title" value="&lt;b&gt;Netflix-style streaming — architecture as implemented (control plane · encoding pipeline · data plane)&lt;/b&gt;" style="text;html=1;fontSize=20;align=left;" vertex="1" parent="1"><mxGeometry x="40" y="-20" width="1200" height="40" as="geometry"/></mxCell>',
  ...nodes.map(([id, label, x, y, w, h, style]) =>
    `<mxCell id="${id}" value="${esc(label)}" style="rounded=1;whiteSpace=wrap;html=1;arcSize=8;fontSize=12;${style}" vertex="1" parent="1"><mxGeometry x="${x}" y="${y}" width="${w}" height="${h}" as="geometry"/></mxCell>`),
  ...edges.map(([from, to, label, dashed], i) =>
    `<mxCell id="e${i}" value="${esc(label)}" style="edgeStyle=orthogonalEdgeStyle;rounded=1;html=1;fontSize=10;endArrow=block;labelBackgroundColor=#ffffff;${dashed ? 'dashed=1;' : ''}" edge="1" parent="1" source="${from}" target="${to}"><mxGeometry relative="1" as="geometry"/></mxCell>`),
];
const xml = `<mxfile host="generated" agent="netflix/scripts/diagram.js">
  <diagram name="Architecture" id="netflix-architecture">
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
