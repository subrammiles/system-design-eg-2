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
  ['client', '<b>Client</b><br>post · follow · timeline<br>like · retweet · reply · search', 40, 160, 210, 80, C.client],
  ['api', '<b>API</b><br>Snowflake ids · tweets · graph<br>timelines: push ∪ pull merge<br>For You (2-stage ranking) · WS push', 320, 140, 260, 120, C.svc],
  ['cass', '<b>Cassandra</b><br>tweets · user_tweets · replies', 660, 20, 250, 60, C.store],
  ['pg', '<b>PostgreSQL</b><br>users · follows (both directions)<br>likes · sharded like_counter · notifications', 660, 100, 250, 80, C.store],
  ['redis', '<b>Redis</b><br>tl:{user} timelines (ZSET, 800) · celebs<br>tweet cache · affinity · trend buckets', 660, 200, 250, 80, C.hot],
  ['es', '<b>Elasticsearch</b><br>text · hashtags', 660, 300, 250, 50, C.hot],
  ['kafka', '<b>Kafka</b><br>tweets [author] · engagements [target]', 320, 330, 260, 60, C.stream],
  ['fanout', '<b>Fan-out workers</b> ×2<br>push to active followers (keyset pages)<br>skip celebrities (pull) · backfill / unfollow', 990, 120, 260, 90, C.worker],
  ['notif', '<b>Notifier</b><br>high: immediate · low: digest', 990, 240, 260, 60, C.worker],
  ['idx', '<b>Indexer</b><br>search docs · trending hashtags', 990, 320, 260, 60, C.worker],
];
const edges = [
  ['client', 'api', 'REST / WS'], ['api', 'cass', ''], ['api', 'pg', ''], ['api', 'redis', ''], ['api', 'es', 'search'], ['api', 'kafka', 'events'],
  ['kafka', 'fanout', ''], ['kafka', 'notif', ''], ['kafka', 'idx', ''], ['fanout', 'redis', 'ZADD tl', true], ['notif', 'redis', 'notify:{user}', true], ['idx', 'es', '', true],
];

const esc = (s) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
const cells = [
  '<mxCell id="title" value="&lt;b&gt;X (Twitter) — architecture as implemented (hybrid fan-out · timelines · engagement)&lt;/b&gt;" style="text;html=1;fontSize=20;align=left;" vertex="1" parent="1"><mxGeometry x="40" y="-20" width="1200" height="40" as="geometry"/></mxCell>',
  ...nodes.map(([id, label, x, y, w, h, style]) =>
    `<mxCell id="${id}" value="${esc(label)}" style="rounded=1;whiteSpace=wrap;html=1;arcSize=8;fontSize=12;${style}" vertex="1" parent="1"><mxGeometry x="${x}" y="${y}" width="${w}" height="${h}" as="geometry"/></mxCell>`),
  ...edges.map(([from, to, label, dashed], i) =>
    `<mxCell id="e${i}" value="${esc(label)}" style="edgeStyle=orthogonalEdgeStyle;rounded=1;html=1;fontSize=10;endArrow=block;labelBackgroundColor=#ffffff;${dashed ? 'dashed=1;' : ''}" edge="1" parent="1" source="${from}" target="${to}"><mxGeometry relative="1" as="geometry"/></mxCell>`),
];
const xml = `<mxfile host="generated" agent="twitter/scripts/diagram.js">
  <diagram name="Architecture" id="twitter-architecture">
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
