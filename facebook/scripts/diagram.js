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
  ['client', '<b>App</b><br>friends · feed · posts · shares<br>likes · comments', 40, 170, 200, 80, C.client],
  ['api', '<b>API</b><br>friend state machine (row lock)<br>mutuals: Bloom prefilter → join<br>PYMK (weighted triadic closure)<br>feed: pull → privacy → EdgeRank<br>shares resolved at read time', 300, 110, 290, 170, C.svc],
  ['tao', '<b>TAO cache tier</b> (Redis)<br>obj:{id} · al:{id1}:{atype} · ac:{id1}:{atype}<br>read-through · write-through after COMMIT<br>+ bloom:{u} · pymk:{u} · feed:{u} · aff:{u}', 670, 60, 330, 100, C.hot],
  ['pg', '<b>PostgreSQL</b><br>objects · assocs (id1, atype, id2, time)<br>assoc_counts (sharded) · friendships<br>phones / contacts (hashed) · notifications', 670, 190, 330, 90, C.store],
  ['kafka', '<b>Kafka</b><br>events: FRIEND_* · LIKE · COMMENT · SHARE', 300, 330, 290, 60, C.stream],
  ['notif', '<b>Notifier</b><br>observer: post SUBSCRIBER edges<br>triage HIGH / MEDIUM / LOW', 1080, 240, 260, 80, C.worker],
  ['pq', '<b>Priority queue</b> (Redis ZSET)<br>score = class · 10¹³ + arrival<br>dispatcher: BZPOPMIN → push', 1080, 100, 260, 80, C.hot],
  ['digest', '<b>Digest</b><br>LOW → one per post per window', 1080, 360, 260, 50, C.worker],
];
const edges = [
  ['client', 'api', 'REST'], ['api', 'tao', 'reads'], ['tao', 'pg', 'miss', true], ['api', 'pg', 'tx writes'], ['api', 'kafka', 'events'],
  ['kafka', 'notif', ''], ['notif', 'pq', 'HIGH / MEDIUM'], ['notif', 'digest', 'LOW'], ['pq', 'pg', 'deliver', true], ['digest', 'pg', '', true], ['notif', 'tao', 'subscribers', true],
];

const esc = (s) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
const cells = [
  '<mxCell id="title" value="&lt;b&gt;Facebook — architecture as implemented (TAO · friendships · EdgeRank feed · priority notifications)&lt;/b&gt;" style="text;html=1;fontSize=20;align=left;" vertex="1" parent="1"><mxGeometry x="40" y="-20" width="1200" height="40" as="geometry"/></mxCell>',
  ...nodes.map(([id, label, x, y, w, h, style]) =>
    `<mxCell id="${id}" value="${esc(label)}" style="rounded=1;whiteSpace=wrap;html=1;arcSize=8;fontSize=12;${style}" vertex="1" parent="1"><mxGeometry x="${x}" y="${y}" width="${w}" height="${h}" as="geometry"/></mxCell>`),
  ...edges.map(([from, to, label, dashed], i) =>
    `<mxCell id="e${i}" value="${esc(label)}" style="edgeStyle=orthogonalEdgeStyle;rounded=1;html=1;fontSize=10;endArrow=block;labelBackgroundColor=#ffffff;${dashed ? 'dashed=1;' : ''}" edge="1" parent="1" source="${from}" target="${to}"><mxGeometry relative="1" as="geometry"/></mxCell>`),
];
const xml = `<mxfile host="generated" agent="facebook/scripts/diagram.js">
  <diagram name="Architecture" id="facebook-architecture">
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
