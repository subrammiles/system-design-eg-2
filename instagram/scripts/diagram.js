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
  ['client', '<b>App</b><br>upload · post · feed · stories<br>BlurHash placeholder → image<br>loads by viewport hint', 40, 160, 220, 90, C.client],
  ['api', '<b>API</b><br>graph · posts · likes/comments<br>feed: push ∪ pull → rank → viewport hints<br>stories tray · suggested · explore', 320, 140, 270, 120, C.svc],
  ['cdn', '<b>CDN edge</b> (nginx cache)<br>/media/* immutable · X-Cache-Status', 40, 330, 220, 60, C.edge],
  ['s3', '<b>Object storage</b><br>uploads/ originals · media/ variants', 320, 440, 270, 60, C.store],
  ['pg', '<b>PostgreSQL</b><br>users · follows · close_friends<br>media (status, variants, blurhash) · posts · likes · comments', 680, 20, 280, 80, C.store],
  ['redis', '<b>Redis</b><br>tl:{user} feeds · celebs · like shards ×16<br>stories:{user} (TTL) · affinity · suggest/explore', 680, 130, 280, 80, C.hot],
  ['kafka', '<b>Kafka</b><br>media-uploaded · posts', 320, 320, 270, 60, C.stream],
  ['media', '<b>Media workers</b> ×2 (FFmpeg)<br>photo → 150/640/1080 JPEG<br>video → 720p/360p + poster · BlurHash', 1040, 260, 270, 90, C.worker],
  ['fanout', '<b>Fan-out worker</b><br>push post id to followers<br>skip celebrities (pull)', 1040, 130, 270, 70, C.worker],
  ['recs', '<b>Recommendation job</b> (offline)<br>matrix factorization over follows + likes<br>→ suggested accounts · explore', 1040, 20, 270, 80, C.worker],
];
const edges = [
  ['client', 'api', 'REST'], ['client', 'cdn', 'images / video'], ['cdn', 's3', 'miss'], ['api', 's3', 'original'], ['api', 'pg', ''], ['api', 'redis', ''],
  ['api', 'kafka', 'events'], ['kafka', 'media', ''], ['kafka', 'fanout', ''], ['media', 's3', 'variants', true], ['media', 'pg', 'READY', true],
  ['fanout', 'redis', 'ZADD tl', true], ['recs', 'pg', 'read', true], ['recs', 'redis', 'suggest/explore', true],
];

const esc = (s) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
const cells = [
  '<mxCell id="title" value="&lt;b&gt;Instagram — architecture as implemented (media pipeline · ranked feed · stories · recommendations)&lt;/b&gt;" style="text;html=1;fontSize=20;align=left;" vertex="1" parent="1"><mxGeometry x="40" y="-20" width="1200" height="40" as="geometry"/></mxCell>',
  ...nodes.map(([id, label, x, y, w, h, style]) =>
    `<mxCell id="${id}" value="${esc(label)}" style="rounded=1;whiteSpace=wrap;html=1;arcSize=8;fontSize=12;${style}" vertex="1" parent="1"><mxGeometry x="${x}" y="${y}" width="${w}" height="${h}" as="geometry"/></mxCell>`),
  ...edges.map(([from, to, label, dashed], i) =>
    `<mxCell id="e${i}" value="${esc(label)}" style="edgeStyle=orthogonalEdgeStyle;rounded=1;html=1;fontSize=10;endArrow=block;labelBackgroundColor=#ffffff;${dashed ? 'dashed=1;' : ''}" edge="1" parent="1" source="${from}" target="${to}"><mxGeometry relative="1" as="geometry"/></mxCell>`),
];
const xml = `<mxfile host="generated" agent="instagram/scripts/diagram.js">
  <diagram name="Architecture" id="instagram-architecture">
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
