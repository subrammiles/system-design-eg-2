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
  ['client', '<b>Shopper</b><br>search · product · cart<br>checkout · track · review', 40, 190, 190, 80, C.client],
  ['api', '<b>API gateway + services</b><br>rate limit (token bucket, Lua)<br>catalog (cache-aside) · search (cached)<br>cart (Redis, guest merge) · checkout (202)<br>orders · reviews · signed webhooks', 290, 140, 280, 160, C.svc],
  ['redis', '<b>Redis</b><br>product:{id} · search:{hash} · cart:{u}<br>rl:{class}:{u} · fbt:{product}', 650, 20, 300, 70, C.hot],
  ['es', '<b>Elasticsearch</b><br>products: text × popularity × rating', 650, 110, 300, 50, C.hot],
  ['pg', '<b>PostgreSQL</b><br>products · inventory (on_hand, reserved, CHECKs)<br>orders · items · reservations · events<br>payment_events · shipments · reviews', 650, 180, 300, 90, C.store],
  ['kafka', '<b>Kafka</b><br>checkout · payments · order-events · catalog', 290, 360, 280, 60, C.stream],
  ['orders', '<b>Order service (saga)</b><br>reserve (row locks, fixed order)<br>pay → confirm | release | refund<br>sweeper: hold timeout', 1030, 120, 270, 100, C.worker],
  ['paygw', '<b>Payment gateway</b> (external, simulated)<br>202 now, signed webhook later ×2', 1030, 20, 270, 60, C.ext],
  ['ful', '<b>Fulfilment</b><br>shipment per warehouse<br>CREATED → … → DELIVERED', 1030, 250, 270, 70, C.worker],
  ['idx', '<b>Indexer</b><br>catalog → ES · sales · bought-together', 1030, 340, 270, 50, C.worker],
  ['notif', '<b>Notifier</b><br>email · SMS · push', 1030, 410, 270, 50, C.worker],
];
const edges = [
  ['client', 'api', 'REST'], ['api', 'redis', ''], ['api', 'es', 'search'], ['api', 'pg', ''], ['api', 'kafka', 'CHECKOUT'],
  ['kafka', 'orders', ''], ['orders', 'paygw', 'charge / refund'], ['paygw', 'api', 'webhook', true], ['orders', 'pg', 'tx', true],
  ['kafka', 'ful', ''], ['kafka', 'idx', ''], ['kafka', 'notif', ''], ['idx', 'es', '', true], ['idx', 'redis', 'fbt', true],
];

const esc = (s) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
const cells = [
  '<mxCell id="title" value="&lt;b&gt;Amazon e-commerce — architecture as implemented (catalog · search · cart · order saga · fulfilment)&lt;/b&gt;" style="text;html=1;fontSize=20;align=left;" vertex="1" parent="1"><mxGeometry x="40" y="-20" width="1200" height="40" as="geometry"/></mxCell>',
  ...nodes.map(([id, label, x, y, w, h, style]) =>
    `<mxCell id="${id}" value="${esc(label)}" style="rounded=1;whiteSpace=wrap;html=1;arcSize=8;fontSize=12;${style}" vertex="1" parent="1"><mxGeometry x="${x}" y="${y}" width="${w}" height="${h}" as="geometry"/></mxCell>`),
  ...edges.map(([from, to, label, dashed], i) =>
    `<mxCell id="e${i}" value="${esc(label)}" style="edgeStyle=orthogonalEdgeStyle;rounded=1;html=1;fontSize=10;endArrow=block;labelBackgroundColor=#ffffff;${dashed ? 'dashed=1;' : ''}" edge="1" parent="1" source="${from}" target="${to}"><mxGeometry relative="1" as="geometry"/></mxCell>`),
];
const xml = `<mxfile host="generated" agent="amazon/scripts/diagram.js">
  <diagram name="Architecture" id="amazon-architecture">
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
