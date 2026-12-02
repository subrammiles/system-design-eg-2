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
  ['alice', '<b>Client (asia)</b><br>VP8 simulcast 180/360/720p + Opus<br>jitter buffer · NACK/PLI/REMB/RR<br>E2EE (optional)', 40, 60, 230, 100, C.client],
  ['erin', '<b>Client behind firewall</b><br>UDP blocked', 40, 260, 230, 60, C.client],
  ['sam', '<b>Clients (us)</b>', 40, 420, 230, 50, C.client],

  ['sig', '<b>Signaling</b> (HTTPS + WebSocket)<br>passcode · codec offer/answer<br>SFU by region · ICE creds · SSRCs<br>chat · roster · E2EE key relay · failover', 360, 40, 260, 110, C.svc],
  ['stun', '<b>STUN</b><br>server-reflexive address', 360, 190, 260, 50, C.edge],
  ['turn', '<b>TURN</b> (TCP relay)', 360, 270, 260, 50, C.edge],

  ['sfuA', '<b>SFU asia</b> (UDP :10000)<br>ICE-lite · forward, never decode<br>layer per subscriber @ key frames<br>last-N · loudest 3 · NACK cache · PLI', 700, 130, 270, 110, C.worker],
  ['sfuU', '<b>SFU us</b> (UDP :10001)', 700, 400, 270, 60, C.worker],

  ['redis', '<b>Redis</b><br>rosters · SFU heartbeats · events', 1050, 40, 230, 60, C.hot],
  ['pg', '<b>PostgreSQL</b><br>meetings · participants · chat · recordings', 1050, 130, 230, 60, C.store],
  ['rec', '<b>Recorder</b><br>hidden participant → FFmpeg (SDP) → WebM', 1050, 260, 230, 70, C.worker],
  ['legend', '<b>Media path</b>: RTP/UDP client → SFU → clients (one upstream per sender)<br>RTCP back: NACK (retransmit from SFU cache), PLI (key frame), REMB (layer choice)<br>Cross-region: SFU → SFU cascade, one copy per publisher', 40, 520, 700, 70, C.note],
];

// [from, to, label, dashed?]
const edges = [
  ['alice', 'sig', 'WS'], ['alice', 'stun', 'binding'], ['alice', 'sfuA', 'RTP / RTCP / STUN (UDP)'],
  ['erin', 'turn', 'TCP'], ['turn', 'sfuA', 'UDP'], ['sam', 'sfuU', 'UDP'],
  ['sfuA', 'sfuU', 'cascade'], ['sig', 'redis', ''], ['sfuA', 'redis', 'heartbeat · speaker', true], ['sig', 'pg', ''], ['rec', 'sfuA', 'RTP', true],
];

const esc = (s) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
const cells = [
  '<mxCell id="title" value="&lt;b&gt;Zoom-style conferencing — architecture as implemented (signaling · SFU media plane · NAT traversal · recording)&lt;/b&gt;" style="text;html=1;fontSize=20;align=left;" vertex="1" parent="1"><mxGeometry x="40" y="-20" width="1200" height="40" as="geometry"/></mxCell>',
  ...nodes.map(([id, label, x, y, w, h, style]) =>
    `<mxCell id="${id}" value="${esc(label)}" style="rounded=1;whiteSpace=wrap;html=1;arcSize=8;fontSize=12;${style}" vertex="1" parent="1"><mxGeometry x="${x}" y="${y}" width="${w}" height="${h}" as="geometry"/></mxCell>`),
  ...edges.map(([from, to, label, dashed], i) =>
    `<mxCell id="e${i}" value="${esc(label)}" style="edgeStyle=orthogonalEdgeStyle;rounded=1;html=1;fontSize=10;endArrow=block;labelBackgroundColor=#ffffff;${dashed ? 'dashed=1;' : ''}" edge="1" parent="1" source="${from}" target="${to}"><mxGeometry relative="1" as="geometry"/></mxCell>`),
];
const xml = `<mxfile host="generated" agent="zoom/scripts/diagram.js">
  <diagram name="Architecture" id="zoom-architecture">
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
