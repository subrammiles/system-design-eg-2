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
  ['players', '<b>Players</b><br>WebSocket: sit · act · chat<br>HTTP: play · buy-in · wallet', 40, 120, 190, 80, C.client],
  ['specs', '<b>Spectators</b><br>/watch (no hole cards)', 40, 260, 190, 60, C.client],
  ['gw', '<b>Gateway</b><br>matchmaking (seat claims, rating window)<br>buy-in → escrow (saga step 1)<br>WS proxy: owner lease → else rendezvous hash<br>heartbeat · transparent re-route on crash<br>spectator fan-out · hand verify', 290, 100, 290, 170, C.svc],
  ['g1', '<b>Game server 1</b><br>table actors (mailbox each)<br>decide → append (fenced) → apply<br>turn / grace / next-hand timers', 660, 40, 270, 100, C.hot],
  ['g2', '<b>Game server 2</b><br>takes over a dead server\'s tables:<br>snapshot + replay of ev:{table}', 660, 170, 270, 90, C.hot],
  ['redis', '<b>Redis</b><br>owner:{t} lease · alive:{server}<br>ev:{t} event stream · snap:{t}<br>tableinfo / claims · spec:{t} pub/sub<br>hands stream · lb:net ZSET', 1010, 60, 290, 130, C.stream],
  ['pg', '<b>PostgreSQL</b><br>users (rating) · double-entry ledger<br>(wallet / escrow / house, CHECK ≥ 0)<br>buyins · hands archive · fraud_flags', 660, 320, 300, 100, C.store],
  ['arch', '<b>Archiver</b><br>hands → PG · leaderboard · Elo<br>SAME_IP · CHIP_DUMP<br>abandoned buy-in refunds', 1010, 250, 290, 100, C.worker],
  ['engine', '<b>Engine</b> (pure, deterministic)<br>NLHE: side pots, short all-in,<br>heads-up blinds, evaluator<br>shuffle = HMAC-DRBG(server seed, client seeds)<br>commit sha256 → reveal at hand end', 290, 330, 290, 110, C.note],
];
const edges = [
  ['players', 'gw', 'WS / REST'], ['specs', 'gw', 'WS'], ['gw', 'g1', 'WS proxy'], ['gw', 'g2', '', true], ['gw', 'redis', 'route · claims · psubscribe'],
  ['gw', 'pg', 'ledger'], ['g1', 'redis', 'XADD (fenced) · lease'], ['g2', 'redis', '', true], ['g1', 'pg', 'seat · cash-out'],
  ['redis', 'arch', 'hands (group)'], ['arch', 'pg', ''], ['engine', 'g1', 'used by', true],
];

const esc = (s) => s.replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
const cells = [
  '<mxCell id="title" value="&lt;b&gt;Online poker — architecture as implemented (table actors · leases · event log · ledger)&lt;/b&gt;" style="text;html=1;fontSize=20;align=left;" vertex="1" parent="1"><mxGeometry x="40" y="-20" width="1200" height="40" as="geometry"/></mxCell>',
  ...nodes.map(([id, label, x, y, w, h, style]) =>
    `<mxCell id="${id}" value="${esc(label)}" style="rounded=1;whiteSpace=wrap;html=1;arcSize=8;fontSize=12;${style}" vertex="1" parent="1"><mxGeometry x="${x}" y="${y}" width="${w}" height="${h}" as="geometry"/></mxCell>`),
  ...edges.map(([from, to, label, dashed], i) =>
    `<mxCell id="e${i}" value="${esc(label)}" style="edgeStyle=orthogonalEdgeStyle;rounded=1;html=1;fontSize=10;endArrow=block;labelBackgroundColor=#ffffff;${dashed ? 'dashed=1;' : ''}" edge="1" parent="1" source="${from}" target="${to}"><mxGeometry relative="1" as="geometry"/></mxCell>`),
];
const xml = `<mxfile host="generated" agent="poker/scripts/diagram.js">
  <diagram name="Architecture" id="poker-architecture">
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
