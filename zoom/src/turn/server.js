// TURN-style relay for clients whose UDP is blocked (corporate firewalls): the client keeps ONE TCP
// connection (443-like) to the relay; the relay owns a UDP socket towards the SFU and shuttles packets
// both ways. Frames on the TCP stream: 2-byte length + packet.
// First line from the client: {"token": <join token>, "sfu": <sfu id>} - the relay only talks to our
// own SFUs (never an open relay). (Real TURN = RFC 8656 Allocate/permissions/ChannelData; same job.)
import dgram from 'node:dgram';
import dns from 'node:dns/promises';
import net from 'node:net';
import { verifyToken } from '../shared/auth.js';
import { config, sfuById } from '../shared/config.js';

let relays = 0;
net.createServer((tcp) => {
  let buf = Buffer.alloc(0);
  let udp = null; let target = null;
  tcp.on('data', async (d) => {
    buf = Buffer.concat([buf, d]);
    if (!udp) {
      const nl = buf.indexOf(10);
      if (nl < 0) return;
      const hello = JSON.parse(buf.subarray(0, nl).toString());
      buf = buf.subarray(nl + 1);
      const sfu = sfuById(hello.sfu);
      if (!verifyToken(hello.token, config.authSecret) || !sfu) { tcp.end(); return; }
      target = { address: (await dns.lookup(sfu.internal.host)).address, port: sfu.internal.port };
      udp = dgram.createSocket('udp4');
      udp.on('message', (pkt) => { const h = Buffer.alloc(2); h.writeUInt16BE(pkt.length); tcp.write(Buffer.concat([h, pkt])); });
      relays++;
      console.log(`[turn] relay #${relays} open -> ${sfu.id}`);
      tcp.write('OK\n');
    }
    while (buf.length >= 2 && buf.length >= 2 + buf.readUInt16BE(0)) {
      const n = buf.readUInt16BE(0);
      udp.send(buf.subarray(2, 2 + n), target.port, target.address);
      buf = buf.subarray(2 + n);
    }
  });
  const close = () => { try { udp?.close(); } catch { /* closed */ } };
  tcp.on('close', close); tcp.on('error', close);
}).listen(config.turn.port, '0.0.0.0', () => console.log(`[turn] tcp :${config.turn.port}`));
