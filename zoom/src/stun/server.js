// STUN server (RFC 5389): "what is my public address?" A client behind NAT sends a Binding Request;
// the answer carries the address the packet arrived FROM (its NAT mapping) - a server-reflexive ICE
// candidate. (Here the Docker NAT plays the home router: the host sees a different address than it bound.)
import dgram from 'node:dgram';
import { config } from '../shared/config.js';
import { bindingSuccess, parseStun } from '../shared/stun.js';

const sock = dgram.createSocket('udp4');
let answered = 0;
sock.on('message', (buf, rinfo) => {
  const m = parseStun(buf);
  if (!m?.isRequest) return;
  answered++;
  sock.send(bindingSuccess(m.tid, { ip: rinfo.address, port: rinfo.port }), rinfo.port, rinfo.address);
});
setInterval(() => { if (answered) console.log(`[stun] ${answered} binding requests answered`); answered = 0; }, 60_000).unref();
sock.bind(config.stun.port, '0.0.0.0', () => console.log(`[stun] udp :${config.stun.port}`));
