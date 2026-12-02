// STUN (RFC 5389) - enough for the STUN server and ICE connectivity checks:
//   Binding Request / Success Response, USERNAME, XOR-MAPPED-ADDRESS, MESSAGE-INTEGRITY (HMAC-SHA1
//   keyed with the ICE password of the agent being checked, RFC 8445 short-term credentials).
import { createHmac, randomBytes, timingSafeEqual } from 'node:crypto';

const MAGIC = 0x2112a442;
const TYPE = { BINDING_REQUEST: 0x0001, BINDING_SUCCESS: 0x0101 };
const ATTR = { USERNAME: 0x0006, MESSAGE_INTEGRITY: 0x0008, XOR_MAPPED_ADDRESS: 0x0020 };

function attr(type, value) {
  const pad = (4 - (value.length % 4)) % 4;
  const b = Buffer.alloc(4 + value.length + pad);
  b.writeUInt16BE(type, 0); b.writeUInt16BE(value.length, 2); value.copy(b, 4);
  return b;
}
function header(type, length, tid) {
  const h = Buffer.alloc(20);
  h.writeUInt16BE(type, 0); h.writeUInt16BE(length, 2); h.writeUInt32BE(MAGIC, 4); tid.copy(h, 8);
  return h;
}
/** Append MESSAGE-INTEGRITY: HMAC-SHA1 over the message with the length field already counting the MI attribute. */
function withIntegrity(type, tid, attrs, password) {
  const body = Buffer.concat(attrs);
  const pre = Buffer.concat([header(type, body.length + 24, tid), body]);
  const mac = createHmac('sha1', password).update(pre).digest();
  return Buffer.concat([pre, attr(ATTR.MESSAGE_INTEGRITY, mac)]);
}
function xorAddress(ip, port) {
  const v = Buffer.alloc(8);
  v[1] = 0x01; v.writeUInt16BE(port ^ (MAGIC >>> 16), 2);
  ip.split('.').forEach((o, i) => { v[4 + i] = Number(o) ^ ((MAGIC >>> (24 - 8 * i)) & 0xff); });
  return v;
}

export function bindingRequest({ username, password } = {}) {
  const tid = randomBytes(12);
  if (!username) return { tid, buf: header(TYPE.BINDING_REQUEST, 0, tid) };
  return { tid, buf: withIntegrity(TYPE.BINDING_REQUEST, tid, [attr(ATTR.USERNAME, Buffer.from(username))], password) };
}
export function bindingSuccess(tid, { ip, port }, password) {
  const attrs = [attr(ATTR.XOR_MAPPED_ADDRESS, xorAddress(ip, port))];
  return password ? withIntegrity(TYPE.BINDING_SUCCESS, tid, attrs, password) : Buffer.concat([header(TYPE.BINDING_SUCCESS, attrs[0].length, tid), attrs[0]]);
}

export function parseStun(buf) {
  if (buf.length < 20 || buf.readUInt32BE(4) !== MAGIC) return null;
  const msg = { type: buf.readUInt16BE(0), tid: buf.subarray(8, 20), attrs: {} };
  for (let off = 20; off + 4 <= buf.length;) {
    const t = buf.readUInt16BE(off); const len = buf.readUInt16BE(off + 2);
    const v = buf.subarray(off + 4, off + 4 + len);
    if (t === ATTR.USERNAME) msg.attrs.username = v.toString();
    if (t === ATTR.MESSAGE_INTEGRITY) msg.attrs.integrity = { value: v, offset: off };
    if (t === ATTR.XOR_MAPPED_ADDRESS) {
      msg.attrs.mapped = { port: v.readUInt16BE(2) ^ (MAGIC >>> 16), ip: [0, 1, 2, 3].map((i) => v[4 + i] ^ ((MAGIC >>> (24 - 8 * i)) & 0xff)).join('.') };
    }
    off += 4 + len + ((4 - (len % 4)) % 4);
  }
  msg.isRequest = msg.type === TYPE.BINDING_REQUEST;
  msg.isSuccess = msg.type === TYPE.BINDING_SUCCESS;
  return msg;
}
/** Verify MESSAGE-INTEGRITY with the given password. */
export function checkIntegrity(buf, msg, password) {
  if (!msg.attrs.integrity) return false;
  const pre = Buffer.from(buf.subarray(0, msg.attrs.integrity.offset));
  pre.writeUInt16BE(msg.attrs.integrity.offset - 20 + 24, 2);
  const mac = createHmac('sha1', password).update(pre).digest();
  return mac.length === msg.attrs.integrity.value.length && timingSafeEqual(mac, msg.attrs.integrity.value);
}
