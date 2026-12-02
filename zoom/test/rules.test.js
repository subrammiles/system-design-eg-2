import assert from 'node:assert/strict';
import { test } from 'node:test';
import { packetizeVp8, startsVp8Keyframe, vp8Descriptor } from '../src/shared/codec.js';
import { config } from '../src/shared/config.js';
import { decryptPayload, encryptPayload, keyPair, newRoomKey, openKey, sealKey } from '../src/shared/e2ee.js';
import { buildNack, buildPli, buildRemb, buildRr, buildRtp, packetKind, parseRtcp, parseRtp, seqDiff } from '../src/shared/rtp.js';
import { JitterBuffer, StreamRewriter, chooseLayer, forwardingPlan, nextEstimate, speakerOrder, videosThatFit } from '../src/shared/sfu-rules.js';
import { bindingRequest, bindingSuccess, checkIntegrity, parseStun } from '../src/shared/stun.js';

const L = config.media.layers;

test('RTP round trip with header extensions; demux STUN vs RTP vs RTCP (RFC 7983)', () => {
  const b = buildRtp({ pt: 96, seq: 65535, ts: 4294967295, ssrc: 0xdeadbeef, marker: true, payload: Buffer.from('hi'), ext: { captureMs: 1796000000123, layer: 2, level: 30, voice: true } });
  const r = parseRtp(b);
  assert.deepEqual([r.pt, r.seq, r.ts, r.ssrc, r.marker, r.ext.captureMs, r.ext.layer, r.ext.level, r.ext.voice, r.payload.toString()],
    [96, 65535, 4294967295, 0xdeadbeef, true, 1796000000123, 2, 30, true, 'hi']);
  assert.equal(packetKind(b), 'rtp');
  assert.equal(packetKind(buildPli(1, 2)), 'rtcp');
  assert.equal(packetKind(bindingRequest().buf), 'stun');
  assert.equal(seqDiff(2, 65534), 4);
});

test('RTCP feedback: NACK (PID+BLP), PLI, REMB, RR', () => {
  const fb = parseRtcp(Buffer.concat([buildNack(1, 2, [100, 101, 103, 140]), buildPli(1, 3), buildRemb(1, 1_234_567), buildRr(1, { ssrc: 9, fractionLost: 0.25, cumulativeLost: 4, highestSeq: 77, jitter: 12 })]));
  assert.deepEqual(fb[0].lost.sort((a, b) => a - b), [100, 101, 103, 140]);
  assert.equal(fb[1].type, 'pli');
  assert.ok(Math.abs(fb[2].bitrate - 1_234_567) / 1_234_567 < 0.001);
  assert.equal(fb[3].type, 'rr');
  assert.equal(fb[3].fractionLost, 0.25);
});

test('STUN binding with ICE short-term credentials (MESSAGE-INTEGRITY)', () => {
  const { buf } = bindingRequest({ username: 'sfu1:cli1', password: 'sfu-secret' });
  const m = parseStun(buf);
  assert.equal(m.attrs.username, 'sfu1:cli1');
  assert.ok(checkIntegrity(buf, m, 'sfu-secret'));
  assert.ok(!checkIntegrity(buf, m, 'wrong'));
  const resp = parseStun(bindingSuccess(m.tid, { ip: '203.0.113.7', port: 54321 }, 'sfu-secret'));
  assert.deepEqual(resp.attrs.mapped, { ip: '203.0.113.7', port: 54321 });
});

test('VP8 RTP payload: descriptor, key frame detection on the first packet only', () => {
  const key = Buffer.concat([Buffer.from([0x10, 0x02, 0x00]), Buffer.alloc(3000, 7)]); // tag bit0=0 -> key frame
  const pk = packetizeVp8(key.subarray(0));
  assert.equal(pk.length, 3);
  assert.equal(vp8Descriptor(pk[0]).start, true);
  assert.ok(startsVp8Keyframe(pk[0]) && !startsVp8Keyframe(pk[1]));
  assert.ok(!startsVp8Keyframe(packetizeVp8(Buffer.from([0x31, 1, 2]))[0])); // delta frame
});

test('E2EE: key sealed per participant; payload encrypted, routing bytes left clear', () => {
  const host = keyPair(); const guest = keyPair();
  const k = newRoomKey();
  assert.deepEqual(openKey(sealKey(k, host.privateKey, guest.publicKey), guest.privateKey, host.publicKey), k);
  const vp8 = Buffer.concat([Buffer.from([0x10, 0x00]), Buffer.alloc(200, 9)]);
  const enc = encryptPayload(vp8, k, 'video');
  assert.ok(startsVp8Keyframe(enc));                   // the SFU can still find key frames
  assert.ok(!enc.includes(Buffer.alloc(32, 9)));        // ... but not the picture
  assert.deepEqual(decryptPayload(enc, k, 'video'), vp8);
  assert.throws(() => decryptPayload(enc, newRoomKey(), 'video'));
});

test('simulcast layer from bandwidth; last-N / loudest speakers in big rooms', () => {
  assert.equal(chooseLayer(3_000_000, 1, L), 2);
  assert.equal(chooseLayer(3_000_000, 4, L), 1);
  assert.equal(chooseLayer(300_000, 1, L), 0);
  assert.equal(videosThatFit(2_000_000, 3, L), 3);
  assert.equal(videosThatFit(420_000, 2, L), 1);   // two 180p videos don't fit: keep one (the speaker)
  assert.equal(videosThatFit(100_000, 2, L), 0);   // audio only
  const people = Array.from({ length: 10 }, (_, i) => `p${i}`);
  const spoke = new Map([['p7', 3000], ['p2', 2000], ['p5', 1000]]);
  const order = speakerOrder(people, spoke);
  assert.deepEqual(order.slice(0, 3), ['p7', 'p2', 'p5']);
  const plan = forwardingPlan('p0', people, order, config.media);
  assert.deepEqual([...plan.audio], ['p7', 'p2', 'p5']);
  assert.equal(plan.video.size, 4);
  assert.equal(forwardingPlan('p0', people.slice(0, 4), order, config.media).video.size, 3);
});

test('stream rewriter: switches only at a key frame of the target layer, numbering stays continuous', () => {
  const r = new StreamRewriter(0);
  assert.equal(r.map(0, 500, 9000, false), null);            // no key frame yet: drop
  assert.deepEqual(r.map(0, 501, 12000, true), { seq: 501, ts: 12000 });
  assert.deepEqual(r.map(0, 502, 12000, false), { seq: 502, ts: 12000 });
  r.target = 2;
  assert.deepEqual(r.map(0, 503, 15000, false), { seq: 503, ts: 15000 }); // still on layer 0
  assert.equal(r.map(2, 9000, 15000, false), null);          // layer 2 delta: can't switch yet
  const s = r.map(2, 9001, 18000, true);                     // layer 2 key frame: switch
  assert.deepEqual(s, { seq: 504, ts: 18000 });
  assert.equal(r.map(0, 504, 18000, true), null);            // old layer now dropped
  assert.equal(r.switches, 1);
});

test('bandwidth estimate: backs off on loss or queueing delay, probes up when clean, holds after a back-off', () => {
  assert.ok(nextEstimate(2e6, { receivedBps: 1e6, lossFraction: 0.2 }).estimate < 1e6);
  assert.equal(nextEstimate(2e6, { receivedBps: 1e6, lossFraction: 0, queueDelayMs: 150 }).estimate, 850_000);
  assert.equal(nextEstimate(2e6, { receivedBps: 1e6, lossFraction: 0.05 }).estimate, 2e6);
  assert.ok(nextEstimate(300_000, { receivedBps: 200_000, lossFraction: 0 }).estimate > 300_000); // probes beyond what arrived
  assert.equal(nextEstimate(1e6, { receivedBps: 1e6, lossFraction: 0, sinceDecreaseMs: 1000 }).estimate, 1e6);
  assert.equal(nextEstimate(7.9e6, { receivedBps: 1e6, lossFraction: 0 }).estimate, 8e6);
  assert.ok(Math.abs(nextEstimate(1e6, { receivedBps: 1e6, lossFraction: 0, capacity: 1e6 }).estimate - 1.015e6) < 1); // near the found capacity: creep
});

test('jitter buffer reorders, waits for retransmission, then gives up', () => {
  const jb = new JitterBuffer({ minDelayMs: 0, maxWaitMs: 100 });
  for (const s of [10, 12, 11, 14]) jb.push(s, 0, 0, s);
  assert.deepEqual(jb.pop(1), [10, 11, 12]);
  assert.deepEqual(jb.missing(), [13]);
  assert.deepEqual(jb.pop(50), []);         // 13 may still be retransmitted
  jb.push(13, 60, 0, 13);
  assert.deepEqual(jb.pop(61), []);          // the late packet raised the jitter estimate -> longer playout delay
  assert.ok(jb.delayMs > 10);
  assert.deepEqual(jb.pop(80), [13, 14]);
  jb.push(16, 200, 0, 16);
  assert.deepEqual(jb.pop(320), [16]);      // 15 never came: counted lost after maxWait
  assert.equal(jb.lost, 1);
  assert.ok(jb.reordered >= 1);
});
