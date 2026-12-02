import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { test } from 'node:test';
import { config } from '../src/shared/config.js';
import {
  allowedRenditions, chooseVariant, decryptSegment, encryptSegment, isAvailable, looksLikeTs, masterPlaylist, maturityAllowed,
  mediaPlaylist, newContentKey, pickEdge, signCdnPath, signSession, trendingWeights, unwrapKey, verifySession, wrapKey,
} from '../src/shared/rules.js';

const L = config.encoding.ladder;

test('plan + device decide the renditions (Basic never sees 1080p, a 720p phone never gets 1080p)', () => {
  assert.deepEqual(allowedRenditions(L, { planMaxHeight: config.plans.BASIC.maxHeight }).map((r) => r.name), ['240p', '480p']);
  assert.deepEqual(allowedRenditions(L, { planMaxHeight: 1080, deviceMaxHeight: 720 }).map((r) => r.name), ['240p', '480p', '720p']);
  assert.equal(allowedRenditions(L, { planMaxHeight: 1080 }).length, 4);
});

test('maturity and licensing windows', () => {
  assert.ok(maturityAllowed('ADULT', 'TEEN'));
  assert.ok(!maturityAllowed('KIDS', 'TEEN'));
  const now = Date.now();
  const w = [{ country: 'IN', available_from: new Date(now - 1000), available_to: null }, { country: 'US', available_from: new Date(now + 86_400_000) }];
  assert.ok(isAvailable(w, 'IN', now));
  assert.ok(!isAvailable(w, 'US', now));                  // window not open yet
  assert.ok(isAvailable(w, 'US', now + 2 * 86_400_000));
  assert.ok(!isAvailable(w, 'GB', now));                  // never licensed there
});

test('CDN URL signing matches nginx secure_link (md5(expires + uri + " " + secret), base64url)', () => {
  const u = signCdnPath('/media/m1/v/720p/000_00.ts', 1900000000, 's3cret');
  const expected = createHash('md5').update('1900000000/media/m1/v/720p/000_00.ts s3cret').digest('base64').replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
  assert.equal(u, `/media/m1/v/720p/000_00.ts?md5=${expected}&expires=1900000000`);
});

test('session tokens: valid, tampered, expired', () => {
  const exp = Math.floor(Date.now() / 1000) + 60;
  const t = signSession('sess1', exp, 'k');
  assert.ok(verifySession('sess1', t, 'k'));
  assert.ok(!verifySession('sess2', t, 'k'));
  assert.ok(!verifySession('sess1', `${exp}.AAAA`, 'k'));
  assert.ok(!verifySession('sess1', signSession('sess1', exp - 120, 'k'), 'k'));
});

test('content key envelope + AES-128 segment encryption round trip', () => {
  const { key, iv } = newContentKey();
  const wrapped = wrapKey(key, 'kek');
  assert.ok(!wrapped.includes(key));
  assert.deepEqual(unwrapKey(wrapped, 'kek'), key);
  assert.throws(() => unwrapKey(wrapped, 'wrong-kek'));
  const ts = Buffer.alloc(188 * 10);
  for (let i = 0; i < ts.length; i += 188) ts[i] = 0x47;
  const enc = encryptSegment(ts, key, iv);
  assert.ok(!looksLikeTs(enc));
  assert.ok(looksLikeTs(decryptSegment(enc, key, iv)));
});

test('dynamic manifests: only allowed renditions, preferred audio/subtitle language first', () => {
  const m = masterPlaylist({ renditions: L.slice(0, 2), audio: ['en', 'hi'], subtitles: ['en', 'hi', 'es'], preferredLangs: ['hi', 'en'], uri: (p) => `/m/${p}.m3u8` });
  assert.ok(m.includes('LANGUAGE="hi",NAME="Hindi",DEFAULT=YES'));
  assert.ok(m.includes('LANGUAGE="en",NAME="English",DEFAULT=NO'));
  assert.ok(!m.includes('v/720p') && m.includes('v/480p'));
  assert.ok(m.includes('TYPE=SUBTITLES,GROUP-ID="subs",LANGUAGE="en",NAME="English",DEFAULT=YES')); // first preferred lang not already the audio
  const p = mediaPlaylist({ segments: [{ duration: 4, path: 'a.ts' }, { duration: 3.2, path: 'b.ts' }], keyUri: '/lic', iv: Buffer.alloc(16, 1), segmentUrl: (x) => `https://edge/${x}` });
  assert.ok(p.includes('#EXT-X-KEY:METHOD=AES-128,URI="/lic",IV=0x0101'));
  assert.ok(p.includes('#EXT-X-TARGETDURATION:4') && p.trim().endsWith('#EXT-X-ENDLIST'));
});

test('edge steering: regional edge unless degraded or down', () => {
  const edges = [{ id: 'blr', region: 'south' }, { id: 'mum', region: 'west' }];
  assert.equal(pickEdge(edges, 'west').id, 'mum');
  assert.equal(pickEdge(edges, 'west', { degraded: new Set(['mum']) }).id, 'blr');
  assert.equal(pickEdge(edges, 'west', { down: new Set(['mum']) }).id, 'blr');
  assert.equal(pickEdge(edges, 'west', { degraded: new Set(['mum', 'blr']) }).id, 'mum'); // all degraded: stay regional
});

test('ABR: fast start low, then throughput with a buffer-dependent safety margin', () => {
  const v = [{ bandwidth: 528_000 }, { bandwidth: 1_128_000 }, { bandwidth: 2_628_000 }, { bandwidth: 5_128_000 }];
  assert.equal(chooseVariant(v, { startup: true }), v[0]);
  assert.equal(chooseVariant(v, { throughputBps: 8_000_000, bufferS: 20 }), v[3]);
  assert.equal(chooseVariant(v, { throughputBps: 8_000_000, bufferS: 4 }), v[2]); // low buffer: be careful
  assert.equal(chooseVariant(v, { throughputBps: 300_000, bufferS: 20 }), v[0]);
});

test('trending: hourly buckets with decaying weights (halves every 6 h, never overflows)', () => {
  const w = trendingWeights(Date.UTC(2030, 0, 1, 12, 30));
  assert.equal(w.length, 24);
  assert.equal(w[0].weight, 1);
  assert.equal(w[6].weight, 0.5);
  assert.equal(w[0].bucket - w[23].bucket, 23);
  assert.ok(w.every((x) => Number.isFinite(x.weight)));
});
