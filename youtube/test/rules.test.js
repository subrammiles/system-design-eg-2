import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { test } from 'node:test';
import { frameDistance, livePlaylist, masterPlaylist, mergeFeed, rtmpPublishKey, signPath, similarity, storyboardVtt, trendingWeights } from '../src/shared/rules.js';

test('signed upload path matches nginx secure_link', () => {
  const u = signPath('/uploads/v1/a.mp4', 1900000000, 'k');
  const md5 = createHash('md5').update('1900000000/uploads/v1/a.mp4 k').digest('base64url');
  assert.equal(u, `/uploads/v1/a.mp4?md5=${md5}&expires=1900000000`);
});

test('fingerprint: re-encode noise is close, different content is far; whole-sequence similarity', () => {
  const frame = Buffer.from(Array.from({ length: 144 }, (_, i) => (i * 37) % 251));
  const reencoded = Buffer.from([...frame].map((v, i) => Math.max(0, Math.min(255, v + ((i % 5) - 2)))));
  const other = Buffer.from(Array.from({ length: 144 }, (_, i) => (i * 91 + 17) % 253));
  assert.ok(frameDistance(frame, reencoded) < 3);
  assert.ok(frameDistance(frame, other) > 20);
  const A = [frame, frame, frame].map((x) => x.toString('base64'));
  assert.equal(similarity(A, [reencoded, reencoded, reencoded].map((x) => x.toString('base64'))), 1);
  assert.equal(similarity(A, [other, other, frame].map((x) => x.toString('base64'))), 1 / 3);
  assert.equal(similarity(A, [...A, ...A]), 0); // very different length: not the same video
});

test('live playlist: sliding window with media sequence, replay with ENDLIST', () => {
  const segs = Array.from({ length: 10 }, (_, i) => ({ uri: `seg_${i}.ts`, duration: 2, pdt: Date.UTC(2026, 0, 1, 0, 0, i * 2) }));
  const live = livePlaylist(segs, { window: 6 });
  assert.ok(live.includes('#EXT-X-MEDIA-SEQUENCE:4'));
  assert.ok(!live.includes('seg_3.ts') && live.includes('seg_9.ts') && !live.includes('ENDLIST'));
  assert.ok(live.includes('#EXT-X-PROGRAM-DATE-TIME:2026-01-01T00:00:18.000Z'));
  const vod = livePlaylist(segs, { ended: true });
  assert.ok(vod.includes('#EXT-X-MEDIA-SEQUENCE:0') && vod.includes('seg_0.ts') && vod.trim().endsWith('#EXT-X-ENDLIST'));
});

test('master playlist lists rungs low to high', () => {
  const m = masterPlaylist([{ name: '720p', height: 720, kbps: 2500 }, { name: '240p', height: 240, kbps: 400 }]);
  assert.ok(m.indexOf('240p/index.m3u8') < m.indexOf('720p/index.m3u8'));
  assert.ok(m.includes('RESOLUTION=1280x720'));
});

test('storyboard VTT: one sprite, tile offsets per time range', () => {
  const v = storyboardVtt({ duration: 9, every: 2, cols: 3, tileW: 160, tileH: 90, sprite: 'sb.jpg' });
  assert.ok(v.includes('00:00:00.000 --> 00:00:02.000\nsb.jpg#xywh=0,0,160,90'));
  assert.ok(v.includes('00:00:06.000 --> 00:00:08.000\nsb.jpg#xywh=0,90,160,90'));   // 4th tile wraps to row 2
  assert.ok(v.includes('00:00:08.000 --> 00:00:09.000'));
});

test('RTMP publish key is read from the AMF0 publish command', () => {
  const num = Buffer.alloc(9); num[0] = 0x00; num.writeDoubleBE(5, 1);
  const str = (s) => Buffer.concat([Buffer.from([0x02]), Buffer.from([0, s.length]), Buffer.from(s)]);
  const cmd = Buffer.concat([Buffer.from([0xc3, 1, 2, 3]), str('publish'), num, Buffer.from([0x05]), str('sk_abc123'), str('live')]);
  assert.equal(rtmpPublishKey(cmd), 'sk_abc123');
  assert.equal(rtmpPublishKey(cmd.subarray(0, 20)), null); // not complete yet
  assert.equal(rtmpPublishKey(Buffer.from('connect...')), null);
});

test('hybrid feed merge: newest first, no duplicates', () => {
  const f = mergeFeed([{ video_id: 'a', published_at: '2026-01-02' }, { video_id: 'b', published_at: '2026-01-01' }], [{ video_id: 'c', published_at: '2026-01-03' }, { video_id: 'a', published_at: '2026-01-02' }]);
  assert.deepEqual(f.map((x) => x.video_id), ['c', 'a', 'b']);
});

test('trending weights decay and stay finite', () => {
  const w = trendingWeights(Date.UTC(2030, 0, 1));
  assert.equal(w[6].weight, 0.5);
  assert.ok(w.every((x) => Number.isFinite(x.weight)));
});
