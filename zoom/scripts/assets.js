// Pre-encoded "camera" media for the clients: VP8 simulcast layers (key frame every 30 frames, aligned
// across layers like a real simulcast encoder), a screen-share track and Opus audio (20 ms frames).
import { existsSync } from 'node:fs';
import { mkdir } from 'node:fs/promises';
import { join } from 'node:path';
import { run } from '../src/shared/media.js';

export async function makeAssets(dir) {
  await mkdir(dir, { recursive: true });
  const f = { layers: ['180p', '360p', '720p'].map((n) => join(dir, `${n}.ivf`)), screen: join(dir, 'screen.ivf'), opus: join(dir, 'voice.ogg') };
  const vp8 = (size, kbps, out) => ['-y', '-f', 'lavfi', '-i', `testsrc2=size=${size}:rate=30`, '-t', '10', '-c:v', 'libvpx', '-b:v', `${kbps}k`, '-g', '30', '-keyint_min', '30',
    '-deadline', 'realtime', '-cpu-used', '8', '-auto-alt-ref', '0', '-f', 'ivf', out];
  const jobs = [];
  [['320x180', 150], ['640x360', 500], ['1280x720', 1500]].forEach(([s, k], i) => { if (!existsSync(f.layers[i])) jobs.push(run('ffmpeg', ['-hide_banner', '-loglevel', 'error', ...vp8(s, k, f.layers[i])])); });
  if (!existsSync(f.screen)) jobs.push(run('ffmpeg', ['-hide_banner', '-loglevel', 'error', '-y', '-f', 'lavfi', '-i', 'smptehdbars=size=1280x720:rate=5', '-t', '10', '-c:v', 'libvpx', '-b:v', '300k', '-g', '10', '-deadline', 'realtime', '-cpu-used', '8', '-f', 'ivf', f.screen]));
  if (!existsSync(f.opus)) jobs.push(run('ffmpeg', ['-hide_banner', '-loglevel', 'error', '-y', '-f', 'lavfi', '-i', 'sine=frequency=330:sample_rate=48000', '-t', '10', '-c:a', 'libopus', '-b:a', '32k', '-frame_duration', '20', '-application', 'voip', f.opus]));
  await Promise.all(jobs);
  return f;
}
