// FFmpeg / FFprobe helpers.
import { spawn } from 'node:child_process';

export function run(cmd, args, { timeoutMs = 300_000 } = {}) {
  return new Promise((resolve, reject) => {
    const p = spawn(cmd, args, { stdio: ['ignore', 'pipe', 'pipe'] });
    const out = []; const err = [];
    p.stdout.on('data', (d) => out.push(d));
    p.stderr.on('data', (d) => err.push(d));
    const t = setTimeout(() => { p.kill('SIGKILL'); reject(new Error(`${cmd} timed out`)); }, timeoutMs);
    p.on('error', (e) => { clearTimeout(t); reject(e); });
    p.on('close', (code) => {
      clearTimeout(t);
      if (code === 0) resolve(Buffer.concat(out));
      else reject(new Error(`${cmd} exited ${code}: ${Buffer.concat(err).toString().trim().split('\n').slice(-3).join(' | ')}`));
    });
  });
}
export const ffmpeg = (args, o) => run('ffmpeg', ['-hide_banner', '-loglevel', 'error', '-y', ...args], o);

export async function probe(file) {
  const j = JSON.parse((await run('ffprobe', ['-v', 'error', '-show_format', '-show_streams', '-of', 'json', file])).toString());
  const v = j.streams.find((s) => s.codec_type === 'video');
  return {
    duration: Number(j.format.duration),
    video: v && { codec: v.codec_name, width: v.width, height: v.height },
    audio: j.streams.filter((s) => s.codec_type === 'audio').map((s, i) => ({ index: i, codec: s.codec_name, lang: (s.tags?.language ?? 'und').slice(0, 2) })),
  };
}

const LANG3 = { en: 'eng', hi: 'hin', es: 'spa', ta: 'tam', ko: 'kor', fr: 'fra' };
const PATTERNS = ['testsrc2', 'smptehdbars', 'rgbtestsrc', 'mandelbrot', 'testsrc', 'yuvtestsrc'];
/**
 * A synthetic "studio mezzanine": 1080p H.264 (GOP = 1 s, so it can be split on any second),
 * one audio track per language (different tones so tracks are distinguishable).
 */
export async function makeMezzanine(file, { seconds = 40, pattern = 0, audioLangs = ['en', 'hi'], box } = {}) {
  const src = PATTERNS[pattern % PATTERNS.length];
  // boxes: big filled rectangles -> otherwise identical test clips become different content (large-scale structure)
  const draw = [].concat(box ?? []).map((b) => `,drawbox=x=${b.x}:y=${b.y}:w=520:h=340:color=${b.color}:t=fill`).join('');
  const args = ['-f', 'lavfi', '-i', `${src}=size=1920x1080:rate=25${draw}`];
  audioLangs.forEach((_, i) => args.push('-f', 'lavfi', '-i', `sine=frequency=${330 + i * 220}:sample_rate=48000`));
  args.push('-t', String(seconds), '-map', '0:v');
  audioLangs.forEach((l, i) => args.push('-map', `${i + 1}:a`, `-metadata:s:a:${i}`, `language=${LANG3[l] ?? l}`));
  args.push('-c:v', 'libx264', '-preset', 'veryfast', '-g', '25', '-keyint_min', '25', '-sc_threshold', '0', '-pix_fmt', 'yuv420p', '-b:v', '6M',
    '-c:a', 'aac', '-b:a', '128k', '-movflags', '+faststart', file);
  await ffmpeg(args);
}

/** WebVTT subtitles: one cue every 4 s (stand-in for the localisation team's timed text). */
export function makeVtt(seconds, lang, title) {
  const ts = (s) => `00:${String(Math.floor(s / 60)).padStart(2, '0')}:${String(s % 60).padStart(2, '0')}.000`;
  const lines = ['WEBVTT', ''];
  for (let s = 0; s < seconds; s += 4) lines.push(`${ts(s)} --> ${ts(Math.min(s + 4, seconds))}`, `[${lang}] ${title} - line ${s / 4 + 1}`, '');
  return lines.join('\n');
}
