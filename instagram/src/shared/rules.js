// Pure rules (unit-tested in test/rules.test.js).

// ------------------------------------------------------------------ BlurHash (progressive loading)
// A ~30-character string encoding a blurred version of the image (DCT components, base83). Shipped
// inside the feed response, so the app paints a placeholder instantly while the CDN delivers pixels.
const B83 = '0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz#$%*+,-.:;=?@[]^_{|}~';
const enc83 = (v, len) => { let s = ''; for (let i = 1; i <= len; i++) s += B83[Math.floor(v / 83 ** (len - i)) % 83]; return s; };
const dec83 = (s) => [...s].reduce((v, c) => v * 83 + B83.indexOf(c), 0);
const toLinear = (v) => { const x = v / 255; return x <= 0.04045 ? x / 12.92 : ((x + 0.055) / 1.055) ** 2.4; };
const toSrgb = (v) => { const x = Math.max(0, Math.min(1, v)); return x <= 0.0031308 ? Math.trunc(x * 12.92 * 255 + 0.5) : Math.trunc((1.055 * x ** (1 / 2.4) - 0.055) * 255 + 0.5); };
const signPow = (v, e) => Math.sign(v) * Math.abs(v) ** e;

/** pixels: RGB bytes (w*h*3) */
export function blurhashEncode(pixels, w, h, cx = 4, cy = 3) {
  const factors = [];
  for (let j = 0; j < cy; j++) {
    for (let i = 0; i < cx; i++) {
      const norm = i === 0 && j === 0 ? 1 : 2;
      let r = 0; let g = 0; let b = 0;
      for (let y = 0; y < h; y++) {
        for (let x = 0; x < w; x++) {
          const basis = norm * Math.cos((Math.PI * i * x) / w) * Math.cos((Math.PI * j * y) / h);
          const p = (y * w + x) * 3;
          r += basis * toLinear(pixels[p]); g += basis * toLinear(pixels[p + 1]); b += basis * toLinear(pixels[p + 2]);
        }
      }
      const s = 1 / (w * h);
      factors.push([r * s, g * s, b * s]);
    }
  }
  const [dc, ...ac] = factors;
  let hash = enc83((cx - 1) + (cy - 1) * 9, 1);
  let maxVal = 1;
  if (ac.length) {
    const actualMax = Math.max(...ac.flat()); // as the reference implementation does (max value, not max |value|)
    const q = Math.max(0, Math.min(82, Math.floor(actualMax * 166 - 0.5)));
    maxVal = (q + 1) / 166;
    hash += enc83(q, 1);
  } else hash += enc83(0, 1);
  hash += enc83((toSrgb(dc[0]) << 16) + (toSrgb(dc[1]) << 8) + toSrgb(dc[2]), 4);
  for (const f of ac) {
    const q = (v) => Math.max(0, Math.min(18, Math.floor(signPow(v / maxVal, 0.5) * 9 + 9.5)));
    hash += enc83(q(f[0]) * 19 * 19 + q(f[1]) * 19 + q(f[2]), 2);
  }
  return hash;
}
/** The average colour a BlurHash encodes (its DC term) - what a placeholder shows at a glance. */
export function blurhashAverage(hash) {
  const v = dec83(hash.slice(2, 6));
  return [v >> 16, (v >> 8) & 255, v & 255];
}

// ------------------------------------------------------------------ interest graph
/** Instagram "mutuals": accounts I follow that ALSO follow the target. */
export const mutuals = (iFollow, followersOfTarget) => { const s = new Set(followersOfTarget); return iFollow.filter((x) => s.has(x)); };

// ------------------------------------------------------------------ feed ranking + viewport
/** P(engage) stand-in: engagement + relationship + content type + recency (all 0..1). */
export function feedScore({ likes = 0, comments = 0, affinity = 0, ageMs, kind = 'PHOTO' }) {
  const engagement = Math.min(1, Math.log10(1 + likes + 3 * comments) / 3);
  const relationship = Math.min(1, Math.log10(1 + affinity) / 1.5);
  const type = kind === 'REEL' ? 1 : 0.7;
  const recency = 0.5 ** (ageMs / (12 * 3600_000));
  return Number((0.35 * engagement + 0.3 * relationship + 0.1 * type + 0.25 * recency).toFixed(5));
}
/** What the client should load for each position: visible ones fully, the next few prefetched, the rest only a placeholder. */
export function viewportHints(n, { fullLoad, prefetch }) {
  return Array.from({ length: n }, (_, i) => (i < fullLoad ? 'full' : i < fullLoad + prefetch ? 'prefetch' : 'placeholder'));
}

// ------------------------------------------------------------------ stories
/** Story tray: close friends first, then by how much you interact with them, then most recent. */
export function storyTray(authors, { closeFriends = new Set(), affinity = {}, latest = {} }) {
  return [...authors].sort((a, b) => (closeFriends.has(b) - closeFriends.has(a)) || ((affinity[b] ?? 0) - (affinity[a] ?? 0)) || ((latest[b] ?? 0) - (latest[a] ?? 0)));
}

// ------------------------------------------------------------------ matrix factorization (Explore / suggestions)
/**
 * Implicit-feedback matrix factorization by SGD: users x accounts, 1 = follows/likes, sampled 0s as
 * negatives, plus a per-account bias that soaks up sheer popularity (otherwise the most-liked account
 * is "recommended" to everyone). Accounts followed by similar people end up with similar vectors.
 * Runs OFFLINE (the batch job); serving only reads the precomputed result.
 */
export function trainMF(interactions, { dims = 8, epochs = 300, lr = 0.05, reg = 0.01, negatives = 3, seed = 7 } = {}) {
  let s = seed;
  const rand = () => (s = (s * 16807) % 2147483647) / 2147483647;
  const users = [...new Set(interactions.map(([u]) => u))];
  const items = [...new Set(interactions.map(([, i]) => i))];
  const vec = () => Array.from({ length: dims }, () => (rand() - 0.5) * 0.1);
  const U = new Map(users.map((u) => [u, vec()]));
  const V = new Map(items.map((i) => [i, vec()]));
  const bias = new Map(items.map((i) => [i, 0]));
  const pos = new Set(interactions.map(([u, i]) => `${u}|${i}`));
  const dot = (a, b) => a.reduce((x, y, k) => x + y * b[k], 0);
  const sgd = (u, i, target) => {
    const pu = U.get(u); const qi = V.get(i);
    const err = target - 1 / (1 + Math.exp(-(dot(pu, qi) + bias.get(i))));
    bias.set(i, bias.get(i) + lr * (err - reg * bias.get(i)));
    for (let k = 0; k < dims; k++) { const a = pu[k]; pu[k] += lr * (err * qi[k] - reg * a); qi[k] += lr * (err * a - reg * qi[k]); }
  };
  for (let e = 0; e < epochs; e++) {
    for (const [u, i] of interactions) {
      sgd(u, i, 1);
      for (let n = 0; n < negatives; n++) { const j = items[Math.floor(rand() * items.length)]; if (!pos.has(`${u}|${j}`)) sgd(u, j, 0); }
    }
  }
  return { U, V, bias, dot };
}
const cosine = (a, b, dot) => dot(a, b) / (Math.hypot(...a) * Math.hypot(...b) || 1);
/**
 * "Accounts like the ones you follow": rank every account by its summed cosine similarity to the
 * accounts the user already follows (item-item on the learned vectors). A user with only 2 follows has
 * a barely-trained user vector (cold start), but the accounts they follow are well trained - so this is
 * far more stable than user.dot(item). Falls back to the user vector when they follow nobody yet.
 */
export function recommend(model, user, following, k = 10) {
  const seeds = [...following].filter((f) => model.V.has(f));
  const pu = model.U.get(user);
  if (!seeds.length && !pu) return [];
  const score = (q) => (seeds.length ? seeds.reduce((x, f) => x + cosine(q, model.V.get(f), model.dot), 0) : cosine(pu, q, model.dot));
  return [...model.V].filter(([i]) => !following.has(i) && i !== user).map(([i, q]) => [i, score(q)]).sort((a, b) => b[1] - a[1]).slice(0, k).map(([i]) => i);
}
