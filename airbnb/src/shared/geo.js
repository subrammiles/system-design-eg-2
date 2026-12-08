// Geohash: interleave the bits of longitude and latitude, 5 bits per base-32 character. Nearby
// points share a prefix, so "everything in this cell" is a RANGE scan on a plain btree index:
// geohash >= 'u09t' AND geohash < 'u09t~'.
//
// A radius search covers the circle with the point's cell plus its 8 neighbours, at the finest
// precision whose cells are at least as large as the radius (so the 3x3 block always contains the
// circle), then filters by exact distance.
const B32 = '0123456789bcdefghjkmnpqrstuvwxyz';

export function encode(lat, lng, precision = 9) {
  const latR = [-90, 90];
  const lngR = [-180, 180];
  let hash = '';
  let bits = 0;
  let ch = 0;
  let even = true;
  while (hash.length < precision) {
    const r = even ? lngR : latR;
    const v = even ? lng : lat;
    const mid = (r[0] + r[1]) / 2;
    if (v >= mid) { ch = (ch << 1) | 1; r[0] = mid; } else { ch <<= 1; r[1] = mid; }
    even = !even;
    if (++bits === 5) { hash += B32[ch]; bits = 0; ch = 0; }
  }
  return hash;
}

export function bounds(hash) {
  const latR = [-90, 90];
  const lngR = [-180, 180];
  let even = true;
  for (const c of hash) {
    const v = B32.indexOf(c);
    for (let b = 4; b >= 0; b--) {
      const r = even ? lngR : latR;
      const mid = (r[0] + r[1]) / 2;
      if ((v >> b) & 1) r[0] = mid; else r[1] = mid;
      even = !even;
    }
  }
  return { minLat: latR[0], maxLat: latR[1], minLng: lngR[0], maxLng: lngR[1] };
}

const KM_PER_DEG = 111.32;
export function haversineKm(a, b) {
  const rad = (d) => (d * Math.PI) / 180;
  const dLat = rad(b.lat - a.lat);
  const dLng = rad(b.lng - a.lng);
  const h = Math.sin(dLat / 2) ** 2 + Math.cos(rad(a.lat)) * Math.cos(rad(b.lat)) * Math.sin(dLng / 2) ** 2;
  return 2 * 6371 * Math.asin(Math.sqrt(h));
}

/** The geohash cells (center + 8 neighbours) that together contain every point within radiusKm. */
export function cover(lat, lng, radiusKm) {
  for (let p = 8; p >= 1; p--) {
    const b = bounds(encode(lat, lng, p));
    const dLat = b.maxLat - b.minLat;
    const dLng = b.maxLng - b.minLng;
    const hKm = dLat * KM_PER_DEG;
    const wKm = dLng * KM_PER_DEG * Math.cos((Math.min(Math.abs(lat) + dLat, 89.9) * Math.PI) / 180);
    if (hKm < radiusKm || wKm < radiusKm) continue; // cells too small: the circle could reach 2 cells away
    const cells = new Set();
    for (const dy of [-1, 0, 1]) {
      for (const dx of [-1, 0, 1]) {
        const la = Math.max(-89.999999, Math.min(89.999999, lat + dy * dLat));
        let lo = lng + dx * dLng;
        if (lo >= 180) lo -= 360;
        if (lo < -180) lo += 360;
        cells.add(encode(la, lo, p));
      }
    }
    return { precision: p, cells: [...cells] };
  }
  return { precision: 0, cells: [''] }; // the whole planet
}
