import assert from 'node:assert/strict';
import { test } from 'node:test';
import { bounds, cover, encode, haversineKm } from '../src/shared/geo.js';
import { addDays, nights, quote, refundFor, validateStay } from '../src/shared/pricing.js';

test('geohash: known value, and the point is inside its own cell', () => {
  assert.equal(encode(57.64911, 10.40744, 11), 'u4pruydqqvj');
  const b = bounds('u4pruydqqvj');
  assert.ok(b.minLat <= 57.64911 && 57.64911 <= b.maxLat && b.minLng <= 10.40744 && 10.40744 <= b.maxLng);
});

test('geohash cover: every point within the radius falls in one of the 9 cells (10,000 random cases)', () => {
  let rnd = 7;
  const rand = () => (rnd = (rnd * 1103515245 + 12345) % 2 ** 31) / 2 ** 31;
  for (let i = 0; i < 10000; i++) {
    const c = { lat: (rand() - 0.5) * 140, lng: (rand() - 0.5) * 358 };
    const r = 0.2 + rand() * 50;
    const { precision, cells } = cover(c.lat, c.lng, r);
    // a random point within r km
    const ang = rand() * 2 * Math.PI;
    const d = rand() * r * 0.999;
    const p = { lat: c.lat + (d * Math.cos(ang)) / 111.32, lng: c.lng + (d * Math.sin(ang)) / (111.32 * Math.cos((c.lat * Math.PI) / 180)) };
    if (Math.abs(p.lng) >= 180 || haversineKm(c, p) > r) continue;
    assert.ok(cells.includes(encode(p.lat, p.lng, precision)), `point ${JSON.stringify(p)} not covered for ${JSON.stringify(c)} r=${r}`);
  }
});

test('cover: bigger radius -> coarser cells', () => {
  assert.equal(cover(37.77, -122.42, 1).precision, 5);
  assert.equal(cover(37.77, -122.42, 10).precision, 4);
  assert.ok(cover(37.77, -122.42, 10).cells.length <= 9);
});

const loft = { base_price: 10000, weekend_price: 15000, cleaning_fee: 5000, min_nights: 2, max_guests: 4 };

test('a stay is the nights [checkin, checkout): checkout day is not a night', () => {
  assert.deepEqual(nights('2027-01-07', '2027-01-10'), ['2027-01-07', '2027-01-08', '2027-01-09']);
  assert.equal(addDays('2027-02-28', 1), '2027-03-01');
});

test('price: weekend nights, a host override, cleaning and service fees', () => {
  // Thu 7 Jan 2027, Fri, Sat -> 100 + 150 + 150, then Sat overridden to 200
  const q = quote(loft, '2027-01-07', '2027-01-10', new Map([['2027-01-09', 20000]]));
  assert.deepEqual(q.per_night.map((n) => n.price), [10000, 15000, 20000]);
  assert.equal(q.subtotal, 45000);
  assert.equal(q.service_fee, Math.round((45000 + 5000) * 0.14));
  assert.equal(q.total, 45000 + 5000 + 7000);
  assert.equal(q.host_payout, 50000 - 1500);
});

test('price: 7+ nights get the weekly discount', () => {
  const q = quote(loft, '2027-01-04', '2027-01-11');
  assert.equal(q.nights, 7);
  assert.equal(q.discount, Math.round(q.subtotal * 0.1));
});

test('stay validation', () => {
  assert.match(validateStay(loft, '2027-01-07', '2027-01-08', 2, '2027-01-01'), /minimum stay/);
  assert.match(validateStay(loft, '2027-01-07', '2027-01-07', 2, '2027-01-01'), /after checkin/);
  assert.match(validateStay(loft, '2027-01-07', '2027-01-10', 5, '2027-01-01'), /1-4 guests/);
  assert.match(validateStay(loft, '2026-12-30', '2027-01-02', 2, '2027-01-01'), /past/);
  assert.equal(validateStay(loft, '2027-01-07', '2027-01-10', 4, '2027-01-01'), null);
});

test('refunds by cancellation policy', () => {
  const r = { total: 57000, service_fee: 7000, checkin: '2027-01-31' };
  assert.deepEqual(refundFor('moderate', r, '2027-01-01'), { pct: 100, refund: 57000, days_before: 30 });
  assert.equal(refundFor('moderate', r, '2027-01-28').refund, 25000);   // < 5 days: 50% without the service fee
  assert.equal(refundFor('strict', r, '2027-01-21').refund, 25000);     // 10 days: 50%
  assert.equal(refundFor('strict', r, '2027-01-26').refund, 0);         // 5 days: nothing
  assert.equal(refundFor('flexible', r, '2027-01-31').refund, 0);       // the day of checkin
});
