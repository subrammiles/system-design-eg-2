import assert from 'node:assert/strict';
import { test } from 'node:test';
import { buildSeats, priceFor, rowLabel } from '../src/shared/layout.js';

test('rows are labelled A..Z then AA, AB ...', () => {
  assert.deepEqual([0, 1, 25, 26, 27].map(rowLabel), ['A', 'B', 'Z', 'AA', 'AB']);
});

test('seats are generated best-first: row by row from the stage, left to right', () => {
  const seats = buildSeats(3, 4);
  assert.equal(seats.length, 12);
  assert.deepEqual(seats.slice(0, 5).map((s) => s.seatId), ['A-01', 'A-02', 'A-03', 'A-04', 'B-01']);
  assert.deepEqual(seats.map((s) => s.position), [...seats.keys()]);
  assert.equal(new Set(seats.map((s) => s.seatId)).size, 12);
});

test('price tiers by distance from the stage', () => {
  assert.deepEqual([0, 1, 2, 5, 6, 9].map((r) => priceFor(r, 10)), [25000, 25000, 12000, 12000, 8000, 8000]);
});
