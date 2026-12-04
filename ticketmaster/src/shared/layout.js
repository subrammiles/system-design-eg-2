// Venue layout (pure). Rows A, B, C ... from the stage; seats numbered left to right.
export const rowLabel = (i) => (i < 26 ? String.fromCharCode(65 + i) : `${String.fromCharCode(65 + Math.floor(i / 26) - 1)}${String.fromCharCode(65 + (i % 26))}`);

/** Price tiers by distance from the stage: first 20% of rows premium, next 40% standard, rest economy. */
export function priceFor(rowIndex, rows) {
  const f = rowIndex / rows;
  return f < 0.2 ? 25000 : f < 0.6 ? 12000 : 8000;
}

export function buildSeats(rows, perRow) {
  const seats = [];
  for (let r = 0; r < rows; r++) {
    for (let n = 1; n <= perRow; n++) {
      seats.push({ seatId: `${rowLabel(r)}-${String(n).padStart(2, '0')}`, row: rowLabel(r), number: n, position: seats.length, priceCents: priceFor(r, rows) });
    }
  }
  return seats;
}
