// Stays, prices and refunds. Pure functions over plain dates ('YYYY-MM-DD').
//
// A stay is the half-open range [checkin, checkout): you pay for the NIGHTS, and the checkout day
// is free for the next guest's checkin. Dates are the listing's local calendar dates, never
// timestamps: "the night of March 3rd" doesn't change when the guest's phone is in another timezone.
export const SERVICE_FEE_PCT = 14;     // paid by the guest
export const HOST_FEE_PCT = 3;         // taken from the host's payout
export const WEEKLY_DISCOUNT_PCT = 10; // 7+ nights
export const MAX_NIGHTS = 28;

const DAY = 86400000;
const toMs = (d) => Date.parse(`${d}T00:00:00Z`);
export const addDays = (d, n) => new Date(toMs(d) + n * DAY).toISOString().slice(0, 10);
export const daysBetween = (a, b) => Math.round((toMs(b) - toMs(a)) / DAY);
export const today = () => new Date().toISOString().slice(0, 10);
export const isDate = (d) => typeof d === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(d) && !Number.isNaN(toMs(d));

export function nights(checkin, checkout) {
  return Array.from({ length: daysBetween(checkin, checkout) }, (_, i) => addDays(checkin, i));
}

/** Reasons a stay can't be booked at all (before looking at the calendar). */
export function validateStay(listing, checkin, checkout, guests, now = today()) {
  if (!isDate(checkin) || !isDate(checkout)) return 'checkin and checkout must be YYYY-MM-DD';
  const n = daysBetween(checkin, checkout);
  if (n < 1) return 'checkout must be after checkin';
  if (checkin < now) return 'checkin is in the past';
  if (n < listing.min_nights) return `minimum stay is ${listing.min_nights} nights`;
  if (n > MAX_NIGHTS) return `maximum stay is ${MAX_NIGHTS} nights`;
  if (!Number.isInteger(guests) || guests < 1 || guests > listing.max_guests) return `this place fits 1-${listing.max_guests} guests`;
  return null;
}

/**
 * The price of a stay, in cents. Friday and Saturday nights use the weekend price; a host's
 * per-night override wins over both. overrides: Map(night -> price).
 */
export function quote(listing, checkin, checkout, overrides = new Map()) {
  const perNight = nights(checkin, checkout).map((night) => {
    const dow = new Date(toMs(night)).getUTCDay();
    const price = overrides.get(night) ?? (dow === 5 || dow === 6 ? listing.weekend_price : listing.base_price);
    return { night, price };
  });
  const subtotal = perNight.reduce((s, x) => s + x.price, 0);
  const discount = perNight.length >= 7 ? Math.round((subtotal * WEEKLY_DISCOUNT_PCT) / 100) : 0;
  const cleaning = listing.cleaning_fee;
  const serviceFee = Math.round(((subtotal - discount + cleaning) * SERVICE_FEE_PCT) / 100);
  const hostGross = subtotal - discount + cleaning;
  return {
    nights: perNight.length, per_night: perNight, subtotal, discount, cleaning_fee: cleaning,
    service_fee: serviceFee, total: hostGross + serviceFee,
    host_payout: hostGross - Math.round((hostGross * HOST_FEE_PCT) / 100),
  };
}

// Cancellation policies: [days before checkin, % refunded] from most to least generous.
export const POLICIES = {
  flexible: [[1, 100]],
  moderate: [[5, 100], [0, 50]],
  strict: [[14, 100], [7, 50]],
};

/** How much a guest gets back for cancelling. A full refund includes the service fee; a partial one doesn't. */
export function refundFor(policy, { total, service_fee: fee, checkin }, now = today()) {
  const before = daysBetween(now, checkin);
  const rule = POLICIES[policy].find(([days]) => before >= days);
  const pct = rule ? rule[1] : 0;
  const refund = pct === 100 ? total : Math.round(((total - fee) * pct) / 100);
  return { pct, refund, days_before: before };
}
