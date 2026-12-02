// Pure rules (unit-tested in test/rules.test.js).

// ------------------------------------------------------------------ warehouse allocation
export function haversineKm([lat1, lng1], [lat2, lng2]) {
  const r = (d) => (d * Math.PI) / 180;
  const a = Math.sin(r(lat2 - lat1) / 2) ** 2 + Math.cos(r(lat1)) * Math.cos(r(lat2)) * Math.sin(r(lng2 - lng1) / 2) ** 2;
  return 2 * 6371 * Math.asin(Math.sqrt(a));
}
/**
 * Decide which warehouse ships which item.
 *   1. one warehouse that has EVERYTHING (one parcel), nearest first
 *   2. otherwise each item from the nearest warehouse(s) that have it - an item may be split
 * stock: Map<warehouseId, Map<productId, available>>. Returns {allocations} or {missing: productId}.
 */
export function allocate(items, stock, warehouses, dest) {
  const byDistance = [...warehouses].sort((a, b) => haversineKm([a.lat, a.lng], dest) - haversineKm([b.lat, b.lng], dest));
  const avail = (w, p) => stock.get(w)?.get(p) ?? 0;
  const whole = byDistance.find((w) => items.every((i) => avail(w.id, i.product_id) >= i.qty));
  if (whole) return { allocations: items.map((i) => ({ product_id: i.product_id, warehouse_id: whole.id, qty: i.qty })) };
  const allocations = [];
  for (const i of items) {
    let need = i.qty;
    for (const w of byDistance) {
      const take = Math.min(need, avail(w.id, i.product_id));
      if (take > 0) { allocations.push({ product_id: i.product_id, warehouse_id: w.id, qty: take }); need -= take; }
      if (!need) break;
    }
    if (need) return { missing: i.product_id };
  }
  return { allocations };
}

// ------------------------------------------------------------------ order lifecycle
export const ORDER_FLOW = {
  PLACED: ['AWAITING_PAYMENT', 'CONFIRMED', 'REJECTED'], // CONFIRMED directly for cash on delivery
  AWAITING_PAYMENT: ['CONFIRMED', 'CANCELLED'],
  CONFIRMED: ['SHIPPED'],
  SHIPPED: ['DELIVERED'],
  REJECTED: [], CANCELLED: [], DELIVERED: [],
};
export const canMove = (from, to) => (ORDER_FLOW[from] ?? []).includes(to);

// ------------------------------------------------------------------ rate limiting
/** Token bucket: `burst` tokens, refilled at `perSec`; each request costs one. (The Redis version is the same math in Lua.) */
export function tokenBucket(state, now, { burst, perSec }) {
  const tokens = Math.min(burst, (state?.tokens ?? burst) + ((now - (state?.ts ?? now)) / 1000) * perSec);
  return tokens >= 1 ? { allowed: true, state: { tokens: tokens - 1, ts: now } } : { allowed: false, state: { tokens, ts: now }, retryAfterMs: Math.ceil(((1 - tokens) / perSec) * 1000) };
}

// ------------------------------------------------------------------ cart
export const MAX_QTY = 10;
/** Guest cart merged into the user's cart at sign-in: quantities add up (capped), nothing is lost. */
export function mergeCarts(user, guest) {
  const out = { ...user };
  for (const [p, g] of Object.entries(guest)) out[p] = { qty: Math.min(MAX_QTY, (out[p]?.qty ?? 0) + g.qty), added_price_cents: out[p]?.added_price_cents ?? g.added_price_cents };
  return out;
}
/** Cart view priced NOW (the cart keeps the price seen when added, to warn about changes). */
export function priceCart(lines, products) {
  const items = Object.entries(lines).map(([pid, l]) => {
    const p = products.get(pid);
    if (!p) return { product_id: pid, qty: l.qty, unavailable: true };
    const notice = p.price_cents > l.added_price_cents ? `price went up from ${l.added_price_cents / 100} to ${p.price_cents / 100}`
      : p.price_cents < l.added_price_cents ? `price dropped from ${l.added_price_cents / 100} to ${p.price_cents / 100}` : null;
    return { product_id: pid, name: p.name, qty: l.qty, price_cents: p.price_cents, line_cents: p.price_cents * l.qty, notice };
  });
  return { items, total_cents: items.reduce((s, i) => s + (i.line_cents ?? 0), 0) };
}

// ------------------------------------------------------------------ search
/** Elasticsearch query: text relevance x popularity x rating, with filters and facets. */
export function searchBody({ q = '', category, brand, minPrice, maxPrice, sort = 'relevance', from = 0, size = 10 }) {
  const filter = [];
  if (category) filter.push({ term: { category } });
  if (brand) filter.push({ term: { brand } });
  if (minPrice != null || maxPrice != null) filter.push({ range: { price_cents: { ...(minPrice != null && { gte: minPrice }), ...(maxPrice != null && { lte: maxPrice }) } } });
  const text = q ? { multi_match: { query: q, fields: ['name^3', 'brand^2', 'category^2', 'description'], fuzziness: 'AUTO', operator: 'and' } } : { match_all: {} };
  // boosts are multipliers >= 1: an unrated, never-sold product keeps its text score (a plain
  // field_value_factor on rating_avg would multiply it by sqrt(0) = 0)
  const query = {
    script_score: {
      query: { bool: { must: [text], filter } },
      script: { source: "_score * (1 + 0.3 * Math.log(1 + doc['sales'].value)) * (1 + 0.1 * doc['rating_avg'].value)" },
    },
  };
  const sorts = { price_asc: [{ price_cents: 'asc' }], price_desc: [{ price_cents: 'desc' }], rating: [{ rating_avg: 'desc' }], relevance: ['_score'] };
  return {
    from, size, query, sort: sorts[sort] ?? sorts.relevance,
    aggs: {
      brands: { terms: { field: 'brand', size: 10 } },
      price: { range: { field: 'price_cents', ranges: [{ key: 'under 2000', to: 200000 }, { key: '2000-10000', from: 200000, to: 1000000 }, { key: 'over 10000', from: 1000000 }] } },
    },
  };
}

// ------------------------------------------------------------------ recommendations
/** Every unordered pair of distinct products in one order: "bought together". */
export function pairs(productIds) {
  const u = [...new Set(productIds)];
  const out = [];
  for (let i = 0; i < u.length; i++) for (let j = i + 1; j < u.length; j++) out.push([u[i], u[j]]);
  return out;
}
