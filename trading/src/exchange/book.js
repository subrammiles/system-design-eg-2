// The matching engine for one symbol: a limit order book with price-time priority.
//
//   bids: price levels sorted high -> low      asks: price levels sorted low -> high
//   each level: a FIFO queue of resting orders (first in, first filled)
//
// It is deliberately PURE and DETERMINISTIC: no clock, no randomness, no I/O. The same inputs in the
// same order always produce the same book and the same events. That is what makes crash recovery
// simple: replay the journal of inputs and you are exactly where you were.
//
// Prices are integers in cents, quantities in whole shares.
//
// Events produced (in order):
//   accepted        { order_id }
//   rejected        { order_id, reason }                 price_band | invalid
//   trade           { exec_id, price, qty, buy_order, sell_order, buy_account, sell_account, aggressor }
//   canceled        { order_id, remaining, reason }      user | ioc | self_trade_prevented
//   cancel_rejected { order_id, reason }                 not_open

export class Book {
  constructor(symbol, refPrice, { bandPct = 10 } = {}) {
    this.symbol = symbol;
    this.ref = refPrice;                       // reference price (previous close)
    this.lo = Math.ceil(refPrice * (100 - bandPct) / 100);
    this.hi = Math.floor(refPrice * (100 + bandPct) / 100);
    this.bids = [];                            // [{ price, orders: [order] }], best (highest) first
    this.asks = [];                            // best (lowest) first
    this.index = new Map();                    // order_id -> resting order
    this.seen = new Set();                     // every order id ever submitted (duplicate sends are ignored)
    this.last = null;                          // { price, qty } of the last trade
    this.trades = 0;
  }

  /** o: { order_id, account, side: 'buy'|'sell', price, qty, tif: 'day'|'ioc' }; ctx.seq names the input. */
  submit(o, { seq }) {
    if (this.seen.has(o.order_id)) return [];  // re-sent by the broker after a crash: already handled
    this.seen.add(o.order_id);
    const ev = [];
    const bad = !['buy', 'sell'].includes(o.side) || !Number.isSafeInteger(o.price) || !Number.isSafeInteger(o.qty) || o.qty < 1 || !['day', 'ioc'].includes(o.tif);
    if (bad) return [{ type: 'rejected', order_id: o.order_id, reason: 'invalid' }];
    if (o.price < this.lo || o.price > this.hi) return [{ type: 'rejected', order_id: o.order_id, reason: 'price_band' }];
    ev.push({ type: 'accepted', order_id: o.order_id });

    const buy = o.side === 'buy';
    const opposite = buy ? this.asks : this.bids;
    let remaining = o.qty;
    let n = 0;
    while (remaining > 0 && opposite.length) {
      const level = opposite[0];
      if (buy ? level.price > o.price : level.price < o.price) break; // no longer crosses
      const maker = level.orders[0];
      if (maker.account === o.account) {
        // Self-trade prevention ("cancel newest"): an account trading with itself is wash trading.
        ev.push({ type: 'canceled', order_id: o.order_id, remaining, reason: 'self_trade_prevented' });
        return ev;
      }
      const qty = Math.min(remaining, maker.remaining);
      remaining -= qty;
      maker.remaining -= qty;
      this.trades++;
      this.last = { price: level.price, qty };
      ev.push({
        type: 'trade', exec_id: `E${seq}.${++n}`, price: level.price, qty, // the RESTING order's price
        buy_order: buy ? o.order_id : maker.order_id, sell_order: buy ? maker.order_id : o.order_id,
        buy_account: buy ? o.account : maker.account, sell_account: buy ? maker.account : o.account,
        aggressor: o.side,
      });
      if (maker.remaining === 0) {
        level.orders.shift();
        this.index.delete(maker.order_id);
        if (!level.orders.length) opposite.shift();
      }
    }
    if (remaining > 0) {
      if (o.tif === 'ioc') ev.push({ type: 'canceled', order_id: o.order_id, remaining, reason: 'ioc' });
      else this.rest({ ...o, remaining });
    }
    return ev;
  }

  cancel(orderId, account) {
    const o = this.index.get(orderId);
    if (!o || o.account !== account) return [{ type: 'cancel_rejected', order_id: orderId, reason: 'not_open' }];
    const side = o.side === 'buy' ? this.bids : this.asks;
    const i = side.findIndex((l) => l.price === o.price);
    side[i].orders = side[i].orders.filter((x) => x !== o);
    if (!side[i].orders.length) side.splice(i, 1);
    this.index.delete(orderId);
    return [{ type: 'canceled', order_id: orderId, remaining: o.remaining, reason: 'user' }];
  }

  rest(o) {
    const side = o.side === 'buy' ? this.bids : this.asks;
    const better = o.side === 'buy' ? (a, b) => a > b : (a, b) => a < b;
    // Binary search for the level (or where it goes).
    let lo = 0;
    let hi = side.length;
    while (lo < hi) {
      const mid = (lo + hi) >> 1;
      if (better(side[mid].price, o.price)) lo = mid + 1; else hi = mid;
    }
    if (side[lo]?.price === o.price) side[lo].orders.push(o);
    else side.splice(lo, 0, { price: o.price, orders: [o] });
    this.index.set(o.order_id, o);
  }

  quote() {
    return { symbol: this.symbol, bid: this.bids[0]?.price ?? null, ask: this.asks[0]?.price ?? null, last: this.last?.price ?? null };
  }

  /** Aggregated depth: [[price, totalQty, orderCount], ...] per side. */
  snapshot(depth = Infinity) {
    const agg = (side) => side.slice(0, depth).map((l) => [l.price, l.orders.reduce((s, o) => s + o.remaining, 0), l.orders.length]);
    return { symbol: this.symbol, bids: agg(this.bids), asks: agg(this.asks), last: this.last, trades: this.trades };
  }
}
