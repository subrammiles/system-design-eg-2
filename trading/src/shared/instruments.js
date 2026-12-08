// Listed symbols and their reference prices (previous close), in cents.
// Both the exchange (price bands) and the broker (market-order collars, holds) use this list.
export const INSTRUMENTS = {
  AAPL: { name: 'Apple', ref: 19000 },
  TSLA: { name: 'Tesla', ref: 25000 },
  INFY: { name: 'Infosys', ref: 1800 },
};
export const BAND_PCT = 10;

export const band = (symbol) => {
  const { ref } = INSTRUMENTS[symbol];
  return { lo: Math.ceil(ref * (100 - BAND_PCT) / 100), hi: Math.floor(ref * (100 + BAND_PCT) / 100) };
};

/**
 * A "market" order is sent as an IOC limit at the edge of the price band (what brokers call a
 * collar): it fills at whatever the book offers, never beyond the band, and never rests.
 */
export const marketPrice = (symbol, side) => (side === 'buy' ? band(symbol).hi : band(symbol).lo);

/** What an order reserves until it is filled or canceled: cash for a buy, shares for a sell. */
export const holdFor = ({ side, price, qty }) => (side === 'buy' ? { cash: price * qty, shares: 0 } : { cash: 0, shares: qty });
