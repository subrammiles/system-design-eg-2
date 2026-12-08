# Stock trading app (Robinhood / Zerodha) + exchange

A runnable implementation of two related interview problems:
- **"design Robinhood / Zerodha"**: a broker app where customers place orders, see live prices and a portfolio;
- **"design a stock exchange / matching engine"**: where those orders meet and trade.

> Place a buy → the broker checks you can afford it → the exchange matches it against sellers →
> fills come back → your cash and shares update → prices stream to every phone

The hard parts get the most attention:
- **correct matching**: price-time priority, partial fills, never a crossed book;
- **no money or shares created or lost**, through retries, races and crashes of every component;
- **the exchange can crash (`kill -9`) and come back exactly where it was**.

| Requirement | Built here as |
|---|---|
| Matching | One **order book per symbol** (bids high→low, asks low→high, FIFO queue per price level). An incoming order trades at the **resting** order's price, best price first, then oldest first. Limit and IOC orders, partial fills. |
| Market orders | Sent as an **IOC limit at the edge of the price band** (a "collar"). It takes whatever the book offers within the band and never rests, so a market order on a thin book can't fill at an absurd price. |
| Exchange safety checks | **Price band**: orders more than 10% from the reference price are rejected (stops fat-finger trades). **Self-trade prevention**: an order that would trade with the same account's resting order is canceled (no wash trades). |
| Exchange crash recovery | A single **sequencer** gives every input a sequence number and writes it to a **journal** (Postgres) *before* matching. The engine is **pure and deterministic**, so replaying the journal rebuilds the identical books (3,000 entries in ~50 ms). Events published after the last "published" watermark are re-sent, and the broker drops the ones it already has. |
| Can I afford it? | The broker's **risk check and reservation** run in the same DB transaction as the order insert. A buy reserves `price × qty` of cash, a sell reserves the shares, and both are conditional UPDATEs (`cash - cash_held >= x`, `qty - qty_held >= n`). Concurrent orders can't spend the same dollars, and there's **no short selling**. CHECK constraints back it up. |
| Retried "Buy" taps | `UNIQUE (account, client_order_id)`: a retry returns the first order. |
| Broker crashes after saving, before sending | `sent_at` is set once the order is in the exchange's stream. A sweeper re-sends orders that were never sent, and the exchange ignores order ids it has already seen. |
| Fills update accounts | An **execution processor** applies each exchange event in one DB transaction, **idempotent** by `exec_id` (primary key) and conditional status updates. Buyer: cash −price×qty, the reservation at the *limit* price is released. Seller: shares −qty, cash +price×qty. |
| Live prices on phones | The exchange publishes quotes. Each broker process holds **one Redis subscription per symbol** and fans out to its SSE clients in memory, with **conflation**: at most one update per client per 100 ms, always the latest. A slow phone never queues stale prices. |
| Broker ↔ exchange transport | **Redis Streams** with consumer groups (AOF on): ordered, acknowledged, replayable after a crash. In production: the exchange's FIX/binary gateway in one direction, its drop copy in the other. |

## Architecture

```
 phone ──► broker API (:8390) ── Postgres: accounts (cash, cash_held), positions (qty, qty_held),
   ▲        │ risk check + reserve   orders (UNIQUE account+client_order_id), executions (PK exec_id)
   │        │ in ONE transaction
   │        ▼
   │     exch:in (Redis stream) ──► exchange (:8391)
   │                                 1. sequence + journal (Postgres, seq PK)
   │                                 2. Book.submit / cancel  (pure, deterministic, per symbol)
   │                                 3. publish events ──► exch:out (stream)
   │                                    publish quote  ──► md:{symbol} (pub/sub) + md:quote:{symbol}
   │                                 4. XACK
   │     fills worker ◄── exch:out:  accepted / trade / canceled / rejected -> accounts, positions, orders
   │                      + re-sends orders saved but never sent
   └── SSE /v1/stream/:symbol ◄── one subscription per symbol per broker process, conflated to 100 ms
```

| Component | Code |
|---|---|
| Matching engine (order book) | [src/exchange/book.js](src/exchange/book.js) |
| Exchange: sequencer, journal, recovery, publishing | [src/exchange/server.js](src/exchange/server.js) |
| Broker API: orders, risk checks, portfolio, SSE market data | [src/broker/server.js](src/broker/server.js) |
| Execution processor + re-sender | [src/broker/fills.js](src/broker/fills.js) |
| Symbols, price bands, market-order collars, holds | [src/shared/instruments.js](src/shared/instruments.js) |
| Stream consumer (pending first, then new) | [src/shared/clients.js](src/shared/clients.js) |
| Schema | [scripts/schema.sql](scripts/schema.sql) |

## Run it

```bash
docker compose up -d --build     # broker :8390, exchange :8391, postgres :5463, redis :6414
npm install && npm test          # matching engine: priority, IOC, bands, self-trade, cancel, determinism (2,000 random inputs)
npm run demo                     # every step asserts, ~40 s, re-runnable; kills the exchange twice
docker compose down -v
```

Symbols: AAPL (reference $190), TSLA ($250), INFY ($18), each with a ±10% price band.

### Demo output

```
▶ Accounts, and a market maker quoting AAPL around $190
  ✔ alice $10000.00 cash; bob $2000.00 + 30 AAPL; market maker posts 5 bids and 5 asks
  ✔ book: bids 5@$189.90 5@$189.80 5@$189.70 | asks 5@$190.10 5@$190.20 5@$190.30; quote bid $189.90 ask $190.10

▶ A limit buy that crosses the spread: fills at the resting prices, the rest waits on the book
  ✔ buy 12 @ $190.25 -> 5 @ $190.10 + 5 @ $190.20 (avg $190.15), 2 left resting: partially_filled
  ✔ alice: cash $8098.50, reserved $380.50 for the resting 2, buying power $7718.00, 10 AAPL

▶ Price-time priority: same price, first come first served
  ✔ at $190.30: market maker had 5 there first, bob 3 after -> buy 7 fills mm 5, then bob 2

▶ Market orders: an IOC limit at the edge of the price band (a "collar"), never resting
  ✔ market buy 4 -> sent as IOC limit $209.00 (reserves 4 x that), filled 1 @ $190.30 (bob) + 3 @ $190.40, avg $190.38; unused reservation released
  ✔ market sell 5 TSLA into an empty book -> nothing to trade with: canceled (ioc), shares released, nothing left resting

▶ Risk checks before anything reaches the exchange
  ✔ buy 100 AAPL ($19000.00) with $5624.40 buying power -> 422 insufficient_buying_power
  ✔ bob sells 50 AAPL, owns 27 -> 422 insufficient_shares (no short selling)
  ✔ bob offers 20 of his 27 shares, then 20 more -> 422: the first 20 are reserved by the open order
  ✔ 10 simultaneous buys of $5400.00 each -> exactly 1 accepted: buying power can't be spent twice

▶ Idempotent orders: a retried "place order" never places two
  ✔ same client_order_id sent 5 times at once -> 1 order (201, 200, 200, 200, 200)

▶ The exchange's own checks: price band and self-trade prevention
  ✔ buy @ $210.00, more than 10% above the $190.00 reference -> rejected by the exchange (price_band), cash released
  ✔ market maker's buy @ $190.50 would hit its own ask -> canceled (self_trade_prevented): no wash trades

▶ Cancel: releases the reservation; cancel after the fact is refused
  ✔ cancel bob's sell -> 202 (the exchange decides) -> canceled, 20 shares free again; cancel again -> 409 not_open

▶ The broker crashes after saving an order but before sending it
  ✔ order saved (pending_new), never sent -> the fills worker re-sent it -> filled 2 @ $190.40 after 3.4 s

▶ Live quotes over SSE, conflated: a slow phone gets the latest price, not a backlog
  ✔ 200 quote changes (100 asks posted, 100 trades) -> the phone received 13 updates; the last one is exact: last $19.00, no asks left

▶ Load: 20 traders, 3,000 random orders, and the exchange is killed (-9) halfway through
  ✔ 3,000 orders in 11.3 s (2865 passed risk checks, 135 refused: not enough cash or shares); exchange killed after 1,500 and restarted
  ✔ after the restart: every order reached the exchange and every execution came back (queues empty, 0 orders stuck)
  ✔ AAPL: book $187.28 x $188.13 (not crossed); exchange book = broker's open orders: 1188 shares bid, 2711 offered
  ✔ TSLA: book $248.03 x $248.75 (not crossed); exchange book = broker's open orders: 1326 shares bid, 1271 offered
  ✔ exchange trades (all time) = broker executions applied = 1972: no fill lost, none applied twice

▶ Crash replay: kill the exchange again; the journal rebuilds the identical book
  ✔ replayed 3088 journal entries -> all 3 books identical: every price level, share count and order count

▶ Close everything: money and shares were only ever moved, never created
  ✔ canceled 618 resting orders; total cash $3012000.00 = before; AAPL 20030, TSLA 20000, INFY 10000 shares = before
  ✔ nothing left reserved: cash_held = 0, shares held = 0

All checks passed.
```

## Design notes

- **Why the matching engine is single-threaded.** Matching is inherently sequential: whether order
  #1001 trades depends on exactly what #1000 did. Locks would make it slower *and* nondeterministic.
  Real exchanges (LMAX, Nasdaq, NSE) run one thread per symbol group, entirely in memory. That
  thread does millions of operations per second because it never waits on I/O. You scale by
  **partitioning symbols** across engines, never by splitting one book.
- **Why journal the input, not the output.** Because the engine is deterministic, the inputs *are*
  the state. Writing one row per input is cheaper than persisting the book, and replay gives you
  the exact queue order back: the second seller at $190.30 is still second after a crash. Real
  exchanges replicate the input journal to a hot standby that replays it live, which gives
  failover in milliseconds. Long journals get periodic snapshots so replay starts from the latest one.
- **Why the sequence number matters.** The sequencer is the single point that defines "what happened
  first". Every event carries it, every exec id derives from it (`E{seq}.{n}`), and the broker uses
  those ids to drop duplicates after a crash. `seq` is the journal's primary key, so two sequencers
  running by mistake can't both write sequence 5,001.
- **Why the broker reserves at order time.** The exchange doesn't know anyone's bank balance. If the
  broker only checked balances at fill time, two orders could both match and leave the account
  negative, and the trade can't be undone. Reserving `limit × qty` up front (more than the fill
  usually costs) and releasing the difference on fill is how buying power works in every broker app.
  Market orders reserve at the collar price, which is the reason they have a collar.
- **Why the fills consumer is single and ordered.** An order's events must be applied in exchange
  order: accepted, its trades, then its cancel. One consumer per partition preserves that. Partition
  by account (or symbol) to scale, and keep each partition ordered.
- **Market data is a different problem from orders.** Orders need exactly-once and ordering. Quotes need
  *freshness*: dropping intermediate prices is correct, as long as the latest one arrives. Hence
  pub/sub plus conflation for quotes, and acknowledged streams plus idempotency for orders. A real
  feed also sends sequence numbers so clients detect gaps and re-snapshot, which the demo's final-quote check stands in for.
- **T+1 settlement** (Zerodha, US brokers since 2024): a trade moves shares and cash between the broker's
  books immediately, and the clearing house settles with other brokers the next day. Here every account is at one broker,
  so settlement is internal.

## Bugs found while building it

1. **The re-send sweeper turned a backlog into a flood.** The first version re-sent every
   `pending_new` order older than 3 s, once a second. While the exchange was down, those orders
   were already queued in the stream, just not processed yet. Each second added another copy of
   every one of them: 3,000 orders grew into a 33,000-message backlog that never drained.
   The fix: record `sent_at` after the XADD succeeds and re-send only orders that were never sent.
   The exchange also skips journaling an order id it has already seen.
2. **The stream consumer never went back to new messages after a crash.** On start it re-reads its
   own pending messages (id `0`), then switches to new ones (`>`). The switch tested
   `cursor === '0'`, but after re-processing one pending message the cursor is that message's id,
   so it kept polling an empty pending list forever. It only showed up when the `kill -9` landed
   with messages in flight, which is exactly the case the code exists for. It now switches whenever
   the pending read comes back empty.

## Simplifications

- One exchange process for all symbols; a real one shards symbols across engines, each with a hot standby.
- The journal is Postgres (one INSERT per input, ~1,000 inputs/s here). Exchanges use a
  memory-mapped append-only file or a replicated log and batch the writes.
- Streams are never trimmed. With the journal as the source of truth, `exch:in` could be trimmed up to the last acknowledged id.
- No auctions (opening/closing), no stop orders, no circuit breakers, no fees, no corporate actions.
- One broker, and the customer is an `X-Account` header. Real brokers authenticate, run margin
  checks, and connect to many exchanges with smart order routing.
- `DEBUG_HOOKS=1` lets the demo simulate a broker crash between COMMIT and send; it is off by default.
