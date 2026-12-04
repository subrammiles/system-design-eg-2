# Ticketmaster / BookMyShow

A runnable implementation of the "design a ticket booking system" problem:

> Browse an event → pick seats (or "best available") → hold them while paying → get tickets

The two hard parts get the most attention:
- **never sell a seat twice**, even when 500 people click it in the same millisecond;
- **survive the on-sale stampede**: 10× more fans than seats, all arriving at 10:00:00.

| Requirement | Built here as |
|---|---|
| Seat map | Static layout cached in each API instance + live state from one Redis hash per event (`''` / `H\|hold\|expiry` / `S`). Cached for 200 ms: the map is only a guide, the hold is the arbiter. |
| Reserve seats while the user pays | **Holds** in Redis, created by **one Lua script**: all seats or none, atomically, using Redis's own clock. A hold expires on its own after 5 s here (~10 min in production). Expiry is checked inside the script, so no cleanup job is needed. |
| "Best available" | Decided **inside the same script**: scan seats best-first and take the first run of N adjacent free seats in a row. Two fans can't both be offered the same pair and then fight over it. |
| Payment | A separate **simulated card processor**. A charge is idempotent on `hold + card fingerprint`: a double-clicked "Buy" charges once, and a different card after a decline is a new attempt. Starting payment **extends the hold** to the payment window, so a slow card can't lose the seats. |
| No double booking | **Postgres is the final arbiter**. `UPDATE seats SET status = 'sold' WHERE ... AND status = 'available'` must match every seat, and `UNIQUE (event_id, seat_id)` on tickets backs it up. If Redis was wrong, the purchase is **refunded** and Redis is repaired from the database. |
| Redis loses its data | Seat state is rebuilt from Postgres by an atomic *load-if-missing* script. Sold seats stay sold; in-flight holds are lost, and those fans pick again. |
| Fairness | One active hold per user (no hoarding in 10 tabs) and max tickets per user, with counters rebuilt from orders if Redis lost them. |
| On-sale stampede | **Virtual waiting room**. Fans who arrive *before* the sale get a **random** place (arriving at 9:59:59 with 1,000 bots gives no edge). Later arrivals queue first-come-first-served behind them. A gatekeeper admits a fixed **N per second**. Admitted fans get an **HMAC-signed access token** (event + user + expiry) that any API instance verifies without a lookup. |

## Architecture

```
                      ┌─────────── waiting room (hot events only) ───────────┐
 fans ──► LB ──► api-1 │ POST /queue  -> ZADD queue:{event}  (random score before on-sale)
              └► api-2 │ gatekeeper: ZPOPMIN 200/s -> admitted:{event}       │
                       │ GET /queue/me -> signed access token                  │
                       └───────────────────────────────────────────────────────┘
                 │  POST /holds  ──► Redis Lua: holdSeats (all-or-nothing, best-available, TTL)
                 │  POST /purchase ─► Lua: extendHold ─► paygw: charge (idempotent)
                 │                    ─► Postgres: UPDATE seats ... WHERE status='available'
                 │                                 + INSERT tickets (UNIQUE event, seat)
                 │                    ─► Lua: markSold          (or refund + release + repair)
                 ▼
     Redis: seats:{event} hash, seatorder:{event}, hold:{event}:{id}, userhold, bought, queue
     Postgres: events, seats (durable state), orders (UNIQUE hold_id), tickets (UNIQUE event, seat)
```

| Component | Code |
|---|---|
| Hold / extend / sell / release / rebuild scripts | [src/shared/holds.js](src/shared/holds.js) |
| API: seat map, waiting room, holds, purchase | [src/api/server.js](src/api/server.js) |
| Waiting-room gatekeeper | [src/gatekeeper/worker.js](src/gatekeeper/worker.js) |
| Access tokens (HMAC) | [src/shared/token.js](src/shared/token.js) |
| Simulated card processor | [src/paygw/server.js](src/paygw/server.js) |
| Schema | [scripts/schema.sql](scripts/schema.sql) |

## Run it

```bash
docker compose up -d --build     # api :8360 + :8361, paygw :8362, postgres :5456, redis :6407
npm install && npm test          # seat layout + pricing, access tokens (forged / expired / wrong user)
npm run demo                     # every step asserts, ~45 s, re-runnable (restarts Redis once)
docker compose down -v
```

Demo timings in `docker-compose.yml`: hold 5 s, payment window 15 s, admission 200 fans/s.
Test cards: `4242 4242 4242 4242` ok, `4000 0000 0000 0002` declined, `4000 0000 0000 0077` slow (3 s).

### Demo output

```

▶ An event with 400 seats; the seat map comes from Redis
  ✔ 400 seats (rows A-J x 40): $250 front rows, $80 at the back

▶ Hold -> pay -> confirm
  ✔ alice holds A-01, A-02 for $500 until 15:13:18 (via api-1)
  ✔ seat map (other API instance) shows them as held
  ✔ paid -> order 88a013a7, charge ch_735daafb331f4f; seats now sold

▶ Best available, and a double-clicked "Buy" charges once
  ✔ bob asks for any 2 seats -> A-03, A-04 (best adjacent pair, picked inside Redis)
  ✔ two simultaneous purchase requests -> 200 + 201, same order, 1 charge at the gateway

▶ 500 people click the same 2 seats at the same moment
  ✔ exactly 1 hold granted; 499 x 409 SEAT_TAKEN (one atomic Lua script per attempt, across 2 API instances)

▶ Holds expire on their own: abandoned seats go back on sale
  ✔ carol holds C-01, C-02 and walks away; dave can't take C-01
  ✔ 5 s later her hold expired (no cleanup job: expiry is checked inside the script) -> dave gets C-01
  ✔ carol comes back and tries to pay -> 409 HOLD_EXPIRED, and she is not charged

▶ Paying extends the hold: a slow payment can't lose the seats
  ✔ erin starts paying with 1 s left on the hold; the card takes 3 s
  ✔ at second 6 (hold would have expired) frank tries D-05 -> SEAT_TAKEN; erin's purchase completes -> 201

▶ Declined card: the hold survives, and another card works
  ✔ card ...0002 -> 402 CARD_DECLINED; same hold, card ...4242 -> 201 (new card = new idempotency key)

▶ Fairness limits: one active hold per user, at most 4 tickets per user
  ✔ second hold while holding -> 409 ALREADY_HOLDING (no hoarding seats in 10 tabs)
  ✔ bought 2, asks for 3 more -> 409 LIMIT_REACHED (max 4); 2 more -> 201

▶ Postgres is the final arbiter: even if Redis is wrong, a seat is sold once
  ✔ Redis "forgot" that A-01 is sold -> ivan gets a hold on it
  ✔ his purchase -> UPDATE ... WHERE status = 'available' matched 0 rows -> 409, charge ch_5abc0612e95d40 refunded
  ✔ A-01 still has exactly 1 ticket (alice's), and Redis was repaired from the database

▶ Redis restarts and loses everything: seat state is rebuilt from Postgres
  ✔ all 9 sold seats are still sold (holds were lost: those shoppers simply pick again)

▶ Flash sale: 800 fans, 400 seats, a waiting room in front
  ✔ 600 fans join before the sale opens; their places are a lottery (join order vs place: r = -0.00)
  ✔ before the sale opens, holding seats -> 403 SALE_NOT_OPEN
  ✔ sale open, but skipping the queue -> 403: "missing access token: join the waiting room first" / forged token: "invalid access token"
  ✔ gatekeeper admitted 800 fans at ~200/s: first after 28 ms, last after 4.2 s
  ✔ the 200 who came after the sale opened queued behind all 600 early fans (admitted on average 1.5 s vs 3.5 s)
  ✔ 200 fans bought 2 seats each; 600 got SOLD_OUT. No other errors: {"bought":200,"SOLD_OUT":600}
  ✔ Postgres: 400 tickets for 400 distinct seats. Sold out, nothing double-booked, nothing left unsold

All checks passed.
```

## Design notes

- **Why holds live in Redis and sales in Postgres.** A hold is short-lived and extremely hot:
  thousands per second on one event at on-sale time, most of them failing. A database row lock per
  attempt would make Postgres the bottleneck exactly when it matters. A sale is rare by comparison
  (each seat is sold once) and must be durable, so it goes to Postgres. Redis decides *who gets to try*
  to buy and Postgres decides *who bought*. If Redis is wrong, the price is a refund, never a double booking.
- **Why one script per operation.** "Check the seats are free, then mark them held" as two commands
  is a race: two fans both see "free". Inside one Lua script, Redis runs nothing else in between. All 4
  seats of a group are held, or none. The script uses Redis `TIME`, so API servers with skewed
  clocks still agree on when a hold expires.
- **Why the hold is extended when payment starts.** Without it, a hold with 1 s left plus a card that
  takes 3 s means the seats get resold while the fan is being charged. The demo shows exactly that case.
- **Why the purchase must survive retries.** "Buy" gets double-clicked, mobile clients retry on
  timeouts, load balancers retry on 502s. `orders.hold_id` is UNIQUE and the payment uses an
  idempotency key, so every retry converges on one order and one charge.
- **Why a waiting room instead of autoscaling.** The bottleneck isn't the web tier, it's one event's
  seats: every hold contends for the same hash. Letting 200 fans/s in keeps the booking path fast
  and the experience honest ("you are #4,312, about 22 s"). Fans waiting cost almost nothing: a
  sorted-set entry and a cheap poll.
- **Why a lottery before the sale opens.** Strict first-come-first-served rewards whoever refreshes
  fastest, which means bots. Randomizing everyone present at on-sale time removes the incentive to
  hammer the site at 9:59:59.
- **Sharding.** Every key of an event shares the `{event}` hash tag, so in Redis Cluster an event's
  keys live in one slot and the scripts keep working. Different events spread across shards.

## Bugs found while building it

1. **A declined card would have locked the hold out of paying.** The first idempotency key for
   the charge was the hold id alone. After a decline, retrying with a *different* card replayed the
   cached decline. The key is now `hold + card fingerprint`: the same card is idempotent and a new card is a new attempt.
2. **The demo's "forged token" check passed for the wrong reason.** It ran before the sale opened, so
   the 403 was `SALE_NOT_OPEN` and the token was never checked. It now runs after the sale opens and
   asserts the exact reason (`invalid access token`).

## Simplifications

- The user is an `X-User` header (no authentication), and the payment gateway is simulated (in-memory).
- **Charge without order:** if the API crashes after charging and before committing, the fan is
  charged with no tickets until a reconciliation job (not implemented) matches gateway charges to
  orders and refunds the orphans. Production systems run that job, or authorize first and capture after the commit.
- General-admission (standing) tickets would be a counter, not a seat map: `DECRBY` in a script with a floor at 0.
- The gatekeeper admits at a fixed rate. Real waiting rooms adapt the rate to the booking system's
  health (latency, error rate) and expire admitted fans who never show up.
