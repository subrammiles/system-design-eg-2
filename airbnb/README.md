# Airbnb

A runnable implementation of the "design Airbnb / a hotel booking system" problem:

> Search a map for places free on your dates → see the total price → reserve → pay → stay → review

The hard parts get the most attention:
- **never double-book a night**, even when 100 guests click "Reserve" on one cabin at the same moment;
- **search by location AND dates**: "within 3 km, free Jan 21–23, fits 2" over thousands of listings;
- **money correctness around a booking**: holds that expire, hosts who never answer, declined cards,
  crashed checkouts, cancellations. No guest's money is held or taken without a reservation to show for it.

| Requirement | Built here as |
|---|---|
| Calendar | **One table of date ranges.** A reservation (or a host block) is a `daterange` `[checkin, checkout)`. Nights are paid for, and the checkout day is free for the next guest's checkin. |
| No double booking | A Postgres **exclusion constraint**: `EXCLUDE USING gist (listing_id WITH =, stay WITH &&) WHERE (status is active)`. The database refuses the second overlapping range, whatever the timing. Each booking also takes its **listing's row lock**, so losers get a clean 409 instead of deadlocks. |
| Geo search | Each listing stores a **geohash**. A radius search covers the circle with the point's cell and its 8 neighbours (at the finest precision whose cells are at least as large as the radius). That becomes 9 **range scans** on a btree index, then an exact distance filter. |
| "Free on my dates" | `NOT EXISTS` an active reservation overlapping `daterange(checkin, checkout)`, using the same index as the constraint. Expired holds don't count. |
| Price of a stay | Weekday / weekend / per-night host overrides, weekly discount, cleaning fee, guest service fee (14%), host fee (3%). All in cents, computed per stay and shown in search results. |
| Price changes during checkout | The guest sends the total they saw. If the server's total differs, the response is **409 price_changed** with the new quote, and the guest is never charged a surprise. |
| Checkout in progress | A **hold**: the reservation is inserted as `held` with a deadline (10 min in production, 3 s here). The card is **authorized** (reserved, not charged) and **captured** only after the hold is confirmed. |
| Instant book vs request to book | Instant: confirm + capture right away. Request: status `requested`, the card stays authorized, and the host must accept before a deadline (24 h; 4 s here). Accept captures; decline or silence voids. |
| Double-clicked "Reserve" | `UNIQUE (guest, Idempotency-Key)`: a retry returns the first reservation. |
| Crashes and abandonment | A worker expires overdue holds and requests, and **voids any authorization** still attached to a dead reservation. It voids by reservation id, so this works even if the API died before recording the authorization. |
| Cancellation | Flexible / moderate / strict policies decide the refund from the days left before checkin. A full refund includes the service fee; a partial one doesn't. The dates are freed first, then the refund is sent. |
| Search load | Results are **cached** in Redis for 30 s. A cached result may show a place booked a second ago. Booking re-checks the calendar, so the worst case is a 409, never a double booking. |
| Reviews | **Double-blind**: each side's review stays hidden until both have written one or the window closes, so neither can retaliate. |

## Architecture

```
 guest / host ──► api (:8410) ─── search ──► Redis cache (30 s) ──miss──► Postgres
                    │                          listings: geohash btree (9 range scans) + NOT EXISTS overlapping reservation
                    │
                    │ reserve: price check -> [listing row lock] -> INSERT 'held' (exclusion constraint)
                    │          -> authorize card -> confirm [lock] -> capture      (instant book)
                    │                            -> 'requested' [lock] -> host accept: capture / decline: void
                    ▼
                  paygw (:8411)  simulated processor: authorize / capture / void / refund, keyed by reservation id
                    ▲
                  worker: expire overdue holds + requests -> void their authorizations; reveal reviews when the window closes
```

| Component | Code |
|---|---|
| API: search, quotes, calendar, booking, accept/decline, cancel, reviews | [src/api/server.js](src/api/server.js) |
| Geohash encode, bounds, radius cover | [src/shared/geo.js](src/shared/geo.js) |
| Nights, prices, fees, validation, refunds | [src/shared/pricing.js](src/shared/pricing.js) |
| Expiry, void and review-reveal worker | [src/worker/worker.js](src/worker/worker.js) |
| Simulated card processor | [src/paygw/server.js](src/paygw/server.js) |
| Schema (exclusion constraint) | [scripts/schema.sql](scripts/schema.sql) |

## Run it

```bash
docker compose up -d --build     # api :8410, paygw :8411, postgres :5465, redis :6416
npm install && npm test          # geohash (10,000 random coverage cases), nights, prices, refunds
npm run demo                     # every step asserts, ~15 s, re-runnable
docker compose down -v
```

Demo timings in `docker-compose.yml`: hold 3 s, host answer window 4 s, review window 3 s.
Test cards: `4242 4242 4242 4242` ok, `4000 0000 0000 0002` declined.

### Demo output

```
▶ 3,000 listings in San Francisco, Goa and Paris
  ✔ 3,000 random listings + 5 named ones created in 256 ms; each stores lat/lng and a geohash

▶ Search: within 3 km of downtown SF, 2 guests, 2 nights
  ✔ geohash precision 5: 9 cells -> 145 candidates of 3005 listings -> 27 within 3 km and free (12 ms)
  ✔ same set as a brute-force scan of all 3005 listings; sorted by total price for the stay, cheapest $167.83
  ✔ same search again -> served from the cache (30 s TTL)

▶ Price of a stay: weekend nights, cleaning fee, service fee
  ✔ Mission loft, Thu 2027-01-21 -> Sun 2027-01-24: $200.00 + $300.00 + $300.00 + cleaning $60.00 + service $120.40 = $980.40 (host gets $834.20)
  ✔ 7 nights: $1600.00 less the weekly discount $160.00

▶ Instant book, and the calendar as a set of date ranges
  ✔ alice: 2027-01-21 -> 2027-01-24 confirmed, $980.40 charged (authorized, then captured once the dates were ours)
  ✔ bob checks in 2027-01-24, the day alice checks out -> booked: a stay is [checkin, checkout), the checkout day is free
  ✔ carol wants 2027-01-23 -> 2027-01-25: one night overlaps alice and one bob -> 409 dates_unavailable
  ✔ calendar 2027-01-21..2027-01-26: bbbbba (b = booked, a = available)
  ✔ search hides the loft for those nights and shows it for other dates

▶ The price changed while the guest was looking: never charge more than was shown
  ✔ dave saw $980.40; the host raised Friday to $450 -> 409 price_changed with the new total $1151.40; dave accepts it -> booked

▶ Double-clicked "Reserve": one reservation, one payment
  ✔ 5 simultaneous requests with one Idempotency-Key -> 201, 200, 200, 200, 200: 1 reservation, 1 authorization

▶ Declined card: the dates are released at once
  ✔ frank's card declined -> 402; gina books the same nights right after -> 201

▶ The API crashes after authorizing the card: the hold expires and the money is released
  ✔ hank's checkout died with $638.40 authorized on his card and the nights held -> ivy got 409
  ✔ 3.1 s later the hold expired: ivy booked (confirmed), and the worker voided hank's authorization

▶ Contention: 100 guests grab random 1-4 night stays at one cabin, all at once
  ✔ 10 bookings won, 90 got 409; no two winners share a night (20 of 23 nights sold)
  ✔ 50 guests, the exact same 2 nights at one studio -> exactly 1 booking (the exclusion constraint decides)

▶ Request to book: the host has a deadline; the card is authorized, charged only on "accept"
  ✔ jack requests the villa -> requested ($558.60 authorized, not charged) -> host accepts -> confirmed, captured
  ✔ kim requests -> host declines -> authorization voided, kim is never charged
  ✔ leo requests -> the host doesn't answer in time -> expired, voided; accepting now -> 409 not_pending; mia can request the same nights

▶ Cancellation policies
  ✔ alice cancels the moderate-policy loft 44 days ahead -> full refund $980.40; carol books those nights
  ✔ dave cancels a strict-policy flat 10 days ahead -> 50% of the nights and cleaning ($280.00 of $638.40); the service fee isn't refunded

▶ Search results are cached; the booking is the arbiter
  ✔ nina books "Paris place 557"; oscar's search (cached) still lists it -> his booking gets 409, not a double booking
  ✔ a fresh (uncached) search no longer lists it: the cache is allowed to be stale, the calendar is not

▶ Double-blind reviews
  ✔ bob's stay ends; bob reviews 5★ -> hidden: the host can't see it before writing their own
  ✔ the host reviews bob -> both reviews are revealed at once (neither could retaliate)
  ✔ gina reviews 3★, the host never does -> revealed when the window closes; the loft is now 4★ (2 reviews)

▶ Invariants
  ✔ no two active reservations of any listing share a night (checked across the whole table)
  ✔ captured $9876.96 and refunded $1260.40 at the processor = our records exactly
  ✔ open card authorizations = 1 = requests still waiting for a host; nothing abandoned holds a guest's money

All checks passed.
```

## Design notes

- **Ranges vs a row per night.** The other classic design stores one row per listing per night
  (`UNIQUE (listing_id, night)`) and books by inserting N rows. It's simple and works on any
  database, but it writes N rows per stay and needs care to insert them all-or-nothing. A range plus an exclusion
  constraint is one row and one rule, and "is it free?" is one overlap test. Hotels, which sell
  *counts* of identical rooms per night, use the per-night model with a counter instead
  (`UPDATE inventory SET booked = booked + 1 WHERE ... AND booked < total`).
- **Why the database, not a lock service, decides.** Every app server, retry and race ends at
  one INSERT, and the constraint either accepts it or doesn't. Distributed locks (Redis, ZooKeeper)
  can expire under a paused process; a constraint can't. The listing row lock serves performance and
  error quality (no deadlocks, clean 409s). Correctness comes from the constraint.
- **Why authorize-then-capture.** An authorization reserves money without taking it. If anything
  goes wrong before the booking is certain (hold expired, host declined, API crashed), a void
  releases it with no refund cycle and no fees. Capture happens only once the dates are confirmed as
  the guest's. Request-to-book depends on this: the host's "yes" is what turns the reservation into a charge.
- **Search is eventually consistent; booking is not.** Search is read 1000× more than bookings
  happen, so it's cached (and at Airbnb scale, served from a search index updated from a change
  stream). Staleness costs a 409 and a "those dates were just booked" message. Making search
  strongly consistent would cost far more than that.
- **Geohash in an interview.** Cells near a boundary can be far apart in the string order, which is
  why the search always takes the 8 neighbours. Alternatives worth naming: a quadtree (adapts to
  density: Manhattan vs the desert), S2 / H3 cells, or PostGIS with a GiST index on points. All of
  them follow the same pattern: a coarse index lookup, then an exact distance filter.
- **Dates are local calendar dates.** "The night of Jan 21" belongs to the listing's timezone.
  Stored as `date`/`daterange` (never timestamps), it can't shift when a guest books from another
  timezone or around a DST change.
- **Scaling.** Reservations shard by `listing_id`: the constraint, the lock and the overlap check
  are all per listing. Search becomes a separate service over a geo-sharded index, fed
  by listing and calendar change events.

## Bugs found while building it

1. **Concurrent bookings deadlocked inside the exclusion constraint.** Two INSERTs of overlapping
   ranges each wait for the other's uncommitted row. Postgres breaks the cycle by aborting one, so 100
   guests on one cabin produced 500s, and once *nobody* got the studio. Retrying on deadlock
   helped but didn't stop it under heavy contention. Bookings now take the listing's row lock first.
2. **…and so did the winner confirming its own hold.** After the lock fix, the log still showed
   deadlocks between a loser's INSERT and the winner's `UPDATE ... SET status = 'confirmed'`.
   Updating a row covered by an exclusion constraint writes a new row version, and **the constraint is
   checked again**. That UPDATE didn't take the lock. Now every write that leaves a reservation
   occupying its dates (confirm, capture bookkeeping, request, accept, complete) goes through the same lock.
3. **The geohash range scan depended on collation.** `geohash >= 'u09t' AND geohash < 'u09t~'`
   means "starts with u09t" only in byte order. The column is now `COLLATE "C"`.
4. **The demo's correctness checks read the previous run's cache.** Identical searches within
   30 s returned results from before this run's listings existed. That's the staleness the design
   allows, so the checks now ask for fresh results (`Cache-Control: no-cache`), and the cache step
   still shows the stale case on purpose.

## Simplifications

- The user is an `X-User` header; hosts and guests are the same kind of user.
- No payouts to hosts (production: released 24 h after checkin), no taxes, no currency conversion.
- The checkout clock is an admin call (`/admin/reservations/:id/complete`): the demo can't wait for real dates.
- No messaging between guest and host, no photos, no ranking model (search sorts by price or distance).
- No iCal sync with other platforms. A host listed on several sites imports their bookings as `blocked` ranges.
