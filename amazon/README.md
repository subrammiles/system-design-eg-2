# Amazon / Flipkart e-commerce

A runnable implementation of `set3/ecommerce/amazon`:

> Search → View product → Add to cart → Checkout → Payment → Order confirmation

…plus delivery tracking, notifications, reviews and recommendations. The two hard parts the notes
call out get the most attention:
- **inventory consistency:** never oversell, even in a flash sale;
- **surviving traffic spikes:** queue-based order processing and rate limiting.

| From the notes | Built here as |
|---|---|
| Product catalog service; `GET /products/{id}`; cache product pages in Redis | PostgreSQL `products`. The product page is **cache-aside** in Redis (`X-Cache: MISS → HIT`), and any price, stock or rating change invalidates it. |
| Search service: keyword, filters, ranking (Elasticsearch) | Kafka → indexer → ES. Fuzzy multi-field match with `operator: and` ("wireless headphones" excludes a wireless *mouse*); brand, category and price filters; brand and price-range **facets**. Ranking is `text score × (1 + 0.3·ln(1+sales)) × (1 + 0.1·rating)`. Results are cached briefly per normalized query. |
| Cart: `user_id → products`, Redis | One Redis hash per user, **or per guest session** (`X-Session`). At sign-in the guest cart is **merged** (quantities add, capped). The cart keeps the price seen when added and warns: "price dropped from 4499 to 3999". |
| Inventory: prevent overselling with locks / atomic updates | Stock **per warehouse**, `available = on_hand − reserved`. Reservations lock the order's inventory rows **in a fixed order** (no deadlocks between two orders) and use conditional updates. `CHECK (on_hand >= reserved)` makes the database itself refuse an oversell. **Flash sale: 400 buyers for 50 units gives exactly 50 orders.** The same race done naively (read, then write) sold 100 of 10. |
| Order flow: create → reserve → pay → confirm; queue-based order processing | `POST /checkout` (with an **Idempotency-Key**) writes the order as PLACED and answers **202** in ~30 ms. The order service consumes the queue and runs a **saga**: reserve all items in one transaction → request payment → confirm. All 400 flash-sale checkouts were accepted in ~1.5 s, and the queue absorbed the spike. |
| Payment service + gateway; cards / UPI / wallets / COD | A separate **simulated external gateway**: `202` now, result later as an **HMAC-signed webhook delivered twice** (at least once); duplicates are dropped by a `(charge, status)` key. Test cards cover decline and slow. COD confirms immediately with `COD_DUE`. |
| *(saga compensations)* | Declined → **release** the reservation, CANCELLED. No answer within the hold → the sweeper **releases** and cancels (PAYMENT_TIMEOUT). Success that arrives **after** the timeout → automatic **refund**, and the order stays cancelled (the stock may already be sold to someone else). A checkout message lost after the commit → re-enqueued (checkout is idempotent). |
| Delivery / logistics: warehouse assigned → shipment → tracking | Allocation picks the nearest warehouse that has *everything* (one parcel), else splits per item, nearest first. Each warehouse gets a shipment: CREATED → SHIPPED → OUT_FOR_DELIVERY → DELIVERED, a timer standing in for courier scans. The order follows its shipments. `GET /orders/:id` returns the full timeline. |
| Notification service: email, SMS, push | Order and shipment events → notifications with channels per event: out-for-delivery goes by push + SMS, a refund by email + SMS. |
| Reviews | Only **verified purchasers** of a DELIVERED order can review (otherwise 403), one review per product. The rating average updates the product page and the search ranking. |
| Recommendation: "users who bought this also bought" | Every confirmed order increments `fbt:{a}` / `fbt:{b}` co-purchase counts (Redis ZSETs), shown live on the product page |
| Rate limiting | A **token bucket in Lua** (atomic, using Redis's clock): a general API limit, plus a stricter checkout bucket (burst 5, refill 1/s). |

## Run it

```bash
docker compose up -d --build     # ~1 min (Elasticsearch)
npm install && npm test          # allocation, order lifecycle, token bucket, cart merge/pricing, search query, pairs
npm run demo                     # 22 checks, ~45 s
npm run diagram                  # docs/architecture.drawio
docker compose down -v
```

The API is on `:8340`, and PostgreSQL on `:5454` (the demo checks inventory rows and runs the naive
oversell comparison there). Demo timings in `docker-compose.yml`:
- payment hold 3 s;
- courier step 0.7 s;
- slow test card 6 s.

### Demo output (cold stack)

```
▶ Catalog and search (Elasticsearch: fuzzy text, filters, facets, popularity)
  ✔ "wireless headphones": 4 headphones; the wireless MOUSE is excluded (all terms must match)
  ✔ typo "wirless headphnes" still finds all 4 (fuzzy matching)
  ✔ filter price <= 5000: Boult, JBL, boAt; facets ["Boult:1","JBL:1","boAt:1"]
  ✔ product page: MISS, then HIT from Redis; a price change invalidates it -> MISS with the new price
▶ Cart: guest cart merged at sign-in; price changes are flagged
  ✔ guest's JBL + alice's Sony = 2 lines after sign-in; JBL shows "price dropped from 4499 to 3999"; total ₹30989
▶ Checkout: queue -> reserve -> pay (signed webhook) -> confirm -> ship -> deliver
  ✔ checkout answered 202 in 32 ms (work is queued); a double click with the same Idempotency-Key returns the same order
  ✔ order O-89DF244EC2: PLACED -> RESERVED -> CONFIRMED (stock reserved in W-DEL; held 3s for payment)
  ✔ the gateway delivered the webhook twice (at-least-once); the duplicate was ignored (1 so far)
  ✔ bob (Pune) buys a cable stocked only in Delhi + a case stocked only in Bengaluru -> 2 shipments, each CREATED -> SHIPPED -> OUT_FOR_DELIVERY -> DELIVERED
  ✔ bob was notified 7 times: ORDER_CONFIRMED, SHIPPED, OUT_FOR_DELIVERY, DELIVERED (out-for-delivery by push + SMS)
▶ Saga compensations: declined card, payment timeout, late payment, out of stock, cash on delivery
  ✔ declined card: PLACED -> RESERVED -> CANCELLED; the 2 reserved mice went back on sale
  ✔ slow payment: no answer within the 3 s hold -> cancelled after 3.9 s, stock released
  ✔ the payment then succeeds after all (6 s) - the order stays cancelled and the money is refunded automatically
  ✔ 5 cables but only 1 left -> REJECTED (OUT_OF_STOCK: Braided USB-C Cable); nothing was charged
  ✔ cash on delivery: confirmed straight away, payment due at the door
▶ Flash sale: 400 buyers, 50 units - no overselling
  ✔ all 400 checkouts accepted in 1554 ms - the order queue absorbs the spike
  ✔ 50 orders confirmed, 350 rejected as out of stock; stock is exactly 0 (never negative, nothing left reserved)
  ✔ for contrast, naive read-then-write on 10 units: 100 "successful" sales and 5 still "in stock" - 90 sales of stock that doesn't exist
  ✔ search: Boult and boAt match the query equally, but Boult now ranks first (50 sales boost the score: 1.294 vs 0.54)
▶ Rate limiting, verified reviews, frequently bought together
  ✔ 12 checkouts at once from one account: 7 x 429 (token bucket: burst 5, refill 1/s)
  ✔ alice never bought the case: 403; bob received it: review accepted; a second review: 409; the product page shows 4.0 (cache invalidated)
  ✔ boAt page: "Frequently bought together: Hard Shell Headphone Case" (3 orders)
All 22 checks passed.
```

It passed 3 consecutive runs on one stack, then on a freshly built one.

## Design notes

- **Reserve, then pay, then commit.** Stock is *reserved* before charging and only *committed* when
  the money arrives. A declined card or an abandoned payment page gives the units back, and nobody
  is charged for an item that doesn't exist.
- **Why a late payment is refunded instead of reviving the order.** Once the hold expires, the
  reserved units are released and may already be in someone else's order. Confirming the late payer
  could oversell, so the order stays cancelled and the gateway refunds them. The order state machine
  (`CANCELLED` has no way out) makes that the only option.
- **Why one checkout queue.** In a sale spike, the API's job is only to record the intent (~30 ms).
  The order service drains the queue at the rate the inventory rows can take, instead of 400 requests
  piling up on one row lock inside HTTP handlers.

## Bugs found while building it

1. **New products scored 0 in search.** The first ranking multiplied the text score by
   `sqrt(rating_avg)`. An unrated product has `rating_avg = 0` (a real value, so ES's `missing`
   default never applies), and every unreviewed product scored **exactly 0**, so the popularity boost
   had nothing to multiply. The demo's "best-seller ranks first" check caught it. Boosts are now
   `(1 + …)` multipliers.
2. **The rate limiter hung every request.** It was first written with the route-handler wrapper,
   which never calls `next()` on success, so every request would have waited forever. It's now a
   plain middleware.
3. **Sign-ups would have been rate-limited as one user.** Anonymous requests fell back to the client
   IP, so creating 400 flash-sale shoppers from one machine would have hit the limit. Only signed-in
   users and guest sessions are limited here; per-IP limits belong at the edge.

## Simplifications

- One API process hosts the catalog, search, cart, checkout and orders "services" as modules; the
  workers are separate processes. In production each would be its own deployable.
- No CDN or image pipeline (the Instagram project has one). The payment gateway, couriers and
  email/SMS/push providers are simulated.
- Events are published after the commit (no outbox). Lost checkouts are re-enqueued by the sweeper;
  other lost events mean a missed notification or a stale search document.
- "Frequently bought together" is plain co-purchase counting, not a trained model.
