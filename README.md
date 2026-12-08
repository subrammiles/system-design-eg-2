# System Design by Example — Part 2

Fifteen large-scale systems (social networks, video, e-commerce, real-time media,
a multiplayer game, ticketing, file sync, payments, stock trading, an LLM chat service and a stays marketplace), each built as a **small, runnable system**: real databases, queues,
search engines and media pipelines in Docker, services in Node.js, and an end-to-end demo
that asserts every behaviour the design promises.

Start with [Part 1](../system-design-eg-1) if you are new to system design: it introduces
caching, queues, sagas and the outbox pattern on smaller problems. This part reuses them at larger scale.

## Projects

| # | Project | What it teaches | Stack | Demo |
|---|---|---|---|---|
| 1 | [Twitter / X](twitter) | Snowflake IDs, hybrid fan-out (push for most users, pull for celebrities), timeline ranking, trending | Postgres, Cassandra, Kafka, Redis, Elasticsearch | ~1 min |
| 2 | [Instagram](instagram) | Media pipeline (object storage → variants + BlurHash → CDN), feed ranking, stories with TTL, Explore via matrix factorization | Postgres, Kafka, Redis, S3 | ~1 min |
| 3 | [Facebook](facebook) | TAO-style objects + associations behind a cache, friend graph, People You May Know, EdgeRank feed with privacy | Postgres, Kafka, Redis | ~30 s |
| 4 | [LinkedIn](linkedin) | 1st/2nd/3rd-degree connections (bi-directional BFS), PYMK, pull-based feed, job search, messaging | Postgres, Kafka, Redis, Elasticsearch | ~30 s |
| 5 | [Amazon](amazon) | Catalog + search with facets, carts, inventory reservation without overselling, order saga, payment webhooks | Postgres, Kafka, Redis, Elasticsearch | ~45 s |
| 6 | [Poker](poker) | Event-sourced game engine, one actor per table, provably fair shuffle, crash recovery, double-entry chip ledger | Postgres, Redis | ~35 s |
| 7 | [YouTube](youtube) | Direct-to-storage uploads, parallel transcoding, content fingerprinting, tiered CDN, live streaming (RTMP → HLS), view counters | Postgres, Kafka, Redis, S3, ffmpeg | ~2.5 min |
| 8 | [Netflix](netflix) | Chunked transcoding DAG, encrypted HLS, CDN steering, per-user manifests, ABR player, circuit breakers | Postgres, Cassandra, Kafka, Redis, S3, Elasticsearch, ffmpeg | ~3.5 min |
| 9 | [Zoom](zoom) | WebRTC-style media: signaling, SFU forwarding real VP8/Opus RTP over UDP, STUN/TURN, simulcast, NACK, E2EE, recording | Postgres, Redis, ffmpeg | ~2.5 min |
| 10 | [Ticketmaster](ticketmaster) | Atomic multi-seat holds with expiry (Redis Lua), best-available seats, idempotent payment, Postgres as the final arbiter, virtual waiting room with a pre-sale lottery and signed tokens | Postgres, Redis | ~45 s |
| 11 | [Dropbox / Google Drive](dropbox) | Content-defined chunking, SHA-256 content-addressed blocks with dedupe (across files and users), delta sync, journal + cursor + long-poll, conflicted copies, versions, shared folders | Postgres, Redis, S3 | ~10 s |
| 12 | [Stripe-style payments](payments) | Card vault + tokenization (PCI scope isolated by DB roles), PaymentIntent state machine, Stripe idempotency keys, double-entry ledger enforced by the database, bank timeouts as *unknown* outcomes + reconciler, signed webhooks with retries, payouts, settlement reconciliation | Postgres | ~20 s |
| 13 | [Stock trading (Robinhood / Zerodha) + exchange](trading) | Price-time priority matching engine, sequencer + journal with deterministic replay after `kill -9`, buying-power and share holds (no shorting), idempotent orders, market orders as collared IOC, self-trade prevention, conflated live quotes over SSE | Postgres, Redis Streams | ~40 s |
| 14 | [ChatGPT-style LLM chat](llm-chat) | Token streaming that survives disconnects and API failover, paid/free scheduling with admission control, KV-cache affinity routing + work stealing, stop, worker leases with fencing and resume, conversation tree (edit/regenerate), context window, token quotas | Postgres, Redis | ~40 s |
| 15 | [Airbnb](airbnb) | Date-range bookings with no double booking (Postgres exclusion constraint), geohash radius search + availability + per-stay prices, holds with expiry, instant book vs request-to-book (authorize / capture / void), price-changed protection, cancellation policies, double-blind reviews | Postgres, Redis | ~15 s |

The order is a suggested **learning path**: the social systems (1–4) share the graph + feed + fan-out
theme, Amazon and Poker focus on correctness and money, and 7–9 are media systems
that move real video bytes. Ticketmaster and Dropbox (10–11) are two of the most-asked interview
problems: contention on a scarce resource, and moving as few bytes as possible without losing an edit.
Payments, trading and LLM chat (12–14) are the money-and-correctness trio: money that must never be
created or lost, a matching engine that must replay to the identical state after a crash, and
scarce GPUs that must stream every answer exactly once through worker failures.
Airbnb (15) pairs with Ticketmaster: the same "never sell it twice" problem, but over date ranges, found by a map search.

## Running a project

Requirements: **Docker** (with Compose v2), **Node.js 22+**, and **ffmpeg** on the host for YouTube, Netflix and Zoom.

```bash
cd twitter
npm install && npm test          # unit tests for the pure logic, no infrastructure needed
docker compose up -d --build     # all datastores and services
npm run demo                     # end-to-end walkthrough; every step asserts
npm run diagram                  # regenerates docs/architecture.drawio (open it in draw.io / VS Code)
docker compose down -v           # stop and delete all data
```

- Each project's ports are listed in its README under **Run it**.
- Cassandra and Elasticsearch take 30–90 s to start. If a demo fails straight after `up`, wait a minute and rerun it.
- The media projects build test videos with ffmpeg on first run, so their demos are slower.

## How to study one project

1. Read the README and open `docs/architecture.drawio` alongside it (Ticketmaster, Dropbox, Payments, Trading, LLM chat and Airbnb draw the architecture in the README instead).
2. Run the unit tests, then read [`src/shared/rules.js`](twitter/src/shared/rules.js) (or the equivalent). It holds the decisions the system makes: ranking, fan-out choice, pricing, state machines.
3. Start the stack, run the demo, and follow one request from the API server through the workers.
4. Read **Bugs found while building it**. Each entry is a real failure mode (a race, a duplicate, a lost update) and how the design prevents it. Interviewers like these.
5. Break something: `docker compose kill <service>` mid-demo and watch recovery.

## Concept index

| Concept | Where it is implemented |
|---|---|
| **Feed fan-out (push / pull / hybrid)** | [twitter/src/workers/fanout.js](twitter/src/workers/fanout.js), [instagram/src/workers/fanout.js](instagram/src/workers/fanout.js), [youtube/src/workers/fanout.js](youtube/src/workers/fanout.js) |
| **Feed ranking** | [twitter/src/shared/rules.js](twitter/src/shared/rules.js), [facebook/src/shared/rules.js](facebook/src/shared/rules.js), [instagram/src/shared/rules.js](instagram/src/shared/rules.js), [linkedin/src/shared/rules.js](linkedin/src/shared/rules.js) |
| **Social graph queries** | TAO cache: [facebook/src/shared/tao.js](facebook/src/shared/tao.js) · BFS / degrees: [linkedin/src/shared/graph.js](linkedin/src/shared/graph.js) |
| **Recommendations** | PYMK: [linkedin/src/workers/pymk.js](linkedin/src/workers/pymk.js) · Matrix factorization: [instagram/src/workers/recs.js](instagram/src/workers/recs.js) · [netflix/src/recommendations/server.js](netflix/src/recommendations/server.js) |
| **Unique IDs (Snowflake)** | [twitter/src/shared/tweets.js](twitter/src/shared/tweets.js) |
| **Counters at scale (sharded likes / views)** | [youtube/src/workers/counters.js](youtube/src/workers/counters.js), [twitter/src/shared/tweets.js](twitter/src/shared/tweets.js), [instagram/src/api/server.js](instagram/src/api/server.js) |
| **Search (Elasticsearch)** | [amazon/src/workers/indexer.js](amazon/src/workers/indexer.js), [twitter/src/workers/indexer.js](twitter/src/workers/indexer.js), [linkedin/src/workers/indexer.js](linkedin/src/workers/indexer.js) |
| **Inventory and overselling** | [amazon/src/workers/orders.js](amazon/src/workers/orders.js), seat holds as atomic Redis Lua scripts: [ticketmaster/src/shared/holds.js](ticketmaster/src/shared/holds.js) |
| **Virtual waiting room, signed admission tokens** | [ticketmaster/src/gatekeeper/worker.js](ticketmaster/src/gatekeeper/worker.js), [ticketmaster/src/shared/token.js](ticketmaster/src/shared/token.js) |
| **Database as the final arbiter (conditional update + unique constraint)** | [ticketmaster/src/api/server.js](ticketmaster/src/api/server.js) (purchase), exclusion constraint on date ranges: [airbnb/scripts/schema.sql](airbnb/scripts/schema.sql) |
| **Geo search (geohash cover + exact distance) with availability** | [airbnb/src/shared/geo.js](airbnb/src/shared/geo.js), [airbnb/src/api/server.js](airbnb/src/api/server.js) (`/v1/search`) |
| **Authorize / capture / void, holds with expiry** | [airbnb/src/api/server.js](airbnb/src/api/server.js) (booking, accept), [airbnb/src/worker/worker.js](airbnb/src/worker/worker.js) |
| **Chunking, content-addressed storage, dedupe** | [dropbox/src/shared/chunker.js](dropbox/src/shared/chunker.js) (content-defined vs fixed-size) |
| **Sync: journal + cursor, long-poll, optimistic revisions, conflicted copies** | [dropbox/src/api/server.js](dropbox/src/api/server.js), [dropbox/src/client/device.js](dropbox/src/client/device.js) |
| **Saga + payment webhooks** | [amazon/src/workers/orders.js](amazon/src/workers/orders.js), [amazon/src/paygw/server.js](amazon/src/paygw/server.js) |
| **Event sourcing, actors, crash recovery** | [poker/src/shared/engine.js](poker/src/shared/engine.js), [poker/src/shared/mailbox.js](poker/src/shared/mailbox.js), [poker/src/game/server.js](poker/src/game/server.js) |
| **Double-entry ledger** | [poker/src/shared/ledger.js](poker/src/shared/ledger.js), zero-sum and append-only enforced by database triggers: [payments/scripts/schema.sql](payments/scripts/schema.sql), [payments/src/shared/ledger.js](payments/src/shared/ledger.js) |
| **Idempotency keys, unknown outcomes, reconciliation** | [payments/src/api/server.js](payments/src/api/server.js), [payments/src/workers/reconciler.js](payments/src/workers/reconciler.js), [payments/src/shared/outcomes.js](payments/src/shared/outcomes.js) |
| **Tokenization, envelope encryption, PCI scope** | [payments/src/vault/server.js](payments/src/vault/server.js), [payments/src/vault/card.js](payments/src/vault/card.js), [payments/scripts/roles.sql](payments/scripts/roles.sql) |
| **Signed webhooks with retries** | [payments/src/workers/webhooks.js](payments/src/workers/webhooks.js), [payments/src/shared/signature.js](payments/src/shared/signature.js) |
| **Matching engine (order book, price-time priority)** | [trading/src/exchange/book.js](trading/src/exchange/book.js) |
| **Sequencer + journal, deterministic replay** | [trading/src/exchange/server.js](trading/src/exchange/server.js) |
| **Risk checks / reservations (buying power)** | [trading/src/broker/server.js](trading/src/broker/server.js), [trading/src/broker/fills.js](trading/src/broker/fills.js) |
| **Market data: pub/sub fan-out + conflation** | [trading/src/broker/server.js](trading/src/broker/server.js) (`/v1/stream`) |
| **Resumable token streaming (SSE + Last-Event-ID)** | [llm-chat/src/api/server.js](llm-chat/src/api/server.js), [llm-chat/src/worker/worker.js](llm-chat/src/worker/worker.js) |
| **GPU scheduling: priority tiers, admission control, work stealing** | [llm-chat/src/shared/llm.js](llm-chat/src/shared/llm.js) (`pullOrder`), [llm-chat/src/worker/worker.js](llm-chat/src/worker/worker.js), [llm-chat/src/api/server.js](llm-chat/src/api/server.js) (`admit`) |
| **KV-cache (prefix) affinity routing** | [llm-chat/src/worker/kvcache.js](llm-chat/src/worker/kvcache.js), [llm-chat/src/api/server.js](llm-chat/src/api/server.js) |
| **Leases + fencing tokens** | [llm-chat/src/worker/worker.js](llm-chat/src/worker/worker.js) (`claim`, `flush`, `requeue`) |
| **Context window management, conversation tree** | [llm-chat/src/shared/llm.js](llm-chat/src/shared/llm.js) (`buildContext`, `pathTo`) |
| **Video pipeline (upload → transcode → HLS → CDN)** | [youtube/src/workers/orchestrator.js](youtube/src/workers/orchestrator.js), [youtube/src/workers/encoder.js](youtube/src/workers/encoder.js), [netflix/src/workers/orchestrator.js](netflix/src/workers/orchestrator.js), [netflix/src/playback/server.js](netflix/src/playback/server.js) |
| **Live streaming** | [youtube/src/live/ingest.js](youtube/src/live/ingest.js) |
| **Circuit breaker + fallback** | [netflix/src/shared/breaker.js](netflix/src/shared/breaker.js) |
| **Real-time media (SFU, RTP, STUN/TURN)** | [zoom/src/sfu/server.js](zoom/src/sfu/server.js), [zoom/src/shared/rtp.js](zoom/src/shared/rtp.js), [zoom/src/shared/stun.js](zoom/src/shared/stun.js), [zoom/src/turn/server.js](zoom/src/turn/server.js) |
| **End-to-end encryption** | [zoom/src/shared/e2ee.js](zoom/src/shared/e2ee.js) |
| **Transactional outbox** | Used in every project with Kafka. Search for `outbox` in `src/` |
