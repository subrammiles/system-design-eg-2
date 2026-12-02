# LinkedIn

A runnable implementation of `set2/3-socialmedia/6-Linkedin`, with the graph material from
`2-FriendsHandling`. LinkedIn is a **degree-based professional graph**:
- connections are mutual and must be exactly right (ACID);
- every member is "1st / 2nd / 3rd" to you;
- the feed, search and suggestions rank by trust (mutuals, company, school) more than by recency.

| From the notes | Built here as |
|---|---|
| Connection request → PENDING → ACCEPTED; ACID; no duplicates | One PostgreSQL row per **unordered pair** `(user_lo, user_hi)`, so A→B and B→A are the same row. Every transition runs `SELECT … FOR UPDATE` and then a pure state machine: PENDING, ACCEPTED, REJECTED, BLOCKED, plus withdraw/remove/unblock. 20 simultaneous accepts produce 1 transition. **Crossing requests** (both click "Connect" at once) become a connection, never two. |
| Blocking | BLOCKED rows refuse requests, and only the blocker can unblock. Blocked people never appear in PYMK. |
| Adjacency list `user_connections:{id}` | `conn:{user}` Redis sets: loaded from PostgreSQL on a miss, written through on accept/remove, with a sentinel so "empty" ≠ "not cached" |
| Degrees: 1st/2nd/3rd, **bi-directional BFS**, **cache 2nd-degree connections** | `GET /degree/:id`: 1st comes from the adjacency set, 2nd from a cached `deg2:{user}` set, 3rd from bi-directional BFS (expand the smaller frontier, one batched fetch per level). Anything farther is "out of network". On a 3,000-member graph it fetched **13.6× fewer adjacency lists** than one-sided BFS. Each connection change invalidates the 2nd-degree caches that can change: both members and all their connections. |
| People You May Know: BFS depth 2 + **triadic closure**; rank by mutuals, workplace, school, industry | `score = 2·ln(1+mutuals) + 2.5·same company + 1.5·same school + 0.5·same industry`. Same-company and same-school people appear even with no path (a new colleague). It's **precomputed** by a worker on graph and profile events into `pymk:{user}`, and computed inline only on a cold read. |
| Feed: **pull-based**, relevance-ranked (mutuals, same company/school, engagement, quality) | Candidates are pulled at read time: posts *by* your connections, plus posts your connections reacted to or commented on ("dan likes this"), which is how 2nd/3rd-degree content arrives. Ranked by `0.25 closeness + 0.1 mutuals + 0.2 same company + 0.1 same school + 0.2 engagement + 0.15 recency`. The ranked result is **cached 60 s** (`feed:{user}`), and pull-to-refresh rebuilds it. |
| Search: people, jobs, companies (Elasticsearch) | Kafka → indexer → 3 indexes, with fuzzy matching. **People results are re-ranked by your degree** to them: the same text match ranks higher for a 2nd-degree contact than for a stranger. |
| Job recommendations (profile, skills, experience, past applications) | Two stages. Retrieval from ES uses skills, headline and titles applied to. Ranking uses `0.45 skills coverage + 0.2 title similarity (headline / past applications) + 0.2 seniority fit + 0.15 location/remote`. Jobs already applied to are excluded. |
| Messaging: 1:1 and group, delivery guarantees, WebSocket | You can only message 1st-degree connections (otherwise it's InMail). Each conversation has a **sequence number** taken under a row lock (one total order), and `client_msg_id` makes retried sends idempotent. Delivery is **at least once**: a message counts as delivered only when the client ACKs its seq, and reconnecting replays everything after `delivered_seq`. |
| Notifications: Kafka → worker → push | High priority (connection request or accept, a message while offline) is stored and pushed immediately over WebSocket. Low priority (new jobs matching ≥2 of your skills) becomes **one digest per member per window**. |

## Run it

```bash
docker compose up -d --build     # ~1 min (Elasticsearch)
npm install && npm test          # state machine, BFS vs bi-directional BFS, PYMK, feed & job scoring
npm run demo                     # 27 checks, ~30 s
npm run diagram                  # docs/architecture.drawio
docker compose down -v
```

The API is on `:8320`, and PostgreSQL is on `:5452` (the demo seeds a 3,000-member graph straight into
it). Demo timings (job digest 4 s, feed cache 60 s) are set in `docker-compose.yml`.

### Demo output (cold stack)

```
▶ Connections: an ACID state machine (PENDING -> ACCEPTED / REJECTED, BLOCKED)
  ✔ alice -> bob is PENDING; bob sees the invitation; alice cannot accept her own request (409)
  ✔ "alice wants to connect" pushed to bob's open socket 43 ms later (high priority: immediate)
  ✔ bob accepts: both are 1st-degree; alice is notified "bob accepted your invitation"
  ✔ 20 simultaneous "accept" clicks: exactly 1 transition, 19 no-ops, 1 row (row lock + one row per unordered pair)
  ✔ x1 and x2 send each other requests at the same moment (10 concurrent calls): one PENDING row, then the crossing request accepts it - never two connections
  ✔ frank blocks alice: her request is refused (409 BLOCKED)
▶ People You May Know: BFS depth 2 + triadic closure, ranked by mutuals / company / school
  ✔ alice's suggestions: henry (1 mutual connection, also works at Acme-672a, Software); carol (2 mutual connections, also studied at MIT-672a); erin (also works at Acme-672a, Software); ivan (1 mutual connection)
  ✔ carol closes 2 open triangles (alice-bob-carol, alice-dan-carol): 2 mutual connections
  ✔ frank (bob's connection) is 2nd degree but blocked alice: never suggested
  ✔ alice connects with henry -> the worker recomputes; henry leaves her suggestions
▶ Degrees on a 3,000-member graph: adjacency, cached 2nd degree, bi-directional BFS
    seeded 3000 members, 15000 connections (avg 10) straight into PostgreSQL; Redis knows none of them yet
  ✔ 1st via the adjacency list; 2nd via the 2nd-degree set (first query computes 162 members and caches them, the next is a cache hit: 2.7 ms)
  ✔ 3rd degree (e.g. m1-672a -> m2380-672a -> m751-672a -> m9-672a) found by bi-directional BFS
  ✔ bi-directional BFS fetched 66 adjacency lists for 5 lookups vs 895 for one-sided BFS (13.6x fewer)
  ✔ 29 random lookups agree with a full BFS computed locally (incl. one 4 hops -> "out of network")
  ✔ a 3rd-degree member connects with one of g0's connections -> cached 2nd-degree sets are invalidated; now 2nd (recomputed)
▶ Feed: pulled at read time, ranked by relevance (who > when)
  ✔ bob's post ranks first: same company + 1st degree + 1 mutual connection(s) beat dan's newer one
  ✔ kate is not alice's connection, but her viral post (26 reactions) is pulled in because "dan likes this" (3rd+)
  ✔ the ranked feed is cached for 60 s (pull is expensive); a refresh rebuilds it and picks up dan's new post
▶ Search: Elasticsearch text match, re-ranked by connection degree
  ✔ same headline, same text score (4.469); "near" (2nd degree via bob) ranks above "far" (3rd+)
▶ Jobs: search, recommendations (retrieve -> rank), job-alert digest
  ✔ typo search "pythn backnd" finds "Backend Engineer (Python)" (fuzzy match)
  ✔ recommended for alice (python, kafka, sql; 4 yrs): Backend Engineer (Python) 0.9333 > Staff Backend Engineer 0.7333 > Data Engineer 0.6417 - Staff needs 10 yrs, Java matches none of her skills
  ✔ after applying, that job leaves her recommendations
  ✔ 2 matching jobs -> 1 low-priority digest: "2 new jobs match your skills, including Backend Engineer (Python) at Acme-672a"
▶ Messaging: 1st-degree only, ordered, at-least-once delivery over WebSocket
  ✔ alice -> kate (not connected): 403 - that would be InMail
  ✔ one DIRECT conversation per pair; delivered live in 9 ms; a retried send (same client_msg_id) is not delivered twice
  ✔ bob got #2 but crashed before acking; #3 arrived while offline (-> "alice sent you a message" notification). Reconnect replays #2 and #3; once acked, the next reconnect replays nothing
  ✔ group chat: 30 messages sent concurrently by 3 members -> one total order, seq 1..30 with no gaps
All 27 checks passed.
```

It passed 3 consecutive runs on one stack, then on a freshly built one.

## Design notes

- **Why one row per unordered pair?** With `(requester, addressee)` rows, A→B and B→A are two rows.
  Two people clicking "Connect" at the same moment then create two pending requests, and later
  possibly two connections. With `(lo, hi)` the database itself forbids that.
  - Concurrent first inserts race on the primary key. The loser re-reads under the row lock and
    re-applies its action, so the crossing request becomes an accept.
- **Why invalidate the connections' 2nd-degree caches, too?** When A connects B, B's connections
  become A's 2nd degree. A's connections also gain B as 2nd degree. Only dropping A's and B's caches
  would leave A's connections with stale answers.
- **Pull, not push, for this feed.** Relevance depends on the *viewer* (their company, school and
  mutuals with each author), so a pushed, precomputed order would be wrong for most readers anyway.
  Read-time pulls are expensive, which is why the ranked result is cached briefly.

## Bugs found while building it

1. **A job's title was replaced by a number.** `jobScore` returned its title-similarity component as
   `title`, and the recommendation handler spread it over the job object. Every recommendation's
   "title" became `0.67`. It's renamed to `title_sim`. The demo prints titles, which is how this was
   caught.

## Simplifications

- One API instance. WebSocket fan-out already goes through Redis pub/sub (`msg:*`, `notify:*`), so
  more instances would only need a load balancer.
- The graph lives in PostgreSQL plus Redis adjacency sets, not a graph database. Degrees are capped at
  3, as on LinkedIn.
- PYMK and job ranking are weighted formulas over real signals, not trained models.
- Events are published after the commit (no outbox). A lost event means a stale PYMK until the next
  graph change, or a missed notification.
- Presence is a per-user Redis counter; a crashed API instance would leave it high (production uses
  heartbeats with a TTL).
