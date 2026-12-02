# Facebook

A runnable Facebook-style social network built from `set2/3-socialmedia`. There is no separate
Facebook doc; it follows the Facebook parts of `1-socialmediaIntro` ("social connection; hybrid;
complex filtering"), `2-FriendsHandling` (the handshake graph, mutual friends, PYMK, sharing, counters,
notification triage) and `3-socialmediafeed` (EdgeRank, two-stage ranking, feed fallback). Storage is
modelled on Facebook's **TAO**: objects plus typed associations behind a cache tier.

| From the notes | Built here as |
|---|---|
| Undirected social graph ("handshake model"): both must agree | Friend requests are a state machine (PENDING / ACCEPTED / REJECTED / BLOCKED) on one row per unordered pair, under a row lock. **ACCEPT writes both directed `FRIEND` edges in the same transaction** as the state change. TAO writes the inverse edge itself. |
| Adjacency list (graph store) | TAO-style `objects` and `assocs (id1, atype, id2, time)` in PostgreSQL. A Redis cache tier (`obj:`, `al:{id1}:{atype}` ZSETs, `ac:` counts) is **read-through**, and **write-through only after COMMIT**, so a rolled-back edge is never visible. |
| Mutual friends = set intersection; **Bloom filter before the heavy DB join** | Each user's friend list is cached as a Bloom filter (488 bytes for 400 friends, 1% false positives). For each person, their friends are tested against it. If none is a probable hit there's **definitely** no mutual friend and the join is skipped. In the demo it **skipped ~65% of 1,500 joins**, with counts identical to brute force. |
| PYMK: BFS depth 2 + triadic closure; ranked by mutuals, interaction strength, contacts, location | Each mutual friend adds `1 + ln(1 + your interactions with them)`, so a friend-of-a-*close*-friend outranks a friend-of-an-acquaintance with the same mutual count. Matches from uploaded contacts (**hashed** phone numbers) and the same city add more. Pending and blocked people are excluded. Results are cached and dropped when friendships change. |
| Facebook feed: strong pull + ranking, two stages | **Stage 1 (recall):** pull every post of the last 3 days from friends and followed pages, and cut them with a cheap `affinity / age` heuristic to ≤500. **Privacy filter**, then **stage 2: EdgeRank** on the survivors. |
| EdgeRank: affinity × weight × time decay (1/t²); meaningful interactions | `(1 + ln(1+affinity)) × weight (video 2, photo 1.5, link 1.2, share 1.1, status 1) × 1/(1 + age/12h)² × MSI`, where MSI weighs comments 4× and shares 6× a like. Affinity is your likes (1), comments (3) and shares (4) of the author. The demo checks each factor separately. |
| Feed cache + **feed fallback** (cache miss → pull the last 3 days) | The ranked feed is cached in `feed:{user}`. A miss (new session, eviction, friend change) rebuilds it by pulling, and the response says `source: cache` or `rebuilt`. |
| Celebrities / pages: pull | Pages aren't fanned out at all; their posts are pulled at read time like everything else. |
| Sharing = a pointer (`parent_id`); deleting the original reflects everywhere | A share is a new POST with `parent_id`, plus a `SHARED_AS` edge (a sharded count). Re-sharing a share points at the *original*. The original is resolved **at read time**: deleted gives "This content isn't available right now", and so does an original the viewer may not see. |
| Privacy | `PUBLIC`, `FRIENDS_OF_FRIENDS`, `FRIENDS` and `ONLY_ME` are enforced on every read: feed, post view, and the original inside a share. Blocking hides everything both ways and removes the friendship. |
| Sharded counters for viral posts | `LIKED_BY` and `SHARED_AS` counts are spread over 16 `assoc_counts` rows; reads sum them (cached). |
| Notifications: **observer pattern**; **priority queue**: friend request = high (immediate), a stranger liking a 3-year-old photo = low (batched) | A post's `SUBSCRIBER` edges (the author plus everyone who commented) are its observers. A comment notifies all of them: "carol commented on your post" or "carol also commented on alice's post". HIGH and MEDIUM go into a **Redis sorted-set priority queue** (`class · 10¹³ + arrival`). One dispatcher always pops the most urgent item, so a friend request overtakes a backlog of likes. LOW becomes one digest per post per window. |

## Run it

```bash
docker compose up -d --build     # ~30 s
npm install && npm test          # state machine, Bloom filter, PYMK, privacy, EdgeRank, triage
npm run demo                     # 22 checks, ~30 s
npm run diagram                  # docs/architecture.drawio
docker compose down -v
```

The API is on `:8330`. PostgreSQL `:5453` and Redis `:6403` are exposed: the demo seeds a
21,900-user graph for the mutual-friends check and backdates a few posts. Demo values are set in
`docker-compose.yml`: a 4 s digest window, and a simulated push-provider latency of 10 ms per
notification.

### Demo output (cold stack)

```
▶ Friendships: handshake state machine; ACCEPT writes BOTH directed FRIEND edges in one transaction
  ✔ PENDING: no edges; ACCEPTED: alice -FRIEND-> bob and bob -FRIEND-> alice (TAO inverse edge, same transaction)
  ✔ 20 concurrent accepts -> 1 transition, still exactly 2 edges
  ✔ TAO cache: alice's friend list is a cache hit; a new friendship updates the cached list in place after COMMIT (write-through) - visible at once, no miss
▶ People You May Know: triadic closure weighted by closeness, + contacts and city
  ✔ alice: eve (1 mutual friend; 3.151)  p1 (1 mutual friend; 3.151)  zed (in your contacts; 3)  p2 (1 mutual friend, lives in Pune; 2.3863)
    p1 and p2 both have 1 mutual friend, but p1 comes through bob (alice commented 5x) and p2 through dan (no interaction)
  ✔ frank (pending request from alice) is excluded; eve (bob's friend) is suggested
▶ Mutual friends: Bloom-filter prefilter before the database join
    seeded: hub with 400 friends; 1500 people with 15 friends each, from a pool of 20000
  ✔ mutual counts for 1500 people match a brute-force intersection (353 have mutual friends)
  ✔ the 488-byte filter skipped 952 of 1500 joins; 548 ran, 195 of them false positives (2618 ms total); never a wrong 0
▶ News feed: pull candidates -> privacy -> EdgeRank (affinity x weight x decay x interactions)
  ✔ no cached feed -> rebuilt: pulled 3 days: 9 candidates from friends + followed pages, 9 kept by stage 1, 1 removed by privacy, ranked in 74.2 ms
  ✔ affinity: bob's 5-hour-old post beats dan's brand-new one (alice interacts with bob, never with dan)
  ✔ weight + decay: dan's photo > dan's status > dan's status from yesterday
  ✔ meaningful interactions: carol's post with 8 comments beats her post with 20 likes
  ✔ dan's ONLY_ME post is filtered out; the followed page's post was pulled in (no fan-out for pages)
  ✔ second open: served from the feed cache
▶ Privacy audiences and shares as pointers
  ✔ eve's FRIENDS_OF_FRIENDS post: alice (friend of her friend bob) sees it, zed doesn't; her FRIENDS post: only bob
  ✔ bob's share stores only a pointer; carol's re-share points at the ORIGINAL; the original counts 2 shares
  ✔ alice deletes the photo -> bob's share still exists but shows "This content isn't available right now"
  ✔ alice publicly shares dan's FRIENDS post: bob (not dan's friend) sees the share but not dan's content - privacy is checked on the original at read time
▶ Viral post: sharded like counter
  ✔ 300 concurrent likes (+1 repeat) = 300, spread over 16 counter rows
▶ Notifications: observer pattern + priority queue + digest
  ✔ the post's observers: alice (author) gets HIGH "carol commented on your post"; bob (who commented earlier) gets MEDIUM "carol also commented on alice's post"
  ✔ 120 friends like star's photo (MEDIUM, 10 ms push each), THEN a stranger sends a friend request (HIGH): it overtook 98 likes already waiting in the queue and was delivered 29 ms after sending
  ✔ 50 strangers like gina's 3-year-old photo -> 1 LOW digest: "liker3 and 49 others liked your photo from 2023"
▶ Blocking
  ✔ kate blocks alice: the friendship (both edges) is gone, alice can't see even kate's PUBLIC posts, and can't send a request
All 22 checks passed.
```

It passed on a freshly built stack, then 3 consecutive runs on that stack.

## Design notes

- **Why write the cache only after COMMIT?** If a write updated Redis first and the transaction then
  rolled back (a lost race on the friendship row, say), readers would see a friendship that doesn't
  exist. Each write therefore collects its cache operations and applies them after COMMIT. They only
  touch keys that are already cached (a Lua `EXISTS` guard), so a partial list is never created.
- **Bloom filter false positives cost time, never correctness.** A false positive only means a join
  ran and found 0. A Bloom filter cannot produce a false negative, so a skipped join is always a true 0.
  The demo checks every count against brute force.
- **Why a priority queue, not "send high-priority ones first"?** Notifications arrive over time, and a
  friend request may arrive *while* 100 likes are queued. A sorted set scored by class, then arrival,
  makes the dispatcher's next pop always the most urgent waiting item. FIFO order holds within a class.

## Bugs found while building it

1. **The Bloom filter lost members.** Double hashing used `h2 = readUInt32BE(4) | 1`. In JavaScript,
   `|` returns a *signed* 32-bit integer, so about half the bit positions came out negative. A
   `Uint8Array` silently ignores writes and reads at negative indexes, so those members were never
   stored. That is a false negative, which a Bloom filter must never produce: a real mutual friend
   would have been reported as 0. The unit test caught it; the fix is `>>> 0`.
2. **A cache-hit check that couldn't pass.** Before the first cache hit, the `assoc_hit` stats field
   doesn't exist, and `Number(undefined)` is `NaN`. The demo's "more hits than before" comparison was
   therefore always false. The server was right; the check now defaults to 0.
3. **The wrong measure of "jumped the queue".** The first version asserted the friend request's
   delivery *position* was < 30. On a cold stack it was #27, because position mostly reflects how many
   likes were delivered before the request was even sent. The check now counts likes **already queued
   when the request arrived** that were delivered after it (87–98 per run).

## Simplifications

- One API instance and one region. TAO's leader/follower cache tiers and cross-region invalidation
  are reduced to one Redis.
- EdgeRank and the PYMK weights are formulas over real signals, not learned models.
- Events are published after the commit (no outbox), so a lost event means a missed notification.
- The push provider is simulated by a 10 ms delay. Delivered notifications are rows in PostgreSQL;
  there is no WebSocket here (the LinkedIn project has live delivery).
- Mutual-friend joins run one per candidate. Production would batch them, and the Bloom filter would
  cut the batch the same way.
