# X (Twitter)

A runnable implementation of `set2/3-socialmedia/4-twitter`, with the shared feed material from
`3-socialmediafeed` and `2-FriendsHandling`. The core of the design is **hybrid fan-out**:
- Normal users' tweets are **pushed** into followers' cached timelines.
- Celebrities' tweets are **pulled** at read time.
- A user switches strategy automatically as their follower count crosses the threshold.

| From the notes | Built here as |
|---|---|
| Tweet IDs: Snowflake (time + shard) | 41-bit ms + 10-bit machine + 12-bit sequence. IDs are k-sorted, so the **timeline cursor is the ID**. Handles a backwards clock and more than 4,096 IDs per ms (unit-tested). |
| Write-heavy tweets in NoSQL (Cassandra) | `tweets` by ID, `user_tweets` (newest first per user: profile, pull model, rebuilds) and `replies` (threads) |
| Graph service: store followers AND following | PostgreSQL `follows` with a primary key for "following" and an index for "followers", paged with **keyset cursors** |
| Hybrid fan-out via Kafka workers | `tweets` topic keyed by author, then 2 fan-out workers. Push = `ZADD tl:{follower}` for **active** followers only (timeline capped at 800, **idempotent** on redelivery). At or above the threshold, nothing is written and followers **merge the celebrity's tweets at read time**. |
| Dynamic switching ("is fan-out cost acceptable?") | Decided per tweet from the current follower count. The demo's 50th follower flips a user from push to pull. |
| Feed cache + feed gap (cache miss after days away) | A timeline that's missing (new or inactive user, evicted) is **rebuilt with a pull** of followees' last 3 days |
| Cursor pagination | Pages are stable while new tweets arrive: no duplicates, no gaps |
| Two-stage ranking ("For You") | Stage 1 takes ~300 recent candidates from the timeline plus celebrity pulls. Stage 2 scores them with `0.4 engagement + 0.3 recency + 0.2 affinity + 0.1 content type`, where affinity counts your likes of that author. "Following" stays chronological. |
| Likes / retweets / replies; distributed counters | Likes are idempotent per user. The **like counter is sharded over 16 rows**, so a viral tweet doesn't queue on one row lock (5–6× faster in the demo). Retweets are **pointers** (no copied text; a deleted original shows "unavailable"). Replies form threads. |
| Notifications: Kafka → workers, high = immediate, low = batched | FOLLOW, REPLY and MENTION are pushed immediately over WebSocket. LIKE and RETWEET become **one digest per tweet per window**: 300 likes became 1 notification. |
| Search (Elasticsearch): text, hashtags | Fuzzy text search with recency decay, hashtag search, and **trending hashtags** from per-minute Redis buckets over 15 minutes |

## Run it

```bash
docker compose up -d --build     # ~1.5 min (Cassandra, Elasticsearch)
npm install && npm test          # snowflake, hashtags/mentions, fan-out decision, ranking, digests
npm run demo                     # 20 checks, ~1 min
docker compose down -v
```

The API is on `:8300`; PostgreSQL `:5450` and Redis `:6400` are exposed for verification. Demo
thresholds are set in `docker-compose.yml`: a celebrity at 50 followers, and digests every 5 s.

### Demo output (abridged)

```
▶ Fan-out on write
  ✔ tweet id 121629977903894528 is a Snowflake: created 15:14:06.508 on machine 1
  ✔ pushed to 3 active followers (3 timeline writes); eve, who never opened the app, was skipped
  ✔ eve opens the app: no cached timeline -> rebuilt by PULLING her followees' last 3 days
▶ Celebrities: fan-out on read
  ✔ star tweets: 0 timeline writes (56 avoided); bob still sees it - merged in at read time
  ✔ rising (49 followers) was PUSHED; the 50th follower flips them to PULL
▶ Cursor pagination
  ✔ scrolled 45 tweets in pages of 20 while 15 new ones arrived: no duplicates, no gaps, strictly newest-first
▶ Retweets are pointers
  ✔ original deleted -> every retweet shows "This post is unavailable" (nothing was copied)
▶ Viral tweet: sharded counter
  ✔ 300 likes counted exactly, spread over 16 counter rows
  ✔ 2000 concurrent increments: one hot row 1445 ms vs 16 shards 270 ms (5.4x faster)
▶ "Following" vs "For You"
  ✔ Following: dan's newest low-engagement tweet is on top; For You puts alice's viral one first
▶ Notifications
  ✔ "newbie followed you" pushed to alice's open socket 58 ms later (high priority: immediate)
  ✔ 300 likes -> 1 notification, not 300: "liker2 and 299 others liked your tweet" (low priority: batched)
▶ Search and trends
  ✔ typo "desinging feeds" still finds alice's tweet (fuzzy match)
All 20 checks passed.
```

It passed 3 consecutive runs on one stack, then on a freshly built one.

## Bugs found while building it

1. **A Snowflake generator can't make a "3 days ago" ID.** The feed-gap rebuild asked the generator
   for an ID at a past time. Its backwards-clock guard (correctly) returned a *current* ID, so the
   rebuild would have found nothing. Range bounds now use a pure `idForTime(ms)`.
2. **Digests are per window.** 300 likes can straddle a 5 s digest boundary and arrive as two
   digests. The demo now checks that the digests account for all 300 actors, rather than assuming
   exactly one.

## Simplifications

- One API instance, one region. Media isn't stored; text tweets only (the Instagram project covers
  media).
- The For You "ML model" is a weighted formula over real engagement and affinity signals.
- Events are published after the database write, not through an outbox. A crash in between can drop
  a fan-out, and the feed-gap rebuild heals timelines.
- The sharded counter lives in PostgreSQL rows. In Redis Cluster the same idea spreads one hot key
  over many slots.
