# Video Platform (YouTube-style)

A runnable implementation of the `set2/2-video` YouTube design. Every path in the notes runs for
real:
- **Uploads** go straight into object storage with a pre-signed URL. A storage event starts the
  pipeline, which **deduplicates** (exact SHA-256 plus a perceptual fingerprint, "Content ID") before
  spending any CPU, then **transcodes in parallel** with FFmpeg.
- **Delivery is tiered:** hot videos are pushed to every edge, while the long tail is served by the
  origin on demand.
- **Live streams** come in over **RTMP**, are transcoded in real time into 2 s HLS segments with a
  sliding-window playlist, and become replays when they end.
- **Viral load** is absorbed by **distributed counters** and **replicated hot-key caches**.

| From the notes | Built here as |
|---|---|
| Pre-signed upload: Client → Backend → signed URL → S3 → event → Kafka → encoding | `POST /uploads` returns a **signed, expiring PUT URL for exactly one key**, checked by an nginx storage gateway (`secure_link`). The client PUTs the file into object storage, and no API server touches the bytes. A storage-event bridge emits `ObjectCreated` to Kafka (S3 event notifications), and the orchestrator takes it from there. |
| Transcoding with distributed workers, scaling with uploads | 4 rungs (240p–720p, H.264 + AAC, 4 s HLS) plus a storyboard per asset. **3 encoders pull tasks from a PostgreSQL queue** (`FOR UPDATE SKIP LOCKED` + `LISTEN/NOTIFY`), leases re-claim a crashed worker's task, and attempts are capped. |
| Video deduplication (hash / fingerprint, reuse transcodes) | **SHA-256** catches exact re-uploads. A **perceptual fingerprint** (16×9 grayscale thumbnail every 2 s, mean absolute difference) catches re-encoded or rescaled copies. Both point the new video at the existing asset: no CPU, no storage. Duplicates stay playable but aren't surfaced in search. |
| Thumbnails & sprites (the small-file problem) | The storyboard is **one sprite JPEG plus a WebVTT** of `#xywh` tile offsets: one request instead of one per thumbnail. A poster is generated too. |
| CDN tiers: edge PoPs / GGC, hot pushed to every edge, long tail from origin | Object storage → **origin tier** (nginx cache) → **edges `in` and `us`**. `/play` returns an **edge URL only for hot videos**, which the counter service promotes at ≥ N views/hour and pushes through every edge *before* switching playback to them. Long-tail videos are served by the origin. |
| View count service (heavy hitter): local counting → aggregate every 1–5 s → batch DB update, read-through cache | **Two-level aggregation.** Each API instance counts in memory and flushes one message per second. The aggregator does `INCRBY` in Redis (what users see) and one **batched `UPDATE … FROM unnest()`** every 2 s. Views are deduplicated per viewer per hour. **451 view requests → 2 SQL statements.** |
| Hot metadata, CDC to Elasticsearch and Redis, replicate hot keys across cache nodes | Read path: **L1 in-process (1 s) → L2 Redis with 4 replicated keys → PostgreSQL, single-flight**. Writes go through the outbox → Kafka → indexer, which re-indexes ES, deletes every replica, and pub/sub-invalidates each API's L1. **2000 concurrent reads right after an edit → 2 DB reads**, and every reader sees the new title. |
| Live: RTMP ingest, real-time transcode, 2–5 s chunks, updating `live.m3u8`, CDN | Each stream gets an RTMP slot. A **TCP proxy checks the stream key** (it parses the AMF0 `publish` command; FFmpeg's listener doesn't check keys) in front of an **FFmpeg RTMP listener** (ultrafast, zerolatency, 480p + 240p, 2 s segments). A sync loop publishes a **6-segment sliding window**. Edges **micro-cache the playlist for 1 s with request collapsing**. On stop, a full `replay.m3u8` turns the stream into a VOD. |
| Comments | Threaded (`parent_id`, reply counts), **keyset pagination** (`comment_id < cursor`), per-user rate limit, count kept with the other counters |
| Like, subscribe, notifications/feeds | Likes are idempotent per user and go through the same counter pipeline. The **subscription feed uses hybrid fan-out**: small channels push into subscriber inboxes on write, big channels are pulled on read. |
| Search (Elasticsearch) | `search_as_you_type` autocomplete, fuzzy matching, ranking = text match × log(views) × recency (Gaussian decay) |
| Recommendations: watch history, similar users | **Up next** = co-watch ("viewers of this video also watched", from per-viewer history pairs), then `more_like_this`. **Trending** = hourly buckets with decaying weights. |

## Architecture

```
 creator ── PUT (signed URL) ──► storage gateway ──► object storage ◄──── list ──── storage-events ──► Kafka storage-events
    │                                                    ▲   ▲                                             │
    └── RTMP ──► live ingest (key check → ffmpeg → 2 s HLS)  │   │ HLS, sprites                    orchestrator: sha256 / fingerprint
                 sliding live.m3u8 → replay.m3u8 ────────────┘   └──────── encoders ×3 ◄── claim ── task queue (PostgreSQL)
 viewer ── API gateway ──► API ×2: /play (tier) · videos (L1 → Redis×4 → PG) · views/likes (in-memory → Kafka)
    │                       comments · feed (inbox ∪ pulled) · search (ES) · up next · trending · live
    │                                │ outbox / deltas
    │                     Kafka: catalog-events · engagement · live-events
    │                                ├─ counters: Redis INCRBY + batched UPDATE, trending, co-watch, HOT → edge push
    │                                ├─ indexer (CDC): ES + cache invalidation      ├─ fanout: inbox rows (small channels)
    │                                └─ jobs: outbox relay, push hot assets through every edge
    ├── hot video / live ──► edge PoP (in, us) ── miss ──► origin tier ── miss ──► object storage
    └── long-tail video ─────────────────────────────────► origin tier
```

`npm run diagram` regenerates [`docs/architecture.drawio`](docs/architecture.drawio).

## Run it

```bash
docker compose up -d --build     # ~1.5 min: Elasticsearch, then 9 seed uploads go through the pipeline
npm install && npm test          # rules: signed paths, fingerprint, live playlists, storyboard, RTMP key parser, feed merge
npm run demo                     # end-to-end, 33 checks, ~2.5 min - needs ffmpeg on the host (test videos + RTMP streamer)
npm run diagram
docker compose down -v
```

| Port | Service |
|---|---|
| `8190` | API gateway |
| `8193` | Storage gateway (uploads) |
| `8194` | Origin tier |
| `8191` / `8192` | Edges `in` / `us` |
| `1935`–`1937` | RTMP ingest slots |
| `5442` / `6393` | PostgreSQL / Redis |

Demo thresholds are set in `docker-compose.yml`: hot at 300 views per hour, and fan-out on read
above 5 subscribers.

### Demo output (abridged, one run)

```
▶ Creator upload: pre-signed URL -> straight into object storage -> storage event -> pipeline
  ✔ the signed URL works for exactly one object key, method PUT, until it expires (403 / 410 / 403)
  ✔ PUT 15.5 MB directly to storage in 141 ms - no API server handled the bytes
  ✔ storage event -> fingerprint -> 240p/360p/480p/720p + storyboard on 3 encoders in parallel; READY 10 s after the upload
▶ Deduplication
  ✔ byte-identical re-upload: SHA-256 match -> points at the existing encodes, nothing transcoded
  ✔ re-encoded 720p copy (different bytes): perceptual fingerprint similarity 1 -> reuses the original's encodes
  ✔ same length, same test pattern, different content -> NOT a duplicate (own asset, encoded)
▶ Playback of a new (long-tail) video: served by the origin tier
  ✔ storyboard: 10 scrub thumbnails = ONE sprite image + offsets (storyboard.jpg#xywh=480,0,160,90) -> 1 request instead of 10
▶ Going viral: 400 viewers at once (+ one refreshing 50x)
  ✔ the refresher is counted once (one view per viewer per video per hour)
  ✔ PostgreSQL row = 401: 451 requests reached it as 2 batched UPDATE(s) (API pre-aggregation -> Kafka -> aggregator)
▶ Hot video
  ✔ >= 300 views/hour -> hot -> pushed to edges in + us; first viewers in America and Asia get 5/5 edge HITs
  ✔ the long-tail video next to it still comes from the origin (edge caches kept for hot content)
▶ Hot metadata: 2000 concurrent reads of the viral video right after an edit
  ✔ every one of the 2000 readers sees the edited title (CDC invalidated Redis replicas + both APIs' L1)
  ✔ 2000 concurrent reads on a cold key -> 2 PostgreSQL read(s) (single-flight per API instance); {"DB":2,"L1":1994,"L2:replica":4}
  ✔ hot key in Redis is replicated x4: L2 reads spread over replica1=12, replica0=3, replica2=11, replica3=13
▶ Likes and comments
  ✔ 30 likes, one double-tap ignored, 5 unlikes -> 25
  ✔ 45 comments paged 20 + 20 + 5 with a keyset cursor; creator reply threaded; comment_count 45
▶ Live streaming: RTMP ingest -> real-time transcode -> sliding-window HLS via the edges
  ✔ a publisher with the wrong stream key is cut off at ingest (listener re-armed)
  ✔ streamer connected; first 2 s segment transcoded and published 3.5 s after the push started
  ✔ subscriber feed: Tara's upload via inbox (fan-out on write) (3 subscribers); Zoe's live via pulled (fan-out on read) (7 > limit 5, no inbox rows written)
  ✔ 40 viewers, 10 s each: every new segment fetched and valid; window slides, never more than 6 segments
  ✔ live playlist micro-caching + request collapsing: 400 viewer polls in 10 s -> 6 refreshes past the edge
  ✔ live latency (newest playable media vs. real time since the streamer started): 1.6-5.2 s
  ✔ stopped -> "Speedrun night 3218" is now an on-demand replay: 20 s of video (streamed 21 s), every segment kept
All 33 checks passed.
```

## Bugs found while building it

1. **The perceptual hash couldn't tell different videos apart.** The first fingerprint was an 8×8
   dHash. It keeps only the left/right *brightness order* of neighbouring pixels, and two test videos
   with differently placed boxes hashed **identically** (every frame `1818…`). Measured instead:
   16×9 thumbnails differ by a mean absolute difference of about 2.4 for a re-encode and about 11 for
   different content, so the threshold is 6.
2. **Kafka made a poor work queue.** Encode tasks were partitioned by key; in one run all 5 tasks of
   an upload hashed onto partitions owned by one encoder, which ran them back to back while the
   other two sat idle. Long, uneven jobs need *pull* semantics, so encoders now claim from a
   PostgreSQL queue with `SKIP LOCKED`, woken by `NOTIFY`.
3. **Hot videos never switched to the edges.** The counter service flipped `hot = true` in
   PostgreSQL, but the replicated metadata cache (5 min TTL) still said `false`. Now the edge-push
   job emits `VIDEO_PROMOTED` after the push completes, and the indexer invalidates every cache layer
   at that moment. That order also means edges are full *before* playback points at them.
4. **The comment count read 0.** Comments updated PostgreSQL, but the count was served from cached
   metadata. It now lives next to views and likes as a monotonic Redis counter.
5. **A co-watch race lost "up next" pairs.** A viewer's two views can reach different API
   instances, then different Kafka messages processed concurrently. Both read an empty history and
   no pair was recorded. The read-pair-append step is now one atomic Lua script.
6. **The live latency measurement went negative.** It first compared against FFmpeg's
   `PROGRAM-DATE-TIME`, which isn't a capture clock. It now measures how far the newest playable
   media trails real time since the streamer started.
7. **Request collapsing was over-reported.** With `proxy_cache_background_update`, refreshes appear
   as `STALE`, not `MISS`/`EXPIRED`, so the first count claimed "1 upstream request in 10 s". The
   honest count is about 1 per second however many viewers there are (6 for 400 polls in one run).
8. **FFmpeg's RTMP listener accepts any stream key.** Verified with a wrong key. The ingest now
   fronts it with a proxy that parses the AMF0 `publish` command (unit-tested, and checked against
   real FFmpeg traffic) and re-arms the listener after a rejected publisher.
9. **Demo-only issues:** repeated runs produced identical test videos, which were then (correctly)
   deduplicated; subscribers followed *after* an upload don't get it in their inbox (correct fan-out
   on write); and suggestion and search checks were crowded out by earlier runs' titles.

## Not implemented / simplifications

- **Object storage is `adobe/s3mock`.** It has no event notifications, so a bridge lists the bucket
  for `ObjectCreated`. With S3 these are bucket notifications. Signature checks live in the
  storage gateway because s3mock ignores signatures.
- **One region.** "Sharding by region" would be one copy of this stack per region, with region-keyed
  routing. The 2 edges stand in for a PoP fleet, and region is a test header (GeoIP stand-in).
- **H.264 up to 720p, 4 rungs. No AV1/VP9, DASH or low-latency HLS.** Live is standard HLS with 2 s
  segments, giving about 2–5 s behind real time here.
- **Content ID is duplicate detection only.** There are no rights-holder claims, monetization or
  blocking. Fingerprints are compared against assets of similar length; a real system indexes them
  (LSH).
- **One live ingest box with 3 slots.** Production runs a fleet behind an RTMP load balancer. A live
  stream can't resume after an ingest restart.
- **Recommendations are counting models** (co-watch, trending, `more_like_this`), with no learned
  ranking. View-count fraud handling is the per-viewer hourly dedup only.
