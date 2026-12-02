# Instagram

A runnable implementation of `set2/3-socialmedia/5-Instagram`, with the shared feed material from
`3-socialmediafeed`. The Twitter project is about text and fan-out. This one is about **media**:
- **Upload pipeline:** an upload goes to object storage, then processing makes several sizes and a
  BlurHash, and a CDN serves the results.
- **Ranked feed:** the client loads images according to where each post sits in the viewport.
- **Stories** that expire.
- **Offline recommendations:** suggested accounts and Explore.

| From the notes | Built here as |
|---|---|
| Upload → object storage, async processing (resize, thumbnails) | `POST /media` stores the original in the `uploads` bucket and answers **202 PROCESSING**. A Kafka event goes to 2 FFmpeg workers. Photos become 150 / 640 / 1080 px JPEGs (aspect kept). Videos become 720p + 360p H.264 plus a poster frame. A post can't use media that isn't READY (409). |
| CDN for media | nginx cache in front of the `media` bucket. Variant keys never change, so responses are `immutable` with a 1-year max-age. `X-Cache-Status` shows MISS, then HIT. |
| Progressive loading: BlurHash placeholder | The worker encodes a 4×3-component BlurHash (28 chars) from a 32×24 frame. It's **byte-identical to the reference `blurhash` npm encoder** (checked on random images). It travels inside the feed JSON, so the app paints a placeholder before any image request. |
| Viewport-based loading / prefetch | Each feed item carries `load`: the first 5 are `full`, the next 3 `prefetch` (thumbnail URL only), and the rest `placeholder` (BlurHash only, with no URL until they scroll near) |
| Interest graph (directed follow), mutuals | `follows` with indexes in both directions. The profile shows "Followed by X, Y": people you follow who follow them. |
| Hybrid fan-out | Same as Twitter: post IDs are pushed into `tl:{follower}` (Redis ZSET, capped at 500); celebrities are pulled at read time. The demo threshold is 30 followers. |
| Ranking: P(engage) from engagement, relationship, type, recency | Two stages: candidates come from push ∪ pull, then `0.35 engagement + 0.30 relationship + 0.10 content type (reels > photos) + 0.25 recency`. Relationship is your likes, comments and story views of that author. |
| Likes at scale | Idempotent per user (PostgreSQL primary key). The count is a **sharded Redis counter** (16 keys = 16 cluster slots), so a viral post has no single hot key. |
| Stories (24 h) | `stories:{user}` is a ZSET scored by expiry, plus a key TTL, so nothing needs to clean up. The tray is ordered close friends first, then affinity, then recency, with seen rings. |
| Explore / suggested accounts via ML (matrix factorization) | An **offline batch job** runs MF over follows and likes, then writes `suggest:{user}` and `explore:{user}` to Redis. The request path only reads them. |

## Run it

```bash
docker compose up -d --build     # ~1 min
npm install && npm test          # blurhash, mutuals, ranking, viewport hints, story tray, MF
npm run demo                     # 17 checks, ~1 min (it waits 13 s for stories to expire)
npm run diagram                  # docs/architecture.drawio
docker compose down -v
```

The API is on `:8310` and the CDN on `:8311`; Redis `:6401` is exposed for verification. The demo
needs `ffmpeg` on the host to make its test reel. Demo values are set in `docker-compose.yml`:
- the celebrity threshold is 30 followers;
- the story TTL is 12 s;
- recommendations run hourly, or on demand through `POST /admin/recs/run`.

### Demo output (cold stack)

```
▶ Upload: original -> object storage -> async processing -> 3 sizes + BlurHash -> CDN
  ✔ upload answered 202 PROCESSING at once (90 KB original); posting before processing finishes -> 409 MEDIA_PROCESSING
  ✔ READY after ~850 ms: thumb 150x100, medium 640x426, full 1080x720 (aspect kept)
  ✔ BlurHash "L5PySV3USf}s.nEfbGaKMIWVfQay" (28 chars, travels inside the feed JSON) decodes to average colour rgb(224,118,98) - the photo's is rgb(223,112,93)
  ✔ CDN: MISS then HIT; variants are immutable keys (cache-control: public, max-age=31536000, immutable)
▶ Reels: a video upload is transcoded to 720p + 360p with a poster frame
  ✔ reel 1280x720: 720p + 360p MP4s, a 640x360 poster and a BlurHash
▶ Feed: push for normal accounts, pull for celebrities
  ✔ alice's post was pushed into 4 precomputed feeds (3 followers + her own)
  ✔ star (31 followers, threshold 30): 0 feed writes; bob still sees the post - pulled at read time
▶ Ranked feed + viewport-aware loading
  ✔ the friend's older post ranks first (eve commented + liked -> relationship signal), above 11 newer posts from an account she never engages with
  ✔ page of 10: full full full full full prefetch prefetch prefetch placeholder placeholder -> 5 load full images, 3 prefetch only thumbnails, 2 get only a BlurHash
  ✔ cursor page 2 returns the remaining 2; no duplicates
▶ Viral post: likes on a sharded counter
  ✔ 200 concurrent likes (+1 repeat) counted exactly: 200, spread over 16/16 counter keys
▶ Interest graph: directed follows and mutuals
  ✔ eve's view of alice: "Followed by cat_313b, bob_313b" (people eve follows who follow alice); eve herself doesn't follow her
▶ Stories: ranked tray, then gone after the TTL (12 s in the demo, 24 h in prod)
  ✔ tray: bff > fav > acq (close friend first, then the one viewer interacts with; acq posted most recently)
  ✔ after watching acq's story the ring is marked seen
  ✔ after the TTL the stories expired by themselves (key TTL + score = expiry)
▶ Suggested accounts + Explore: offline matrix factorization, served from Redis
  ✔ newbie follows gym0, gym1 -> suggested gym2 (#2) and gym3 (#1), ahead of every chef (people with similar follows like them)
  ✔ Explore for newbie: 3 posts from suggested accounts, most-liked first (no ML on the request path)
All 17 checks passed.
```

It passed 3 consecutive runs on one stack (each run adds its own users), then on a freshly built one.

## Bugs found while building it

1. **My BlurHash didn't match real BlurHash.** Two details differ from the reference encoder:
   - converting linear to sRGB uses `trunc(x + 0.5)`, not `round`;
   - AC quantization scales by the *largest value*, not the largest magnitude.

   My hashes decoded to the right picture but weren't the strings other clients produce. Both are
   fixed and checked against the `blurhash` npm package.
2. **Plain matrix factorization recommends whatever is popular.** On the shared demo database,
   `user · item` ranked alice (200 likers) and a chef above the gym accounts for a user who follows
   two gyms. Two causes:
   - Popularity leaked into the vectors. A **per-account bias** term now absorbs it.
   - A user with 2 follows has a barely trained vector (cold start).

   Suggestions now rank accounts by similarity to the accounts the user follows. Those vectors are
   well trained, so the ranking is stable across seeds.
3. **The CDN check could pass without proving caching.** The demo fetched every variant (to measure
   its size) before testing the cache, so its "first" request was already a HIT. It now records
   `X-Cache-Status` on the genuinely first request and requires MISS → HIT.

## Simplifications

- One API instance and one region. The "CDN" is one nginx cache, and S3 is s3mock.
- Uploads go through the API. In production the client gets a pre-signed URL and uploads straight to
  object storage.
- Reels get two fixed MP4 renditions, not HLS/DASH ladders; the YouTube and Netflix projects cover
  adaptive streaming.
- The ranking "model" is a weighted formula over real signals. MF is a small SGD in JavaScript, not
  Spark ALS.
- Events are published after the database write (no outbox). A lost `POST_CREATED` means a post is
  missing from pushed feeds, but still on the author's profile.
- The story tray scans followees' story keys; production keeps a per-user "followees with active
  stories" index.
