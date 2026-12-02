# Video Streaming (Netflix-style)

A runnable implementation of the `set2/2-video` Netflix design, with the streaming fundamentals
from `1-VideoStreamingIntro`. The video is real:
- A studio mezzanine is uploaded in resumable parts.
- It is split into chunks that are **transcoded in parallel by FFmpeg workers**, inspected,
  **AES-128 encrypted**, and merged into HLS.
- It is served through an **origin shield and two CDN edges** with signed URLs.
- A headless player fetches a **dynamic, per-user manifest**, gets the key from the **license
  server**, downloads the real encrypted segments from the edge, decrypts them, and switches quality
  with **ABR**.

| The design | Built here as |
|---|---|
| Control plane: auth, users, catalog, search, recommendations, playback | `api`, `playback`, `recommendations` services behind an nginx "Zuul" gateway |
| Upload → S3 → Kafka → FFmpeg workers → 240p–1080p → segments → S3 | Resumable multipart **upload** → **orchestrator** ("Archer": probe, split into 8 s chunks, task DAG, merge) → **3 encoders** (chunk × rung, audio per language, thumbnails) → inspection → encryption → object storage |
| CDN + origin, "backend not in the video path" | Object storage → **origin shield** (nginx cache) → **edges `blr` and `mum`** (nginx cache plus `secure_link`). The backend only issues manifests and keys. |
| HLS, chunked streaming, ABR, buffering | 4 s HLS segments, 4-rung ladder plus 2 audio languages plus WebVTT subtitles; a throughput- and buffer-based ABR player |
| DRM: Client → License Server → key → playback | Segments encrypted at rest (AES-128-CBC, per-title key). Keys are **envelope-encrypted** (AES-256-GCM, with a KEK). The license server gives out the key only for a **live playback session**. |
| Dynamic manifest generation (plan, device, language) | The master playlist is built per session: only entitled renditions (plan × device), and audio and subtitle defaults from the profile's languages. Media playlists carry **signed, expiring** edge URLs. |
| Open Connect (ISP caches, off-peak pre-positioning) | **Prefill job** pushes a title through every edge before launch; the first viewer gets 100% cache hits. |
| QoE telemetry → reroute users | Heartbeats carry played and rebuffer ms per edge. A QoE worker flags a **degraded** edge; edge health checks flag a **down** one. Playback **steers new sessions** away from both. |
| `content_availability` (geo licensing) | Licensing windows per country: **451** outside them. A window job re-indexes titles as windows open, so search follows. |
| Watch history / resume (Cassandra) | `viewing_state` in Cassandra, written **last-write-wins by the device clock** (`USING TIMESTAMP`). Pause on the TV, resume on the phone; late events can't rewind. |
| Recommendations: history, behaviour, trends | Streaming models in Redis: **trending** (hourly buckets, decaying weights), **co-watch** ("because you watched"), **taste** (genre affinity, also used by search) |
| Zuul + Hystrix (browse survives a dead recommendation service) | The browse page calls recommendations through a **circuit breaker** with a popular-titles fallback |
| Elasticsearch: full text, autocomplete, fuzzy, popularity + personalization | `search_as_you_type`, fuzzy multi-match, `function_score` (popularity × taste), filtered by licensed country and maturity |
| EVCache for title metadata; Redis for sessions and trending | Cache-aside `video:{id}`, profile session cache, stream-slot ZSETs, models |
| Plans | BASIC 480p / 1 screen, STANDARD 720p / 2, PREMIUM 1080p / 4. 1080p stands in for 4K; the ladder is configurable. |

## Architecture

```
                         ┌────────── control plane ──────────────────────────────────────────────┐
 app ──► Zuul gateway ───┤ /api      API: auth · profiles · catalog(Redis) · search(ES) · browse  │
 (TV/    GeoIP, limits   │                 └─ circuit breaker ─► Recommendations (Redis models)  │
  phone)                 │ /playback Playback: plan/screens/geo/maturity → session → edge choice  │
   │                     │           → dynamic master.m3u8 → media playlists (signed edge URLs)   │
   │  key (live session)◄┤           → LICENSE server (content key, unwrapped with the KEK)       │
   │                     │ /upload   Upload: multipart parts streamed into S3                      │
   │                     └────────────────────────────────────────────────────────────────────────┘
   │  segments (HTTP)        Kafka: media-uploaded · encode-tasks · encode-results · catalog-events · playback-events
   ▼                              │                    │                       │                 │
 CDN edges blr / mum ◄─ prefill ── jobs           orchestrator ◄─ results ─ encoders ×3      indexer → ES
 (secure_link, cache)   (Open Connect)            split · DAG · lease        FFmpeg · inspect  history → Cassandra
   │ miss                                         sweeper · merge            encrypt · upload  qoe → edge:degraded
   ▼                                                                              │            recs updater
 origin shield (cache) ── miss ──► object storage: mezzanine/  media/{id}/v|a|subs|img  ◄────┘
```

`npm run diagram` regenerates [`docs/architecture.drawio`](docs/architecture.drawio).

## Key design decisions

**Chunked parallel encoding that stitches seamlessly.** The orchestrator splits the mezzanine on
keyframes into 8 s chunks with a stream copy, which is lossless and fast. Each (chunk × rung) is
an independent task, so 23 tasks for a 40 s title run on 3 encoders: about 90 s of encoding
finishes in about 45 s of wall time. Getting the seams right took two decisions, both found by
prototyping (see *Bugs found*):
- **No B-frames and a fixed GOP.** Encoding a chunk with B-frames adds 2 frames of reorder delay
  to its timestamps. Chunks then overlap by 80 ms and players see corrupt packets at every boundary.
  With `-bf 0`, `-g 50` and `-output_ts_offset <chunk start>`, segments from different machines
  continue each other exactly.
- **Audio is encoded once per language for the whole title**, as separate HLS audio tracks. Chunked
  AAC encoding adds encoder priming at every chunk, which produces clicks and overlaps. Separate
  tracks are also how dubbed languages are offered.

**Encoders are cattle.** A task is *leased* with a conditional update, so a redelivered task is
never encoded twice at once. If an encoder dies holding a task, the lease expires and the
orchestrator's sweeper re-queues it, up to 3 attempts. The demo arms a chaos flag: an encoder calls
`process.exit(1)` mid-task, and the title still becomes READY with that task on attempt 2.
**Inspection** (ffprobe) rejects outputs with the wrong codec or resolution, or missing frames,
before anything is published.

**The backend is never in the video path.** Playback returns URLs. Bytes come from the edge, which
fills from the origin shield, which reads object storage once per object. When `mum` misses a
segment that `blr` already pulled, it is an origin HIT. The edge cache key ignores the token, so
one copy serves every viewer.

**Protection is layered:**

| Layer | Mechanism |
|---|---|
| Segments | Ciphertext at rest and on the CDN |
| Content key | Stored wrapped by a KEK |
| Manifest URLs | HMAC-signed per session |
| Segment URLs | `secure_link`-signed per path with an expiry: an edited URL gets **403**, an expired one **410** |
| License server | Key only while the session holds a screen; rate-limited |
| Entitlement | Checked **server-side** on every playlist: a BASIC user editing the URL to `v/1080p.m3u8` gets **403**, not 1080p |

Production uses Widevine, FairPlay or PlayReady for the key exchange. The flow is the same.

**Entitlement happens once, at `/play`.**
- Maturity is checked against the profile.
- The licensing window is checked for the viewer's *current* country (451).
- The plan's screen limit is an atomic Lua check-and-add on a ZSET of session → last heartbeat.
  Silent streams expire after 30 s in the demo, 90 s in production.
- Resolution is the plan maximum × the device maximum.
- The edge is the region's own, unless that edge is down or QoE-degraded.

**Resume is last-write-wins by when it happened, not when it arrived.** Heartbeats go through Kafka
into Cassandra with `USING TIMESTAMP <device clock>`. A late "position 4 s" event from the TV,
arriving after the phone wrote 26 s, loses.

**Graceful degradation.** `/browse` calls the recommendation service with a 500 ms timeout through
a breaker:
- CLOSED → OPEN after 3 failures, then fail fast for 5 s.
- HALF_OPEN with one trial call, then back to CLOSED.
- The fallback is a cached "Popular on Netflix" row.

In the demo the service is stopped: 6 page loads all return 200, and latency drops from about
500 ms to about 5 ms once the breaker opens. When it is started again, personalised rows return
by themselves.

## Run it

```bash
docker compose up -d --build     # ~1.5 min: Cassandra + Elasticsearch start, then the 4 seed titles encode
npm install && npm test          # rules: plans, windows, URL signing, key envelope, manifests, steering, ABR, trending
npm run demo                     # end-to-end: 42 checks, ~3.5 min (needs ffmpeg locally, else renders in a container)
npm run diagram
docker compose down -v
```

Ports: `8090` gateway, `8091` edge blr, `8092` edge mum, `5441` PostgreSQL (the demo verifies with
it), `6392` Redis. Demo timings are set in `docker-compose.yml`: task lease 20 s, stream heartbeat
timeout 30 s, breaker open 5 s.

### Demo output (abridged, one run)

```
▶ Studio upload: resumable multipart upload of the mezzanine straight into object storage
    mezzanine 31.5 MB (1080p, 40 s, audio en+hi) -> 7 parts of 5 MB
  ✔ connection drops in part 3 (truncated part refused); completing early -> 409; server says resume from parts 3,4,5,6,7
▶ Encoding pipeline: split -> parallel chunk encodes -> inspection -> encrypt -> merge (one encoder crashes mid-task)
    5 chunks x 4 rungs (240p, 480p, 720p, 1080p) + 2 audio + 1 thumbs = 23 tasks
  ✔ tasks ran in parallel on 3 encoders: 91.3 s of encoding finished in 45.0 s wall
  ✔ encoder crashed holding VIDEO:2:1080p: lease expired, re-queued, done on attempt 2
  ✔ merged tracks, each 40 s: a:en 11 seg 0.7 MB | a:hi 11 seg 0.7 MB | v:1080p 10 seg 25.8 MB | v:240p 10 seg 2.1 MB | ...
▶ Playback: entitlement -> dynamic manifest -> license -> encrypted segments from the edge, ABR
  ✔ PREMIUM on a TV: 4 renditions; Asha prefers Hindi -> default audio "hi"; subtitles en/hi/es
    renditions per segment: 240p → 480p → 480p → 480p → 480p → 720p → 1080p → 1080p → 480p → 720p
  ✔ ABR: fast start at 240p, climbs to 1080p, steps down to 480p in the congestion dip, recovers (5 switches)
  ✔ all 10 video + audio segments decrypted to valid MPEG-TS; rebuffering 0.00 s
  ✔ startup (manifest + license + first segments) 27 ms (< 2 s target)
▶ Content protection
  ✔ tampered signature, or a signed URL edited to another file -> 403 at the edge
  ✔ after the session ends, the license server refuses the key (410)
▶ Plans and devices
  ✔ BASIC: manifest offers only 240p/480p; requesting the 1080p playlist directly -> 403 (enforced server-side)
  ✔ BASIC = 1 screen: second device refused ("your BASIC plan allows 1 screen(s) at a time", active: phone)
▶ Licensing windows
  ✔ not yet licensed in the US: play -> 451 (GEO_BLOCKED), and absent from US search
  ✔ the US window opened: playable, and re-indexed into US search by the window job
▶ CDN
  ✔ edge mum misses a segment blr already pulled -> origin shield HIT: object storage read once per object, not once per edge
  ✔ after the prefill, the very first viewer on edge mum gets 10/10 segments from cache
▶ Resume across devices
  ✔ paused on the TV at 26 s; the phone resumes at 26 s - the late, older event (4 s) did not rewind it
▶ Recommendations
  ✔ "Because you watched": 4 members who watched Midnight Signal e407 also watched "Neon Monsoon" -> ranked #1
▶ Recommendation service down -> circuit breaker -> browse page still works
  ✔ 6 page loads all 200 with a fallback row; breaker OPEN after 3 failures; latencies 520/505/503/7/4/5 ms (later ones fail fast)
▶ QoE telemetry -> degraded edge
  ✔ players on mum report 32% rebuffering -> mum DEGRADED -> next west session goes to blr
  ✔ edge blr goes dark -> health check marks it DOWN -> south viewers are served by mum (degraded beats down)
All 42 checks passed.
```

The demo is re-runnable: it passed 3 consecutive runs on one stack, then again on a freshly built
stack. 16 simulated members watch in the background throughout, in taste clusters, so trending,
co-watch and QoE data are live.

## Bugs found while building it

1. **Chunk seams were corrupt.** The first prototype encoded chunks with x264 defaults, and FFmpeg
   reported `Packet corrupt` at every chunk boundary. B-frame reorder delay shifted each chunk's
   timestamps by 2 frames, so consecutive chunks overlapped by 80 ms. Fixed with `-bf 0` and a
   fixed GOP, verified by decoding a stitched 40 s playlist cleanly (1,001 frames).
2. **Audio clicked at seams.** Per-chunk AAC encoding adds priming at every chunk. Audio is now one
   task per language over the whole title.
3. **The trending score overflowed.** The classic trick of incrementing by `2^((t − t0)/halfLife)`
   overflows a double after about 1,024 half-lives (about 8 months at 6 h), and every score becomes
   `Infinity`. The unit test caught it. Replaced with hourly buckets combined using decaying
   weights in `ZUNIONSTORE`.
4. **The pipeline never started.** Init published `MEDIA_UPLOADED` before the orchestrator's Kafka
   consumer group existed, and a new group starts at the *latest* offset, so the events were
   skipped silently. Every consumer now subscribes with `fromBeginning` (which only applies to a
   new group).
5. **The gateway config rejected a regex.** nginx needs `{2}` quoted inside `map`.
6. **The ABR test passed for the wrong reason, then stalled.** The headless player downloaded as fast
   as it could, so its simulated clock never reached the congestion dip; it had "stepped down" only
   on paper. With a 12 s buffer cap the dip was real, and the smoothed throughput estimate lagged:
   a 720p segment downloaded during a crash to 0.9 Mbit/s caused an 11 s stall. Now the estimate is
   `min(EWMA, last sample)` and the dip is a realistic 2 Mbit/s, giving no stall. Real players also
   abort a segment mid-download, which isn't modelled.
7. **The test mezzanine was too easy to compress.** The simple `testsrc` pattern encoded at a
   quarter of the target bitrate (7 MB), which was too small to demonstrate a multi-part resume.
   The demo uses the more detailed `testsrc2` (31 MB, 7 parts).

## Not implemented / simplifications

- **H.264 only, top rung 1080p** (the "4K" tier). No per-title ladders, AV1/VP9/HEVC, HDR or
  quality metrics such as VMAF. Inspection checks codec, resolution and duration.
- **HLS AES-128 "clear key" instead of Widevine, FairPlay or PlayReady.** The license server
  hands out the raw key to an authorized session. Real DRM wraps it for a device's secure hardware.
- **Object storage is `adobe/s3mock`.** S3-compatible, with multipart; MinIO's Docker Hub image is
  no longer published.
- **One region.** No global traffic manager or active-active database replication. Edges are steered
  by region (simulated GeoIP header) and health.
- **The seed catalog shares 4 encoded assets** across 120 titles, so the catalog is realistic
  without encoding 120 files. The demo's own titles are uploaded and encoded end to end.
- **The QoE aggregator is a single instance** with in-memory windows. Recommendation models are
  simple counters; there's no learned ranking.
- **Live streaming** (RTMP ingest, sliding-window playlists, LL-HLS) is covered in the notes but
  not built; this is VOD.
