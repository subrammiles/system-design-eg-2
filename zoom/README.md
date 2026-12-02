# Video Conferencing (Zoom-style)

A runnable implementation of the `set2/2-video` Zoom design, built around a real media plane.
Clients send **real VP8 video and Opus audio** as RTP over UDP. **SFU** media servers forward the
packets **without decoding them**: a receiver's frames are bit-identical to the sender's encoded
frames, and FFmpeg decodes them.

Everything the notes list around that path is built and exercised:
- **Connection setup:** signaling, STUN with ICE connectivity checks, and a TURN fallback.
- **Media control:** RTCP feedback (NACK, PLI, REMB, RR), simulcast with keyframe-aligned layer
  switching, jitter buffers and congestion control.
- **Rooms:** active speaker, last-N, screen share and chat.
- **Infrastructure:** geo-routed SFUs that cascade between regions, end-to-end encryption,
  server-side recording, and SFU failover.

| From the notes | Built here as |
|---|---|
| Client: capture, encode (VP8 / Opus), send via WebRTC | `MeetingClient` (`src/shared/client.js`) streams pre-encoded VP8 (**3 simulcast layers**: 180p / 360p / 720p, key frames aligned) and Opus (20 ms frames) as RTP (RFC 3550, VP8 payload RFC 7741). A network emulator adds delay, jitter, loss, a bandwidth bottleneck or blocked UDP. |
| Signaling server (WebSocket): session setup, discovery, SDP exchange | `src/signaling`: meeting creation and **passcode** join, capability **offer/answer** (codec intersection), SFU assignment **by region**, ICE credentials, SSRC allocation, rosters, chat, mute and screen events, **E2EE key relay** and **failover** |
| SFU: receives streams, forwards without decoding | `src/sfu`: one UDP port (demuxed per RFC 7983), ICE-lite with STUN **MESSAGE-INTEGRITY**. It rewrites only RTP SSRC, sequence and timestamp. Per subscriber it chooses a simulcast layer and **switches only at a key frame**; it applies **last-N** video and loudest-3 audio, serves NACKs from a **packet cache**, relays PLIs, and detects the dominant speaker from the RFC 6464 **audio level**. |
| STUN (public IP) / TURN (relay) | STUN server (RFC 5389). From the host, it reports the Docker NAT address (`172.x`), not `127.0.0.1`. A **TURN-style relay over TCP** is used when ICE over UDP fails. |
| UDP, RTP packets, audio every 20 ms, video split into packets | Exactly that: MTU-sized VP8 packets, marker bit on the last packet of a frame, Opus every 20 ms |
| Simulcast + real-time adaptive bitrate (loss, latency, jitter) | Receivers run a **GCC-style estimator** (loss-based, plus a delay-trend overuse signal, probing, a 3 s hold, and gentle increases near capacity) and send **REMB**. The SFU picks layers to fit, and **pauses the least relevant videos** if even 180p doesn't fit. |
| Jitter buffer, failure handling, reconnect, TURN fallback | Adaptive jitter buffer (reorders, waits for retransmissions, gives up on lateness). **Video losses are NACKed, audio losses concealed.** Undecodable video triggers a PLI. SFU crashes cause **migration**. |
| Scaling: 1 upstream per user, multiple SFUs, nearest data centre, regional clusters | SFU fan-out; `sfu-asia` and `sfu-us` with geo routing. When a meeting spans regions, SFUs **cascade**: one copy of each publisher's packets crosses between them, then fans out locally. |
| Security: SRTP/DTLS, E2EE, meeting IDs + passwords | Passcodes (scrypt). **E2EE**: the host seals the meeting key to each participant's X25519 key; payloads are AES-GCM encrypted by senders, with the VP8 routing bytes left clear for the SFU. Servers relay ciphertext only, and cloud recording is refused. |
| Recording: server-side | A recorder joins as a hidden participant, receives every participant's **top layer** plus audio, and pipes the RTP into FFmpeg (SDP input), producing per-participant **WebM (VP8 + Opus)** with no transcoding |

## Architecture

```
            WS: join (offer/answer), chat, roster, keys        heartbeats, rosters, events
 client ───────────────────────────────► signaling ─────────────────► Redis ◄──────── SFUs
   │  STUN ──► stun (what's my public address?)                         │
   │  ICE check (STUN + MESSAGE-INTEGRITY) ┐                            PostgreSQL: meetings, chat, recordings
   │  RTP VP8 x3 layers + Opus ──────────► SFU asia (UDP :10000) ──── cascade ───► SFU us (UDP :10001)
   │◄─ one layer per stream, rewritten ───┘ │  ▲                                    │
   │   RTCP NACK / PLI / REMB / RR ────────►┘  └── recorder (hidden participant) ─► FFmpeg ─► WebM
   └─ UDP blocked? ── TCP ──► TURN relay ──UDP──► SFU
```

`npm run diagram` regenerates [`docs/architecture.drawio`](docs/architecture.drawio).

## Run it

```bash
docker compose up -d --build
npm install && npm test        # RTP/RTCP, STUN integrity, VP8 descriptor, E2EE, layer choice, last-N, rewriter, estimator, jitter buffer
npm run demo                   # end-to-end: 27 checks, ~2.5 min - needs ffmpeg locally (media assets + decoding checks)
npm run diagram
docker compose down -v
```

| Port | Service |
|---|---|
| `8290` | Signaling (HTTP + WebSocket) |
| UDP `10000` / `10001` | SFUs asia / us (stats on `8291` / `8292`) |
| UDP `3478` | STUN |
| TCP `3479` | TURN relay |
| `5443` | PostgreSQL |

### Demo output (one run)

```
▶ Join: passcode, codec negotiation ("offer/answer"), STUN, ICE connectivity check
  ✔ client offering only H.264 -> "server supports VP8/opus"
  ✔ STUN: Alice bound to 127.0.0.1 but the internet sees her as 172.19.0.1:51147 (NAT) - server-reflexive candidate
  ✔ ICE check with MESSAGE-INTEGRITY answered by sfu-asia -> media over UDP; join took 263 ms
▶ 1:1 call: VP8 simulcast + Opus over RTP/UDP through the SFU (40 ms +-10 ms each way)
  ✔ audio latency p50 90 ms / p95 97 ms + 20 ms jitter buffer = 117 ms mouth-to-ear (< 300 ms)
  ✔ Bob's 182 received frames decode with FFmpeg, and each is BIT-IDENTICAL to an encoded source frame: the SFU forwards, it never transcodes
▶ Simulcast
    last 5 s - Carol<-Alice: 100% 180p, Carol<-Bob: 100% 180p, Bob<-Alice: 100% 720p
  ✔ Carol behind a 700 kbit/s link watches both videos at 180p (estimate 714 kbit/s); Bob on a good link gets Alice at 720p
  ✔ link improves -> estimate probes up -> SFU switches her to 360p at a key frame (0 undecodable frames)
▶ Packet loss and jitter
  ✔ 5% loss: 13/13 lost video packets recovered by NACK from the SFU's packet cache (no round trip to the sender)
  ✔ lost audio is NOT retransmitted (16 packets concealed): a late voice packet is worse than a missing one
  ✔ 60 ms jitter: 33 packets arrived out of order; jitter buffer adapted its delay to 133 ms (Bob: 10 ms)
▶ Cloud recording
  ✔ 4 WebM files, each VP8 1280x720 (top simulcast layer, even for Carol's low-bandwidth view) + Opus
▶ Big meeting (9 people)
  ✔ P8 receives video from 4 of 8 others (last-N = 4) - not all 8
  ✔ P7 starts talking -> SFU detects the dominant speaker (RTP audio level) -> signaling announces it -> P7's video starts flowing to P8
  ✔ P5 shares the screen -> forwarded to everyone regardless of last-N
▶ UDP blocked by a firewall
  ✔ Erin connected via TURN over TCP; receiving Alice: 124 frames, 213 audio packets
▶ Global
  ✔ Priya (asia) -> sfu-asia; Sam, Tom, Uma (us) -> sfu-us
  ✔ cascade: one copy of each of Priya's packets crosses to sfu-us, not one per US viewer
▶ End-to-end encryption
  ✔ a member without the key gets only ciphertext (368 undecryptable packets) - exactly what the SFU and signaling see
  ✔ cloud recording refused: "end-to-end encrypted meetings cannot be recorded in the cloud"
▶ Media server failure
  ✔ sfu-us killed -> signaling saw its heartbeat stop -> Sam, Tom, Uma redid ICE with sfu-asia -> video resumed 4.7 s after the crash
All 27 checks passed.
```

The demo passed 3 consecutive runs on one stack, then on a freshly built one.

## Bugs found while building it

These are the real-time media problems that only show up with real packets.

1. **Packets were lost on a perfect network.** The SFU NACKed 275 packets with no impairment: a key
   frame's burst across 3 simulcast layers overflowed the default UDP socket buffers (~200 KB) while
   JavaScript was busy. Media servers need large buffers, so the SFU and clients now use 8 MB / 4 MB.
2. **The receiver could never discover headroom.** The first estimator was capped at "what I
   received". While the SFU sent the low layer, the estimate could never justify a higher one, so
   everyone sat at 180p on a perfect link. It now probes up (the layer switch *is* the probe), and
   creeps near the capacity found at the last overuse, which stops the oscillation that remained.
3. **Jitter was mistaken for congestion.** Comparing delay to the lowest sample ever seen turned
   60 ms of random jitter into "overuse" and pushed receivers down to 180p. GCC watches the delay
   *trend*, so the baseline is now the minimum of recent half-second averages.
4. **The SFU waited for a layer that didn't exist.** The crowd publishers send only 180p, but
   subscribers' targets came from bandwidth alone. The SFU waited forever for a 720p key frame, and
   the active speaker's video never appeared. It now tracks which layers each publisher really sends.
5. **Even the lowest layer could exceed a link.** The 180p encodes really run at 220 kbit/s, not the
   150 targeted, so two of them overflowed a 450 kbit/s link and nothing decoded. The SFU now pauses
   the least relevant videos when the floor doesn't fit, and the config carries the measured bitrates.
6. **The "encoder" stalled on PLI.** Jumping to the next key frame advanced the frame *clock*, which
   froze sending for up to a second per PLI. The source position and timing are now separate.
7. **Reordering triggered NACKs.** Gaps were NACKed instantly; they now get a grace period. A loss
   check against a stale counter also discarded whole batches of good packets; it's now a
   per-packet sequence-continuity check.
8. **Media didn't resume after SFU failover.** The new SFU numbers its streams afresh, but the
   clients' jitter buffers kept waiting for the old sequence space. Migration now resets per-stream
   reception and asks for key frames.
9. **Recording files had no duration, and one recording failed:**
   - FFmpeg was told to stop after the recorder had left, so with no packets flowing it never
     finalized the files.
   - Half-written files were downloadable; they're now written as `.part` and renamed when done.
   - Concurrent first packets spawned two FFmpeg processes for one participant, and one of them read
     a half-written SDP file.
10. **The TURN relay crashed under a race.** Its hello handler awaited a DNS lookup, and the client's
    first framed packets arrived meanwhile and were parsed as a second hello: a `JSON.parse` crash
    killed the relay. A run passed or failed on timing. The relay now has a synchronous state
    machine and buffers frames until it has allocated; the client waits for `OK` before sending.
11. **Emulator realism.** Independent per-packet jitter shuffled every frame's packets, which real
    queues don't do. It now uses step-correlated delay, like netem's correlation setting.

## Not implemented / simplifications

- **No DTLS-SRTP.** Hop-by-hop media isn't encrypted. Confidentiality comes from the optional E2EE
  layer, and ICE checks are authenticated (HMAC-SHA1). Real WebRTC always runs DTLS-SRTP.
- **"WebRTC-shaped", not browser WebRTC.** The RTP, RTCP, STUN, VP8 and Opus formats are standard,
  but the offer/answer is JSON rather than SDP, ICE is simplified to one candidate pair, the TURN
  relay is a TCP-framed relay rather than RFC 8656, and the estimator is a simplified GCC (REMB, not
  transport-cc).
- **Clients stream pre-encoded media.** A PLI is answered with the next pre-encoded key frame (at
  most 1 s away) rather than an instant one.
- **One signaling instance**, though it fans out through Redis and could be scaled out. SFU cascade
  peers are trusted by network position. There is no MCU, so no mixing.
