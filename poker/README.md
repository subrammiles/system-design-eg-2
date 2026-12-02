# Online poker (Texas Hold'em)

A runnable implementation of `set3/poker` (`1-poker` and `onlinpoker`): multiplayer no-limit
Hold'em tables in real time, with the parts the notes flag as hard:
- **one consistent table state** while many clients act at once;
- **fair, verifiable cards**;
- **surviving a game-server crash mid-hand**;
- **a chip ledger that never loses a chip**;
- **cheat detection**.

| From the notes | Built here as |
|---|---|
| Game engine: rules, betting rounds, hand evaluation | `src/shared/engine.js`, a **pure, deterministic state machine**: `decide(state, command) → events` and `apply(state, event) → state`. It implements blinds (including heads-up, where the button posts the small blind), min-raise, **a short all-in that does not reopen the betting**, **side pots** by contribution level, odd chips going left of the button, and a 7-card evaluator. The engine unit tests include a 300-hand fuzz test: chips are conserved at every step, and **replaying the log rebuilds the exact state**. |
| Table service: one table = one consistent state; concurrent actions | One **actor per table**: a mailbox runs commands one at a time, so there are no locks in the game logic. **20 identical clicks at once → 1 accepted, 19 rejected.** A `turnSeq` on every action rejects stale ones. |
| RNG / shuffling must be fair and unpredictable | The server seed comes from the OS CSPRNG. The deck is a Fisher-Yates shuffle driven by HMAC-SHA256(server seed, **players' client seeds**, hand no), with rejection sampling so there is no modulo bias. **Commit-reveal:** `sha256(seed)` is sent when the hand starts, and the seed is revealed when it ends. `GET /hands/:t/:n/verify` re-deals the exact board and hole cards. |
| Real-time communication (WebSockets) | Players connect to the **gateway**, which proxies the WebSocket to whichever game server owns the table. Each player receives a **personal view**: their own hole cards only, plus their legal options. |
| Game servers, scaling, routing players to the right server | A table is owned through a **Redis lease** (`owner:{table}`, renewed every second). The gateway routes to the live owner; an unowned table is placed by **rendezvous hashing** over servers with a fresh heartbeat. |
| Fault tolerance: server crash mid-hand | Each command's events are appended to a Redis stream `ev:{table}` **before** anyone sees them. The append is a Lua script **fenced** by the lease, so a server that lost its lease can't write. There is a snapshot every 20 events. **Kill the owning server → the other one takes the table over in ~2.9 s**, with the same hand and the same cards. The gateway keeps clients' sockets open and re-routes them; nobody reloads. |
| Timers, disconnects, reconnect | Turn timer: auto-check when free, auto-fold when facing a bet. Reconnect gives a **full state restore**. Past the grace period the player is SAT_OUT (their turns are auto-acted at once) until they return. |
| Wallet / payments; buy-in, cash-out | **Double-entry ledger** in PostgreSQL. Every movement is one transaction with two entries, and a CHECK constraint keeps wallets ≥ 0. A buy-in is a **saga**: wallet → `escrow:{table}` (PENDING) → seat (SEATED). If the seat is refused, the **refund** is committed. A sweeper refunds abandoned buy-ins. Leaving moves the stack from escrow back to the wallet. |
| Matchmaking, lobby | `POST /play`: tables at the chosen stakes (and private club) within **±200 rating**, fullest first. Seats are **claimed atomically** in Lua, so two players can't both be sent to the last seat. |
| Spectators | `/watch`: the game server publishes each update **once** to `spec:{table}`, and the gateway fans it out. Spectators never see hole cards. |
| Chat | Per-table chat through the actor: banned words masked, **3 messages / 2 s**, per-player mute. |
| Leaderboard, ranking | The archiver keeps a Redis ZSET of net chips won, plus **pairwise Elo** on every hand's result (zero-sum by construction). |
| History, audit | Finished hands → `hands` stream (consumer group) → archiver → PostgreSQL, idempotent on (table, hand). History shows showdown cards and your own cards only. |
| Anti-cheat / collusion | Archiver signals: **SAME_IP** (two accounts at one table) and **CHIP_DUMP** (one player repeatedly puts ≥ 25% of their stack in and folds it to the same opponent). |

## Run it

```bash
docker compose up -d --build
npm install && npm test          # evaluator, fair shuffle (incl. uniformity), heads-up order, side pots,
                                 # short all-in, timeouts, private views, 300-hand replay fuzz, mailbox
npm run demo                     # 24 checks, ~35 s (kills and restarts a game server)
npm run diagram                  # docs/architecture.drawio
docker compose down -v
```

- **Ports:** gateway `:8350`, PostgreSQL `:5455` (the demo reads the ledger and the hand archive), Redis `:6405`.
- **Two game servers:** `game-1` and `game-2`.
- **Demo timings** (in `docker-compose.yml`):
  - turn timer: 1.5 s
  - reconnect grace: 2.5 s
  - lease: 3 s
  - abandoned buy-in refund: 4 s

### Demo output (cold stack)

```
▶ Accounts, chips ledger and rating-based matchmaking
  ✔ everyone starts with 10000 chips (a DEPOSIT from house:cashier); double-entry: all 6 accounts sum to 0
  ✔ alice opens T-C277E8; bob and carol are matched into it; erin (rating 1900, outside the ±200 window) gets her own table T-A23920
▶ Buy-in saga: wallet -> table escrow -> seat (or refund)
  ✔ alice, bob, carol bought in 1000 each: wallets 9000, escrow:T-C277E8 = 3000, buy-ins SEATED
  ✔ dave: buying in 50000 -> 402 (wallet can't go negative); 50 chips -> escrowed, seat refused (buy-in must be 200-2000) -> REFUNDED, wallet back to 10000
▶ Playing: hands run on the table actor; each player sees only their own cards
  ✔ 6 hands played; every HAND_STARTED carried the deck commitment sha256(serverSeed) and never the seed itself
  ✔ chips conserved: stacks alice 890, bob 1040, carol 1070 = 3000; escrow 3500 = that + 500 of pending buy-ins
  ✔ hand #1 verified after the fact: sha256(revealed seed) = commitment; seeds [server + 3 client] re-deal the exact board and hole cards
  ✔ hand history for alice: cards shown at showdown (High Card vs High Card vs One Pair) + her own; mucked cards and IPs stay hidden
▶ The server is the referee: out-of-turn, illegal sizes, double clicks, timeouts
  ✔ bob acting out of turn: NOT_YOUR_TURN; "minimum raise is to 20"; 20 identical clicks at once -> 1 accepted, 19 rejected (the mailbox runs them one at a time)
  ✔ nobody acts: after 1499 ms (turn timer 1.5 s) the server auto-folds for seat 1
▶ Disconnects: a short drop restores the full state; a long one sits you out
  ✔ bob drops for 0.3 s and reconnects: restored seat 1, hand #8, his cards Ts Js
  ✔ gone for longer than the 2.5 s grace period: SAT_OUT; hand #10 is dealt to seats [0,2] only
  ✔ bob comes back: SAT_IN, dealt into hand #11
  ✔ dave's abandoned buy-in (escrowed, never seated) was refunded by the sweeper; wallet 10000
▶ Spectators and chat
  ✔ 40 spectators on the gateway, game-2 still holds only 3 player sockets (it publishes each update once); spectators get no hole cards
  ✔ chat: "you *****, nice hand" (filtered); 5 messages at once -> 3 sent, 2 SLOW_DOWN; carol muted alice and no longer sees her; spectators see the chat
▶ A game server dies mid-hand: another one takes the table over
    killed game-2 during hand #22 (pot 15; alice holds 7d Qc)
  ✔ game-1 took over in 2884 ms (lease expiry): same hand #22, same cards for everyone; no client socket was dropped (the gateway re-routed them)
  ✔ recovery = snapshot + 18 events from the Redis stream, replayed through the same engine (version 382)
  ✔ play went on (hand #26); game-2 is back but does not steal the table - game-1 still holds the lease
▶ Collusion: shared IP and chip dumping (archiver)
  ✔ flagged: SAME_IP (mallory + mule from 10.66.6.6) and CHIP_DUMP: "mule-bfeb folded 3 big pots (1440 of 3600 this time) to mallory-bfeb"
▶ Leaving: cash-out from escrow, ledger, leaderboard and ratings
  ✔ cash-out: wallets 9935 + 10015 + 10050 = 30000 (= 9000 + final stack each); escrow:T-C277E8 back to 0
  ✔ scanned 11239 live messages against the archived hole cards: no player or spectator ever saw another player's cards (29 hands, all archived)
  ✔ leaderboard net alice -65, bob +15, carol +50 (zero-sum); Elo ratings 1185 / 1209 / 1206
  ✔ ledger: 10 accounts still sum to 0 - no chip was created or destroyed
All 24 checks passed.
```

It passed 3 consecutive runs on one stack, then on a freshly built one.

## Design notes

- **Why event sourcing for a table.** Randomness enters the engine only through the `HAND_STARTED`
  event, which carries the seed. So the event log *is* the table:
  - crash recovery replays it;
  - hand history and audits are reads of it;
  - the fuzz test proves that replay and live play give the same state.
- **Write the event, then show it.** The table actor appends the events, then applies them, then
  runs side effects (cash-out, archive, broadcast). The append is fenced by the lease, so a server
  that has lost a table can neither change it nor pay anyone out from it.
- **Why the gateway proxies the WebSocket.** Clients only know the gateway. When a game server
  dies, the gateway keeps the client connection, waits for the lease to expire, reconnects to the
  new owner and forwards the restore. The player sees a ~3 s pause.
- **Chips in two places, one invariant.** Inside a table, chips move between players in memory (as
  events). The ledger only sees chips entering or leaving the table. The invariant
  `escrow:{table} = stacks + pot + pending buy-ins` is checked by the demo.

## Bugs found while building it

1. **A refused seat kept the player's money.** The buy-in compensation (escrow → wallet) ran inside
   the same transaction as the failed seat, and re-throwing the error rolled the refund back with
   it. The demo's `wallet back to 10000` check caught it (it was 9950). The refund now commits
   first; the error is raised afterwards.
2. **Crash takeover took 20 s instead of 3 s.** The cause was DNS. The gateway connected to game
   servers by host name, and for the first seconds after a crash it still tried the dead one.
   Looking up a killed container's name hangs, and Node resolves names on a pool of only 4
   threads. Those hung lookups blocked the lookups for the *healthy* server, so every reconnect hit
   its handshake timeout. Three changes fixed it:
   - game servers now register their IP address;
   - the gateway ignores servers whose heartbeat is stale;
   - the gateway pings its upstream sockets, because a crashed peer never sends a FIN.
3. **Full house with two three-of-a-kinds.** `999 555 KK` must be "nines full of kings", but the
   first evaluator took the second set of trips as the pair. The evaluator unit test caught it.
4. **Archiving a hand after a player left mid-hand.** The summary read seat data from the state at
   the end of the hand, where a departed player's seat is already empty. The players are now
   recorded when the hand starts. This was found while writing the archiver, before it ever failed.

## Simplifications

- The event log lives in Redis streams, and this compose runs Redis without AOF. Production would
  use AOF with `fsync`, or Kafka / PostgreSQL for the log.
- **Known gap:** if a game server crashes *between* appending `SEATED` and committing the buy-in
  row, the sweeper later refunds a buy-in whose chips are already on the table. The sweeper should
  check the table's log for that `txn` before refunding.
- Chat mutes and rate-limit windows live in the table actor's memory, so they reset on failover.
- Seat claims from `/play` with no buy-in are never released (they need a TTL).
- Updating the leaderboard after the PostgreSQL commit is not exactly-once.
- The gateway trusts `X-Forwarded-For`; the demo uses it to simulate players' IPs. In production
  the IP comes from the edge load balancer.
- Tables are hosted lazily, when someone connects or looks at them.
- Collusion detection uses two heuristics. Real sites add graph analysis of who plays with whom and
  models of betting patterns.
- There are no tournaments, real money, KYC or responsible-gaming limits.
