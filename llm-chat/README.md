# ChatGPT-style LLM chat

A runnable implementation of the "design ChatGPT" problem:

> Type a question → the answer appears word by word → close the tab, come back, it's still
> there → edit an earlier message and get a different branch of the conversation

The model isn't the hard part here; serving it is. GPUs are scarce and expensive, an answer
takes seconds to generate, and everything has to survive while it does:
- **streaming** that survives disconnects, refreshes and a dead API server;
- **scheduling** scarce GPU slots: paid before free, admission control, no starvation, and routing
  each conversation back to the GPU that already has it in memory (the KV cache);
- **failure**: a GPU worker dying (or freezing) mid-answer must not lose, duplicate or garble tokens.

The GPU workers are simulated (deterministic text at 100 tokens/s, prefill cost per prompt token,
4 slots each), so the whole system runs on a laptop. With `MODEL_BACKEND=claude` the same workers stream from Claude.

| Requirement | Built here as |
|---|---|
| Answers appear as they are generated | **SSE**. The API never runs the model: it queues a job and relays the answer's **Redis stream** (`gen:{message}`), which the worker appends to in ~50 ms chunks. |
| Survive disconnects, refreshes, API failover | Every SSE event's id is the Redis stream entry id. Reconnecting to **any** API instance with `Last-Event-ID` continues exactly after it. Closing the tab doesn't stop generation, so the answer is there when you come back. |
| Stop generating | A cancel flag that the worker checks at every flush. The slot is free within ~50 ms and you're billed for the tokens produced. A request stopped while still queued uses no GPU time at all. |
| Paid users first, free users not starved | Queues per tier. Workers pull paid before free, unless the oldest free request has waited over 4 s. |
| Overload | **Admission control**: the queue length check and the enqueue are one atomic Lua script. Over the limit, the request gets **429 + Retry-After** computed from queue depth and capacity, instead of waiting for minutes. |
| Fast follow-up turns | **KV-cache (prefix) affinity**. Turn N+1's prompt = turn N's prompt + answer + new message, so the worker that served turn N already holds almost all of it. The router sends the job to that worker's own queue. Another worker **steals** it only if it waits there over 300 ms (the owner is busy or dead). An edited message reuses the prefix up to the edit. |
| Long conversations | **Context window**: system prompt + newest question always included, then recent history newest-first until the budget (window − reserved output) is used. Older messages are dropped and replaced by a summary. |
| Edit / regenerate / switch branch | Messages form a **tree** (`parent_id`). Edit = new sibling question, regenerate = new sibling answer, and the conversation stores which leaf is shown. |
| A GPU worker dies mid-answer | **Leases**: renewed with every chunk. Any worker's reaper requeues a job whose lease expired, at the front of the queue, with `resume_from` = tokens already streamed. The new worker re-reads prompt + those tokens and continues. |
| A worker *freezes* and wakes up | **Fencing**: each claim increments the job's attempt number, and every write (chunk, lease renewal, finish) is a Lua script that checks it. The stale worker's next write is rejected, so it stops. Nothing it does can reach the stream. |
| Quotas and billing | Tokens per user per day (Redis counter, checked at admission). One **usage row per answer** with the message id as primary key, so a finish that runs twice bills once. |
| Abuse | Input moderation before queueing (a refused request costs no GPU time). |

## Architecture

```
 browser ──POST message──► api-1 / api-2 (:8400, :8401)   stateless
    ▲                         │ moderation -> quota -> [admit: depth check + enqueue, atomic]
    │                         │ Postgres: users, conversations, messages (tree), usage
    │                         ▼
    │        q:w:{worker}:{paid|free}  (sticky: has the KV cache)   q:shared:{paid|free}
    │                         │
    │              worker-1 / worker-2 ("GPU servers", 4 slots each)
    │                pull: own+shared queues, paid first (free first if starving); steal if idle + job waited
    │                claim: lease + attempt++ (fence)  ->  prefill (minus KV-cache hit)  ->  decode
    │                every 50 ms: [fenced] XADD chunk + renew lease + check stop flag
    │                finish: save answer, usage row (PK), quota counter, affinity -> [fenced] done
    │                reaper: lease expired -> attempt++, requeue at the front, resume_from = emitted
    │                         │
    └── SSE (id = stream entry id) ◄── gen:{message} (Redis stream: queued, meta, token chunks, done)
```

| Component | Code |
|---|---|
| Tokens, context window, conversation tree, pull order, mock model, moderation | [src/shared/llm.js](src/shared/llm.js) |
| API: turns, admission, quotas, routing, branches, SSE relay | [src/api/server.js](src/api/server.js) |
| GPU worker: slots, prefill/decode, leases, fencing, reaper, stealing | [src/worker/worker.js](src/worker/worker.js) |
| KV cache model (longest common prefix, LRU by tokens) | [src/worker/kvcache.js](src/worker/kvcache.js) |
| Claude backend (optional) | [src/worker/claude.js](src/worker/claude.js) |
| Schema | [scripts/schema.sql](scripts/schema.sql) |

## Run it

```bash
docker compose up -d --build     # api-1 :8400, api-2 :8401, 2 workers, postgres :5464, redis :6415
npm install && npm test          # context window, tree, pull order, KV cache, mock model, moderation
npm run demo                     # every step asserts, ~40 s, re-runnable; kills one worker, freezes another
docker compose down -v
```

Demo settings in `docker-compose.yml`: 4 slots per worker, 100 tokens/s per answer, prefill
0.5 ms per uncached prompt token, 4,096-token context window, lease 2 s, free queue limit 16.
A message containing `[tokens=N]` gets an answer of exactly N tokens (handy for testing).

**With a real model.** Set `MODEL_BACKEND=claude` and the workers stream from Claude
(`claude-opus-5-5` by default, `CLAUDE_MODEL` to change). The workers run in Docker, so pass a key:
`ANTHROPIC_API_KEY=... MODEL_BACKEND=claude docker compose up -d`. To run a worker on your own
machine instead, `ant auth login` (or set `ANTHROPIC_API_KEY`) and then
`MODEL_BACKEND=claude WORKER_ID=worker-3 npm run worker`. The adapter opts into server-side refusal
fallback (`fallbacks: "default"`, beta `server-side-fallback-2026-07-01`). If even that declines, the
answer ends as `refused` and clients discard the partial text. Real-model answers aren't
deterministic, so after a worker crash the answer restarts (a `reset` event) instead of resuming.
The demo asserts mock behavior and isn't run against Claude.

### Demo output

```
▶ Ask a question: the answer streams token by token (SSE) from a GPU worker
  ✔ POST -> 202 + a stream URL (the API doesn't wait for the model); events: queued -> meta -> token -> done
  ✔ worker-2: first token after 116 ms, 60 tokens in 12 chunks; saved answer = streamed text ("Is then request latency model user queue...")

▶ Close the laptop mid-answer, reopen it on another server: the answer continues where it stopped
  ✔ api-1: read 80 tokens, then disconnected (Last-Event-ID 1796735360821-0)
  ✔ api-2 with Last-Event-ID: the remaining 220 tokens; together 0..299 with no gap and no duplicate

▶ Stop generating: the GPU slot is freed within one flush
  ✔ stop pressed at 50 tokens -> done (stopped) 51 ms later; 55 of 1000 tokens generated, billed for 55

▶ Prefix (KV) cache + affinity routing: the next turn goes back to the worker that already read the conversation
  ✔ turn 1: 1624 prompt tokens, 0 cached -> prefill all of them: first token after 888 ms (worker-1)
  ✔ turn 2: routed to worker-1 again; 1656 of 1669 prompt tokens already in its KV cache -> first token after 80 ms

▶ Edit a message, regenerate an answer: the conversation is a tree, and you can switch branches
  ✔ edited question 2 -> new branch: u a u(2/2) a
  ✔ the edit shares the prefix up to the edited message: 93 of 99 prompt tokens came from the KV cache
  ✔ regenerate -> a second answer to the same question (2/2), different text
  ✔ switch back to the original question 2 (1/2) -> its original 300-token answer is shown again

▶ Context window: a long conversation is cut to fit, oldest first, and summarized
  ✔ 5 turns x ~900 tokens = ~4625 tokens of history; window 4,096 - 1,000 reserved for the answer
  ✔ turn 5 sent 2856 prompt tokens: the oldest 3 messages replaced by a one-line summary; the answer completed

▶ Guardrails before any GPU time: moderation and daily token quotas
  ✔ flagged question -> 400 content_policy, never queued
  ✔ free user with 300 tokens/day: one answer used 304 (prompt + completion, 1 usage row) -> next message 429 quota_exceeded

▶ Traffic spike: 40 free + 12 paid users hit send at the same moment (8 GPU slots)
  ✔ paid: 12/12 admitted; free: 24 admitted, 16 told 429 + Retry-After 5 s (queue full)
  ✔ queue wait: paid avg 1309 ms (max 1999), free avg 2090 ms (max 4111); every admitted answer completed

▶ A GPU worker dies mid-answer: another one continues from the last streamed token
  ✔ worker-2 killed (-9) at ~121 tokens; its lease expired, the job was requeued at the front
  ✔ worker-1 re-read the prompt + 131 tokens and continued: 0..599 with no gap or duplicate; the user saw a 2.3 s pause
  ✔ saved answer = streamed text; 1 usage row (billed once)

▶ A worker FREEZES (GC pause, network partition) and wakes up still believing it owns the answer
  ✔ worker-1 paused at ~100 tokens -> lease expired -> worker-2 took over (attempt 2); worker-1 unpaused
  ✔ worker-1 woke up and tried to append its next chunk -> rejected (its attempt number is stale) -> it stopped: "lost the lease"
  ✔ the client still got 0..499 exactly once, one done event; saved answer = streamed text
  ✔ both workers up; nothing in flight, queues empty (paid 0, free 0)

All checks passed.
```

## Design notes

- **Why the API doesn't call the model.** Generation takes seconds to minutes. If the HTTP request
  that asked the question were also the one producing the answer, a dropped connection, a
  deploy or a load-balancer timeout would kill the generation. Splitting it (POST queues a job, a
  worker writes to a durable stream, any API instance relays it) makes every piece restartable.
  It's the same idea as the outbox and job queues in [Part 1](../../system-design-eg-1).
- **Why a Redis stream per answer.** It's an append-only log with ids, so "send me everything after
  id X" is one command (`XREAD`). That's exactly SSE's `Last-Event-ID`. It expires 10 minutes after
  the answer finishes, and Postgres keeps the final text.
- **Prefill vs decode, and why it drives routing.** Prefill (reading the prompt) is one parallel
  pass and costs roughly proportional to prompt length. Decode (writing the answer) is one token at a
  time. In a long chat the prompt is mostly history, so re-reading it every turn would make
  time-to-first-token grow with the conversation. Keeping its KV cache on one GPU and routing the
  conversation back there makes turn 2 here 11× faster to its first token (888 ms → 80 ms).
  vLLM's automatic prefix caching and SGLang's RadixAttention do this at the block level, so a
  shared system prompt is cached across *all* users.
- **Slots and continuous batching.** A GPU decodes many sequences at once: each step produces one
  token for every active sequence. New requests join between steps, and finished ones leave. That's
  why a worker has slots, and why "stop" matters: a canceled answer frees its slot for someone in
  the queue. Real decode speed per sequence drops as the batch grows. Here it is constant for simplicity.
- **Why admission control.** When demand exceeds GPUs, a request either waits or is refused.
  Letting queues grow without bound means every user waits minutes and many give up, which wastes
  the GPU time already spent on them. A bounded queue per tier plus an honest Retry-After keeps
  latency predictable for those admitted. Paid traffic gets a much larger bound and goes first.
- **Leases + fencing is the standard pattern for "exactly one worker owns this".** A lease alone
  isn't enough: a worker that pauses for longer than the lease (GC, VM migration, network
  partition) wakes up believing it still owns the job. The attempt number is a **fencing token**,
  checked atomically with every write. Without it, the demo's frozen worker would have appended its
  backlog of tokens into the middle of worker-2's answer.
- **Resuming vs restarting after a crash.** With a deterministic mock, continuing from token N
  reproduces the same text. With a real model (sampling), the new worker would feed prompt +
  partial answer back in and generate a *coherent continuation*, not the identical one. That's
  still invisible to the user, because they only ever see one stream.
- **Quotas count tokens, not requests.** One request can cost 10 tokens or 100,000. Counting
  prompt + completion per day matches what the GPU actually spent. The check is soft (answers
  already running can overshoot), which is the usual tradeoff: a strict check would have to reserve
  `max_tokens` up front and refund unused ones.

## Bugs found while building it

1. **Work stealing defeated the KV-cache affinity.** Idle workers blocked on *every* queue,
   including other workers' own queues, so they could steal. But Redis gives a pushed item to whichever
   blocked client has waited longest, regardless of key order. An idle worker therefore took each
   sticky job the moment it arrived, and follow-up turns often missed the cache. The
   demo caught it as a flaky assertion. Workers now block only on their own and the shared queues,
   and steal only jobs that have waited over 300 ms.
2. **The lease renewal could record tokens that were never written.** The decode loop advanced its
   "tokens emitted" counter *before* the chunk was appended. The lease keeper, running on a timer,
   could save that number in the meantime. A crash in that window would make the next worker
   resume *after* tokens that never reached the stream: a silent gap in the answer. The counter
   now advances only after the fenced append succeeds.
3. **Admission control let a spike straight through.** "Read the queue length, then push" as two
   steps means 40 simultaneous requests all read "0 queued" and all get in. The check and the push
   are now one Lua script.
4. **The context summary broke punctuation.** It was capped by re-joining tokens, which split every
   comma and quote apart. A unit test caught it.

## Simplifications

- The "GPUs" are simulated, so the KV cache is a model of what one would hold (token counts and an LRU), not tensors.
- One model. Real services route across models and sizes, and run speculative decoding,
  quantization, tensor parallelism and disaggregated prefill/decode.
- The SSE relay polls Redis every 25 ms per connection. At scale, one reader per stream with
  in-process fan-out (or blocking `XREAD` on a pooled connection) replaces it.
- The summary of dropped history is the first words of each message. Production systems have a small model write it.
- Moderation is a keyword list on input only. Real services classify input and output with models,
  and can cut an answer off mid-stream.
- No file uploads, tools, retrieval (RAG) or memory across conversations.
- The user is an `X-User` header.
