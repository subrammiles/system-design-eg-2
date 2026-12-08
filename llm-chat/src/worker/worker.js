// An inference worker: one GPU server with SLOTS concurrent sequences (continuous batching).
//
// Each slot loops: pull the next job (paid first, own queue first, steal last) -> CLAIM it (a lease,
// and a new attempt number) -> prefill (skipping what the KV cache has) -> decode tokens, flushing
// them every ~50 ms into the answer's Redis stream -> save the answer, meter usage -> done.
//
// Crash safety:
//   - The lease is renewed with every flush. A reaper on every worker requeues jobs whose lease
//     expired, at the FRONT of the queue, with resume_from = tokens already streamed.
//   - Every write is FENCED by the attempt number (Lua): a worker that lost its lease (it was only
//     paused, not dead) can't append to a stream that another worker now owns.
//   - Postgres writes are conditional and the usage row has the message id as its primary key, so
//     finishing twice is harmless.
import { config, createPg, createRedis, K, retry, sleep, today } from '../shared/clients.js';
import {
  answerLength, countTokens, pullOrder, renderMessages, seedOf, tokenAt, tokenize,
} from '../shared/llm.js';
import { KvCache } from './kvcache.js';

const WORKER = process.env.WORKER_ID ?? 'worker-1';
const SLOTS = Number(process.env.SLOTS ?? 4);
const TPS = Number(process.env.TOKENS_PER_SEC ?? 100);              // decode speed per sequence
const PREFILL_MS_PER_TOKEN = Number(process.env.PREFILL_MS_PER_TOKEN ?? 0.5);
const PREFILL_BASE_MS = 20;
const LEASE_MS = Number(process.env.LEASE_MS ?? 2000);
const FLUSH_MS = 50;
const BACKEND = process.env.MODEL_BACKEND ?? 'mock';
const claude = BACKEND === 'claude' ? (await import('./claude.js')).claudeStream : null;

const pg = createPg(SLOTS + 2);
const redis = createRedis();
await retry('postgres', () => pg.query('SELECT 1 FROM messages LIMIT 1'));
const kv = new KvCache(Number(process.env.KV_CACHE_TOKENS ?? 50000));
let busy = 0;

redis.defineCommand('claim', {
  numberOfKeys: 2,
  lua: `if redis.call('EXISTS', KEYS[1]) == 0 then return 0 end
        local a = redis.call('HINCRBY', KEYS[1], 'attempt', 1)
        redis.call('HSET', KEYS[1], 'worker', ARGV[1], 'lease_until', ARGV[2])
        redis.call('SADD', KEYS[2], ARGV[3])
        return a`,
});
// Append tokens + renew the lease, only if we still own the job. 0 = lost it, 2 = user pressed stop.
redis.defineCommand('flush', {
  numberOfKeys: 3,
  lua: `if redis.call('HGET', KEYS[1], 'attempt') ~= ARGV[1] then return 0 end
        if ARGV[2] ~= '' then redis.call('XADD', KEYS[2], '*', 'data', ARGV[2]) end
        redis.call('HSET', KEYS[1], 'emitted', ARGV[3], 'lease_until', ARGV[4])
        if redis.call('EXISTS', KEYS[3]) == 1 then return 2 end
        return 1`,
});
redis.defineCommand('finish', {
  numberOfKeys: 3,
  lua: `if redis.call('HGET', KEYS[1], 'attempt') ~= ARGV[1] then return 0 end
        redis.call('XADD', KEYS[2], '*', 'data', ARGV[2])
        redis.call('EXPIRE', KEYS[2], ARGV[3])
        redis.call('SREM', KEYS[3], ARGV[4])
        redis.call('DEL', KEYS[1])
        return 1`,
});
// Reaper: lease expired -> bump the attempt (fences the old holder) and put the job back in front.
redis.defineCommand('requeue', {
  numberOfKeys: 3,
  lua: `if redis.call('EXISTS', KEYS[1]) == 0 then redis.call('SREM', KEYS[2], ARGV[2]) return 0 end
        if tonumber(redis.call('HGET', KEYS[1], 'lease_until') or '0') >= tonumber(ARGV[1]) then return 0 end
        redis.call('HINCRBY', KEYS[1], 'attempt', 1)
        redis.call('HSET', KEYS[1], 'resume_from', redis.call('HGET', KEYS[1], 'emitted') or '0', 'lease_until', '0')
        redis.call('SREM', KEYS[2], ARGV[2])
        redis.call('RPUSH', KEYS[3], ARGV[2])
        return 1`,
});

const piece = (t, i) => (i === 0 || t === '.' ? t : ` ${t}`);

async function run(id) {
  const attempt = await redis.claim(K.job(id), K.inflight, WORKER, Date.now() + LEASE_MS, id);
  if (!attempt) return;
  const job = await redis.hgetall(K.job(id));
  const ctx = JSON.parse(job.context);
  let from = Number(job.resume_from || 0);
  const lastUser = ctx.at(-1).content;
  const promptToks = tokenize(renderMessages(ctx));
  const seed = seedOf(id + renderMessages(ctx)); // per message: a regenerated answer differs
  const n = answerLength(lastUser, seed, Number(job.max_tokens));
  let emitted = from;
  let state = 1; // 1 running, 0 lost lease, 2 stop requested
  // `upTo` = tokens in the stream once this chunk is in. `emitted` only advances AFTER the fenced
  // append succeeds: if it ran ahead, the lease keeper could record tokens that were never written,
  // and a resume after a crash would skip them.
  const flush = async (data, upTo = emitted) => {
    const r = await redis.flush(K.job(id), K.stream(id), K.cancel(id), attempt, data, upTo, Date.now() + LEASE_MS);
    if (r !== 0 && upTo > emitted) emitted = upTo; // 2 = appended, then saw the stop flag
    if (r !== 1 && state === 1) state = r;
    return r;
  };
  const keeper = setInterval(() => flush('').catch(() => {}), LEASE_MS / 4); // keep the lease during prefill

  try {
    if (await redis.exists(K.cancel(id))) state = 2; // stopped while still queued: no GPU time at all
    if (claude && from > 0) { await flush(JSON.stringify({ type: 'reset' })); from = 0; emitted = 0; }

    // Prefill: every prompt token not already in this worker's KV cache (and, after a crash, the
    // tokens the dead worker had already produced: the new worker has to read them too).
    const cached = from === 0 ? kv.lookup(job.conv, promptToks) : 0;
    const enqueued = Number(job.enqueued_at);
    const startedAt = Date.now();
    if (state === 1) {
      await sleep(PREFILL_BASE_MS + (promptToks.length + from - cached) * PREFILL_MS_PER_TOKEN);
      await flush(JSON.stringify({ type: 'meta', worker: WORKER, attempt, prompt_tokens: promptToks.length, cached_tokens: cached, resumed_from: from, queue_ms: startedAt - enqueued }));
      await pg.query(
        `UPDATE messages SET status = 'streaming', worker = $2, started_at = coalesce(started_at, to_timestamp($3 / 1000.0)),
           queue_ms = coalesce(queue_ms, $4), prompt_tokens = $5, cached_tokens = coalesce(cached_tokens, $6),
           resumed_from = CASE WHEN $7 > 0 THEN $7 ELSE resumed_from END
         WHERE id = $1 AND status IN ('queued', 'streaming')`,
        [id, WORKER, startedAt, startedAt - enqueued, promptToks.length, cached, from]);
    }

    // Decode: produce tokens at TPS, flush every FLUSH_MS (one stream entry per chunk, not per token).
    let finishReason = 'complete';
    let firstTokenAt = null;
    if (claude && state === 1) {
      const ac = new AbortController();
      let buf = '';
      let last = Date.now();
      for await (const ev of claude(ctx, { maxTokens: Number(job.max_tokens), signal: ac.signal })) {
        if (ev.done) { if (ev.stopReason === 'refusal') finishReason = 'refused'; break; }
        buf += ev.text;
        if (Date.now() - last >= FLUSH_MS) {
          firstTokenAt ??= Date.now();
          await flush(JSON.stringify({ type: 'token', i: emitted, n: 1, text: buf }), emitted + 1);
          buf = ''; last = Date.now();
          if (state !== 1) { ac.abort(); break; }
        }
      }
      if (buf && state === 1) { firstTokenAt ??= Date.now(); await flush(JSON.stringify({ type: 'token', i: emitted, n: 1, text: buf }), emitted + 1); }
    } else {
      const t0 = Date.now();
      while (state === 1 && emitted < n) {
        await sleep(FLUSH_MS);
        const due = Math.min(n, from + Math.floor(((Date.now() - t0) / 1000) * TPS));
        if (due <= emitted) continue;
        const start = emitted;
        const text = Array.from({ length: due - start }, (_, k) => piece(tokenAt(seed, start + k), start + k)).join('');
        firstTokenAt ??= Date.now();
        await flush(JSON.stringify({ type: 'token', i: start, n: due - start, text }), due);
      }
    }
    if (state === 0) { console.log(`[${WORKER}] lost the lease on ${id}; another worker owns it now`); return; }
    if (state === 2) finishReason = 'stopped';

    // The full answer = every token chunk in the stream (some may have come from a worker that died).
    const entries = await redis.xrange(K.stream(id), '-', '+');
    let content = '';
    for (const [, f] of entries) {
      const e = JSON.parse(f[1]);
      if (e.type === 'reset') content = '';
      if (e.type === 'token') content += e.text;
    }
    const completion = claude ? countTokens(content) : emitted;
    const usage = { prompt_tokens: promptToks.length, completion_tokens: completion, cached_tokens: cached };
    const ttft = firstTokenAt ? firstTokenAt - enqueued : null;
    await pg.query(
      `UPDATE messages SET status = $2, content = $3, completion_tokens = $4, ttft_ms = coalesce(ttft_ms, $5), finished_at = now()
       WHERE id = $1 AND status IN ('queued', 'streaming')`,
      [id, finishReason, finishReason === 'refused' ? '' : content, completion, ttft]);
    const { rowCount } = await pg.query(
      'INSERT INTO usage (message_id, user_id, day, prompt_tokens, completion_tokens) VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING',
      [id, job.user, today(), usage.prompt_tokens, completion]);
    if (rowCount) await redis.multi().incrby(K.usage(job.user, today()), usage.prompt_tokens + completion).expire(K.usage(job.user, today()), 2 * 86400).exec();
    if (finishReason !== 'refused') {
      kv.put(job.conv, tokenize(renderMessages([...ctx, { role: 'assistant', content }])));
      await redis.set(K.affinity(job.conv), WORKER, 'EX', 600);
    }
    await redis.finish(K.job(id), K.stream(id), K.inflight, attempt, JSON.stringify({ type: 'done', finish_reason: finishReason, usage }), config.streamTtlSec, id);
  } finally {
    clearInterval(keeper);
  }
}

async function freeStarving() {
  for (const q of ['q:shared:free', `q:w:${WORKER}:free`]) {
    const oldest = await redis.lindex(q, -1);
    const t = oldest && Number(await redis.hget(K.job(oldest), 'enqueued_at'));
    if (t && Date.now() - t > config.freeMaxWaitMs) return true;
  }
  return false;
}

const STEAL_AFTER_MS = Number(process.env.STEAL_AFTER_MS ?? 300);

/** Idle: take the oldest job from another worker's queue if it has waited too long there. */
async function steal(keys) {
  for (const q of keys) {
    const oldest = await redis.lindex(q, -1);
    const t = oldest && Number(await redis.hget(K.job(oldest), 'enqueued_at'));
    if (t && Date.now() - t > STEAL_AFTER_MS) {
      const res = await redis.call('LMPOP', 1, q, 'RIGHT', 'COUNT', 1);
      if (res) return res;
    }
  }
  return null;
}

async function slot() {
  const conn = createRedis(); // BLMPOP blocks its connection
  for (;;) {
    try {
      const others = (await redis.smembers(K.workers)).filter((w) => w !== WORKER);
      const keys = pullOrder(WORKER, others, { freeStarving: await freeStarving() });
      // Block ONLY on our own and the shared queues. (Blocking on other workers' queues too was a
      // bug: Redis hands a new item to whichever blocked client waited longest, whatever the key
      // order, so an idle worker grabbed every sticky job at once and the KV cache was never used.)
      const res = await conn.call('BLMPOP', 0.2, keys.mine.length, ...keys.mine, 'RIGHT', 'COUNT', 1) ?? await steal(keys.steal);
      if (!res) continue;
      busy++;
      try { await run(res[1][0]); } finally { busy--; }
    } catch (err) {
      console.error(`[${WORKER}]`, err);
      await sleep(500);
    }
  }
}

// Heartbeat (routing only sends to live workers) and the reaper (any worker can requeue a dead one's jobs).
setInterval(async () => {
  try {
    await redis.multi().sadd(K.workers, WORKER)
      .set(K.worker(WORKER), JSON.stringify({ busy, slots: SLOTS, kv: { ...kv.stats, tokens: kv.size } }), 'PX', 3000).exec();
    for (const id of await redis.smembers(K.inflight)) {
      const tier = await redis.hget(K.job(id), 'tier');
      if (await redis.requeue(K.job(id), K.inflight, `q:shared:${tier ?? 'free'}`, Date.now(), id)) console.log(`[${WORKER}] lease expired on ${id}: requeued`);
    }
  } catch (err) { console.error(`[${WORKER}] heartbeat`, err.message); }
}, 500);

console.log(`[${WORKER}] ${SLOTS} slots, ${TPS} tokens/s per sequence, backend ${BACKEND}`);
for (let i = 0; i < SLOTS; i++) slot();
