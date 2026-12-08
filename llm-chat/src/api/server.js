// The chat API (stateless; run several behind a load balancer).
//
//   POST /v1/conversations                          {} -> { id }
//   POST /v1/conversations/:id/messages             { content, parent_id?, max_tokens? } -> 202 { message_id, stream }
//   POST /v1/messages/:id/edit                      { content }  (a user message: new sibling, new answer)
//   POST /v1/messages/:id/regenerate                (an answer: new sibling answer to the same question)
//   POST /v1/messages/:id/stop
//   GET  /v1/messages/:id/stream                    SSE; send Last-Event-ID to resume (any API instance)
//   GET  /v1/messages/:id                           GET /v1/conversations/:id (current branch + siblings)
//   POST /v1/conversations/:id/branch               { message_id }  (switch to that branch)
//   GET  /v1/usage
// The user is the X-User header (a session in a real app).
// Operator: POST /admin/users { tier, daily_tokens? }   GET /admin/stats
//
// Sending a message does NOT generate the answer here. It checks (moderation, quota, queue
// depth), saves the question and an empty answer, and puts a job in a queue. A GPU worker streams
// tokens into a Redis stream; this API only relays that stream to the browser. That's why a
// disconnect, a refresh or a dead API server never loses an answer.
import { randomUUID } from 'node:crypto';
import express from 'express';
import { config, createPg, createRedis, K, retry, sleep, today } from '../shared/clients.js';
import { buildContext, moderate, newestLeaf, pathTo, retryAfterSec, withSiblings } from '../shared/llm.js';

const pg = createPg();
const redis = createRedis();
await retry('postgres', () => pg.query('SELECT 1 FROM messages LIMIT 1'));

const app = express();
app.use(express.json({ limit: '1mb' }));
app.use((_req, res, next) => { res.set('X-Served-By', config.instance); next(); });
const wrap = (fn) => (req, res, next) => fn(req, res, next).catch(next);
const fail = (res, status, code, message, extra = {}) => res.status(status).json({ error: { code, message, ...extra } });
const newId = (p) => `${p}_${randomUUID().replace(/-/g, '').slice(0, 16)}`;
const ACTIVE = ['queued', 'streaming'];

// Admission + enqueue as ONE atomic step. Checking the queue length and then pushing in two
// commands lets 40 simultaneous requests all see "0 queued" and all get in.
// KEYS: job, stream, target queue, then every queue of this tier. ARGV: limit, id, queued event, job fields...
redis.defineCommand('admit', {
  lua: `local depth = 0
        for i = 4, #KEYS do depth = depth + redis.call('LLEN', KEYS[i]) end
        if depth >= tonumber(ARGV[1]) then return -1 end
        redis.call('HSET', KEYS[1], unpack(ARGV, 4))
        redis.call('XADD', KEYS[2], '*', 'data', (string.gsub(ARGV[3], '"position":0', '"position":' .. (depth + 1))))
        redis.call('EXPIRE', KEYS[2], 86400)
        redis.call('LPUSH', KEYS[3], ARGV[2])
        return depth`,
});

app.get('/health', (_req, res) => res.json({ status: 'ok', instance: config.instance }));

app.use('/v1', wrap(async (req, res, next) => {
  const { rows: [u] } = await pg.query('SELECT * FROM users WHERE id = $1', [req.get('X-User') ?? '']);
  if (!u) return fail(res, 401, 'unauthenticated', 'unknown user');
  req.user = u;
  next();
}));

async function workersAlive() {
  const all = await redis.smembers(K.workers);
  const beats = all.length ? await redis.mget(all.map(K.worker)) : [];
  return all.map((w, i) => ({ id: w, ...(beats[i] ? JSON.parse(beats[i]) : { dead: true }) }));
}

const queueKeys = async (tier) => [`q:shared:${tier}`, ...(await redis.smembers(K.workers)).map((w) => `q:w:${w}:${tier}`)];
async function queueDepth(tier) {
  const lens = await Promise.all((await queueKeys(tier)).map((k) => redis.llen(k)));
  return lens.reduce((a, b) => a + b, 0);
}
async function overloaded(res, tier, depth) {
  const slots = (await workersAlive()).filter((w) => !w.dead).reduce((s, w) => s + w.slots, 0);
  const after = retryAfterSec(depth, slots, config.avgGenSec);
  res.set('Retry-After', String(after));
  return fail(res, 429, 'overloaded', `High demand: ${depth} requests queued for ${tier} users. Retry in ${after} s.`, { retry_after: after });
}

/**
 * One turn: checks, then the question (unless regenerating) + an empty answer, then a job.
 * kind: 'send' (parent = given or current leaf), 'edit' (sibling of a user message), 'regenerate'.
 */
async function startTurn(req, res, { convId, kind, parentId, content, of }) {
  const u = req.user;
  if (content !== undefined) {
    if (typeof content !== 'string' || !content.trim()) return fail(res, 400, 'invalid', 'content is required');
    const flag = moderate(content);
    if (flag) return fail(res, 400, flag, 'This request violates the usage policy.'); // no GPU time spent
  }
  // Quota: tokens per day, counted when answers finish. (Soft: answers already running can overshoot it a little.)
  const used = Number(await redis.get(K.usage(u.id, today())) ?? 0);
  if (used >= Number(u.daily_tokens)) {
    const reset = new Date(`${today()}T00:00:00Z`).getTime() + 86400000;
    return fail(res, 429, 'quota_exceeded', `Daily limit of ${u.daily_tokens} tokens reached.`, { used, resets_at: new Date(reset).toISOString() });
  }
  // Admission control: if the queue for this tier is already long, say so now with an honest
  // Retry-After, instead of accepting a request that will wait for minutes. (A cheap early check;
  // the atomic one is at enqueue time below.)
  const limit = u.tier === 'paid' ? config.paidQueueLimit : config.freeQueueLimit;
  const depth = await queueDepth(u.tier);
  if (depth >= limit) return overloaded(res, u.tier, depth);

  const maxTokens = Math.min(Number(req.body?.max_tokens ?? config.maxOutput), config.maxOutput);
  const client = await pg.connect();
  let userMsgId;
  const answerId = newId('msg');
  try {
    await client.query('BEGIN');
    const { rows: [conv] } = await client.query('SELECT * FROM conversations WHERE id = $1 AND user_id = $2 FOR UPDATE', [convId, u.id]);
    if (!conv) { await client.query('ROLLBACK'); return fail(res, 404, 'not_found', 'no such conversation'); }
    let parent = null;
    if (kind === 'send') parent = parentId ?? conv.current_leaf;
    if (kind === 'edit') parent = of.parent_id;
    if (parent) {
      const { rows: [p] } = await client.query('SELECT * FROM messages WHERE id = $1 AND conversation_id = $2', [parent, convId]);
      if (!p) { await client.query('ROLLBACK'); return fail(res, 400, 'invalid', 'parent is not in this conversation'); }
      if (kind === 'send' && ACTIVE.includes(p.status)) { await client.query('ROLLBACK'); return fail(res, 409, 'answer_in_progress', 'Wait for the current answer, or stop it.'); }
    }
    if (kind === 'regenerate') userMsgId = of.parent_id;
    else {
      userMsgId = newId('msg');
      await client.query('INSERT INTO messages (id, conversation_id, parent_id, role, content) VALUES ($1, $2, $3, $4, $5)', [userMsgId, convId, parent, 'user', content]);
      if (!conv.title) await client.query('UPDATE conversations SET title = $2 WHERE id = $1', [convId, content.split(/\s+/).slice(0, 6).join(' ')]);
    }
    await client.query(`INSERT INTO messages (id, conversation_id, parent_id, role, status) VALUES ($1, $2, $3, 'assistant', 'queued')`, [answerId, convId, userMsgId]);
    await client.query('UPDATE conversations SET current_leaf = $2 WHERE id = $1', [convId, answerId]);
    await client.query('COMMIT');
  } catch (err) { await client.query('ROLLBACK').catch(() => {}); throw err; } finally { client.release(); }

  // The context for the model: the path from the root to this question, fitted into the window.
  const { rows: all } = await pg.query('SELECT id, parent_id, role, content FROM messages WHERE conversation_id = $1', [convId]);
  const path = pathTo(new Map(all.map((m) => [m.id, m])), userMsgId);
  const ctx = buildContext(path, { system: config.system, contextTokens: config.contextTokens, maxOutput: maxTokens });
  await pg.query('UPDATE messages SET prompt_tokens = $2, dropped_messages = $3 WHERE id = $1', [answerId, ctx.promptTokens, ctx.dropped]);

  // Route: to the worker that holds this conversation's KV cache if it is alive, else to the shared queue.
  const sticky = await redis.get(K.affinity(convId));
  const alive = sticky && await redis.exists(K.worker(sticky));
  const queue = alive ? `q:w:${sticky}:${u.tier}` : `q:shared:${u.tier}`;
  const job = { id: answerId, conv: convId, user: u.id, tier: u.tier, context: JSON.stringify(ctx.messages), max_tokens: maxTokens, enqueued_at: Date.now(), attempt: 0, emitted: 0, resume_from: 0 };
  const tierQueues = await queueKeys(u.tier);
  const admitted = await redis.admit(3 + tierQueues.length, K.job(answerId), K.stream(answerId), queue, ...tierQueues,
    limit, answerId, JSON.stringify({ type: 'queued', position: 0, routed_to: alive ? sticky : 'any' }), ...Object.entries(job).flat());
  if (admitted < 0) {
    // Lost the race for the last places. The question stays, with a failed answer the user can regenerate.
    await pg.query(`UPDATE messages SET status = 'failed', finished_at = now() WHERE id = $1`, [answerId]);
    return overloaded(res, u.tier, limit);
  }
  res.status(202).json({ conversation_id: convId, user_message_id: userMsgId, message_id: answerId, stream: `/v1/messages/${answerId}/stream`, context: { prompt_tokens: ctx.promptTokens, dropped_messages: ctx.dropped } });
}

// ---------------------------------------------------------------- conversations + turns
app.post('/v1/conversations', wrap(async (req, res) => {
  const id = newId('conv');
  await pg.query('INSERT INTO conversations (id, user_id) VALUES ($1, $2)', [id, req.user.id]);
  res.status(201).json({ id });
}));

app.post('/v1/conversations/:id/messages', wrap((req, res) => startTurn(req, res, { convId: req.params.id, kind: 'send', parentId: req.body?.parent_id, content: req.body?.content })));

async function ownMessage(req, res, role) {
  const { rows: [m] } = await pg.query(
    'SELECT m.* FROM messages m JOIN conversations c ON c.id = m.conversation_id WHERE m.id = $1 AND c.user_id = $2', [req.params.id, req.user.id]);
  if (!m) { fail(res, 404, 'not_found', 'no such message'); return null; }
  if (role && m.role !== role) { fail(res, 400, 'invalid', `that is not a${role === 'user' ? ' user message' : 'n answer'}`); return null; }
  return m;
}

app.post('/v1/messages/:id/edit', wrap(async (req, res) => {
  const m = await ownMessage(req, res, 'user');
  if (m) await startTurn(req, res, { convId: m.conversation_id, kind: 'edit', of: m, content: req.body?.content });
}));

app.post('/v1/messages/:id/regenerate', wrap(async (req, res) => {
  const m = await ownMessage(req, res, 'assistant');
  if (m) await startTurn(req, res, { convId: m.conversation_id, kind: 'regenerate', of: m });
}));

app.get('/v1/conversations/:id', wrap(async (req, res) => {
  const { rows: [conv] } = await pg.query('SELECT * FROM conversations WHERE id = $1 AND user_id = $2', [req.params.id, req.user.id]);
  if (!conv) return fail(res, 404, 'not_found', 'no such conversation');
  const { rows: all } = await pg.query('SELECT id, parent_id, role, content, status, seq FROM messages WHERE conversation_id = $1 ORDER BY seq', [conv.id]);
  const path = withSiblings(all, pathTo(new Map(all.map((m) => [m.id, m])), conv.current_leaf));
  res.json({ id: conv.id, title: conv.title, messages: path.map(({ seq, ...m }) => m) });
}));

app.post('/v1/conversations/:id/branch', wrap(async (req, res) => {
  const { rows: all } = await pg.query(
    'SELECT m.id, m.parent_id, m.seq FROM messages m JOIN conversations c ON c.id = m.conversation_id WHERE c.id = $1 AND c.user_id = $2', [req.params.id, req.user.id]);
  if (!all.some((m) => m.id === req.body?.message_id)) return fail(res, 404, 'not_found', 'no such message in this conversation');
  const leaf = newestLeaf(all, req.body.message_id);
  await pg.query('UPDATE conversations SET current_leaf = $2 WHERE id = $1', [req.params.id, leaf]);
  res.json({ current_leaf: leaf });
}));

// ---------------------------------------------------------------- answers
app.get('/v1/messages/:id', wrap(async (req, res) => {
  const m = await ownMessage(req, res);
  if (m) res.json(m);
}));

app.post('/v1/messages/:id/stop', wrap(async (req, res) => {
  const m = await ownMessage(req, res, 'assistant');
  if (!m) return;
  // The worker sees the flag at its next flush (<= 50 ms) and frees the slot. Still queued? It is
  // dropped the moment a worker picks it up, without any GPU time.
  await redis.set(K.cancel(m.id), '1', 'EX', 3600);
  res.status(202).json({ id: m.id, stop_requested: true });
}));

// Relay the answer's token stream. Every event carries the Redis stream entry id as its SSE id, so a
// client that reconnects (to ANY API instance) with Last-Event-ID continues exactly where it stopped.
app.get('/v1/messages/:id/stream', wrap(async (req, res) => {
  const m = await ownMessage(req, res, 'assistant');
  if (!m) return;
  res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache', connection: 'keep-alive', 'X-Served-By': config.instance });
  let last = req.get('Last-Event-ID') ?? '0';
  let open = true;
  res.on('close', () => { open = false; }); // the browser went away. The answer keeps generating: it can be resumed.
  const ping = setInterval(() => res.write(': ping\n\n'), 15000);
  try {
    while (open) {
      const r = await redis.xread('COUNT', 200, 'STREAMS', K.stream(m.id), last);
      let done = false;
      for (const [eid, f] of r?.[0]?.[1] ?? []) {
        res.write(`id: ${eid}\ndata: ${f[1]}\n\n`);
        last = eid;
        if (JSON.parse(f[1]).type === 'done') done = true;
      }
      if (done) break;
      if (!r && !(await redis.exists(K.stream(m.id)))) {
        // The token stream expired long after the answer finished: send the saved answer whole.
        const { rows: [saved] } = await pg.query('SELECT * FROM messages WHERE id = $1', [m.id]);
        if (!ACTIVE.includes(saved.status)) {
          res.write(`data: ${JSON.stringify({ type: 'token', i: 0, n: saved.completion_tokens, text: saved.content })}\n\n`);
          res.write(`data: ${JSON.stringify({ type: 'done', finish_reason: saved.status })}\n\n`);
          break;
        }
      }
      await sleep(25); // a production relay would block on XREAD per stream or use a notify channel
    }
  } finally {
    clearInterval(ping);
    res.end();
  }
}));

app.get('/v1/usage', wrap(async (req, res) => {
  const used = Number(await redis.get(K.usage(req.user.id, today())) ?? 0);
  res.json({ tier: req.user.tier, used, limit: Number(req.user.daily_tokens) });
}));

// ---------------------------------------------------------------- operator
app.post('/admin/users', wrap(async (req, res) => {
  const tier = req.body?.tier === 'paid' ? 'paid' : 'free';
  const id = newId('u');
  const daily = req.body?.daily_tokens ?? (tier === 'paid' ? 1_000_000 : 20_000);
  await pg.query('INSERT INTO users (id, tier, daily_tokens) VALUES ($1, $2, $3)', [id, tier, daily]);
  res.status(201).json({ id, tier, daily_tokens: daily });
}));

app.get('/admin/stats', wrap(async (_req, res) => {
  res.json({
    workers: await workersAlive(),
    queued: { paid: await queueDepth('paid'), free: await queueDepth('free') },
    inflight: await redis.scard(K.inflight),
  });
}));

app.use((err, _req, res, _next) => {
  console.error('[api]', err);
  if (!res.headersSent) res.status(500).json({ error: { code: 'internal', message: err.message } });
});

app.listen(config.port, () => console.log(`[api ${config.instance}] listening`));
