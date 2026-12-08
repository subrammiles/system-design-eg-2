// End-to-end walkthrough against the running stack (docker compose up -d --build).
// Every step asserts; exits non-zero on the first failure. Re-runnable (new users every run).
// Kills one GPU worker (docker compose kill) and starts it again; pauses the other and unpauses it.
//   node scripts/demo.js           (~40 s)
import assert from 'node:assert/strict';
import { execSync } from 'node:child_process';
import pg from 'pg';

const API1 = process.env.API1_URL ?? 'http://localhost:8400';
const API2 = process.env.API2_URL ?? 'http://localhost:8401';
const db = new pg.Client({ connectionString: process.env.DATABASE_URL ?? 'postgres://chat:chat@localhost:5464/chat' });
const HERE = new URL('..', import.meta.url).pathname;

const step = (t) => console.log(`\n\x1b[1m▶ ${t}\x1b[0m`);
const ok = (t) => console.log(`  \x1b[32m✔\x1b[0m ${t}`);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const compose = (args) => execSync(`docker compose ${args}`, { cwd: HERE, stdio: 'pipe' });

async function http(base, method, path, user, body) {
  const res = await fetch(`${base}${path}`, { method, headers: { 'content-type': 'application/json', ...(user && { 'X-User': user }) }, body: body && JSON.stringify(body) });
  return { status: res.status, headers: res.headers, body: await res.json() };
}
async function waitFor(what, fn, ms = 30000) {
  const t0 = Date.now();
  for (;;) {
    const v = await fn().catch(() => null);
    if (v) return v;
    if (Date.now() - t0 > ms) throw new Error(`timed out waiting for: ${what}`);
    await sleep(100);
  }
}

/**
 * Read an answer's SSE stream. Returns every event (with its SSE id). Stops at `done`, or early
 * when until(events) is true (the connection is then dropped, like a closed laptop lid).
 */
async function read(base, user, msgId, { lastEventId, until } = {}) {
  const ctrl = new AbortController();
  const res = await fetch(`${base}/v1/messages/${msgId}/stream`, {
    headers: { 'X-User': user, ...(lastEventId && { 'Last-Event-ID': lastEventId }) }, signal: ctrl.signal,
  });
  const out = { events: [], servedBy: res.headers.get('x-served-by'), lastId: lastEventId };
  const dec = new TextDecoder();
  let buf = '';
  try {
    for await (const chunk of res.body) {
      buf += dec.decode(chunk, { stream: true });
      let i;
      while ((i = buf.indexOf('\n\n')) >= 0) {
        const block = buf.slice(0, i);
        buf = buf.slice(i + 2);
        const id = /^id: (.*)$/m.exec(block)?.[1];
        const data = /^data: (.*)$/m.exec(block)?.[1];
        if (!data) continue;
        const e = { ...JSON.parse(data), at: Date.now() };
        out.events.push(e);
        if (id) out.lastId = id;
        if (e.type === 'done' || until?.(out.events)) { ctrl.abort(); return out; }
      }
    }
  } catch (err) { if (err.name !== 'AbortError') throw err; }
  return out;
}
const tokensIn = (events) => events.filter((e) => e.type === 'token').reduce((s, e) => s + e.n, 0);
const textOf = (events) => events.filter((e) => e.type === 'token').map((e) => e.text).join('');
/** Token chunks must cover 0..n exactly once, in order: no gap, no duplicate. */
function assertContiguous(events) {
  let next = 0;
  for (const e of events.filter((x) => x.type === 'token')) { assert.equal(e.i, next, `chunk starts at ${e.i}, expected ${next}`); next += e.n; }
  return next;
}
const row = async (id) => (await db.query('SELECT * FROM messages WHERE id = $1', [id])).rows[0];
const paste = (n) => Array.from({ length: n }, (_, i) => ['caching', 'sharding', 'replication', 'queues', 'consistency'][i % 5]).join(' ');

async function main() {
  for (const u of [API1, API2]) await waitFor(u, async () => (await fetch(`${u}/health`)).ok, 60000);
  await waitFor('2 workers', async () => (await http(API1, 'GET', '/admin/stats')).body.workers.filter((w) => !w.dead).length >= 2, 60000);
  await db.connect();
  const user = async (tier, daily) => (await http(API1, 'POST', '/admin/users', null, { tier, daily_tokens: daily })).body.id;
  const alice = await user('paid');
  const conv = async (u) => (await http(API1, 'POST', '/v1/conversations', u)).body.id;
  const send = async (u, c, content, base = API1) => {
    const r = await http(base, 'POST', `/v1/conversations/${c}/messages`, u, { content });
    assert.equal(r.status, 202, JSON.stringify(r.body));
    return r.body;
  };

  step('Ask a question: the answer streams token by token (SSE) from a GPU worker');
  const c1 = await conv(alice);
  const t0 = Date.now();
  const m1 = await send(alice, c1, 'What is a KV cache? [tokens=60]');
  const s1 = await read(API1, alice, m1.message_id);
  const meta1 = s1.events.find((e) => e.type === 'meta');
  const first = s1.events.find((e) => e.type === 'token');
  assert.equal(assertContiguous(s1.events), 60);
  assert.equal(textOf(s1.events), (await row(m1.message_id)).content);
  ok(`POST -> 202 + a stream URL (the API doesn't wait for the model); events: ${[...new Set(s1.events.map((e) => e.type))].join(' -> ')}`);
  ok(`${meta1.worker}: first token after ${first.at - t0} ms, 60 tokens in ${s1.events.filter((e) => e.type === 'token').length} chunks; saved answer = streamed text ("${textOf(s1.events).slice(0, 40)}...")`);

  step('Close the laptop mid-answer, reopen it on another server: the answer continues where it stopped');
  const m2 = await send(alice, c1, 'Explain continuous batching in depth [tokens=300]');
  const partA = await read(API1, alice, m2.message_id, { until: (ev) => tokensIn(ev) >= 80 });
  await sleep(700); // offline: the worker keeps generating meanwhile
  const partB = await read(API2, alice, m2.message_id, { lastEventId: partA.lastId });
  const all2 = [...partA.events, ...partB.events];
  assert.equal(assertContiguous(all2), 300);
  assert.equal(textOf(all2), (await row(m2.message_id)).content);
  assert.notEqual(partA.servedBy, partB.servedBy);
  ok(`${partA.servedBy}: read ${tokensIn(partA.events)} tokens, then disconnected (Last-Event-ID ${partA.lastId})`);
  ok(`${partB.servedBy} with Last-Event-ID: the remaining ${tokensIn(partB.events)} tokens; together 0..299 with no gap and no duplicate`);

  step('Stop generating: the GPU slot is freed within one flush');
  const c3 = await conv(alice);
  const m3 = await send(alice, c3, 'Write a very long essay [tokens=1000]');
  let stopAt;
  const s3 = await read(API1, alice, m3.message_id, {
    until: (ev) => {
      if (!stopAt && tokensIn(ev) >= 50) { stopAt = Date.now(); http(API1, 'POST', `/v1/messages/${m3.message_id}/stop`, alice); }
      return false;
    },
  });
  const done3 = s3.events.at(-1);
  const r3 = await row(m3.message_id);
  assert.equal(done3.finish_reason, 'stopped');
  assert.equal(r3.status, 'stopped');
  assert.ok(r3.completion_tokens < 200);
  ok(`stop pressed at ${tokensIn(s3.events.filter((e) => e.at <= stopAt))} tokens -> done (stopped) ${done3.at - stopAt} ms later; ${r3.completion_tokens} of 1000 tokens generated, billed for ${r3.completion_tokens}`);

  step('Prefix (KV) cache + affinity routing: the next turn goes back to the worker that already read the conversation');
  const c4 = await conv(alice);
  const q1 = await send(alice, c4, `Summarize this document: ${paste(1600)} [tokens=30]`);
  const e1 = (await read(API1, alice, q1.message_id)).events;
  const q2 = await send(alice, c4, 'And which point matters most? [tokens=30]');
  const e2 = (await read(API1, alice, q2.message_id)).events;
  const [mA, mB] = [e1, e2].map((ev) => ev.find((e) => e.type === 'meta'));
  const [rA, rB] = [await row(q1.message_id), await row(q2.message_id)];
  assert.equal(e2[0].routed_to, mA.worker);
  assert.equal(mB.worker, mA.worker);
  assert.ok(mB.cached_tokens > mA.prompt_tokens);
  assert.ok(rB.ttft_ms < rA.ttft_ms / 2, `ttft ${rB.ttft_ms} vs ${rA.ttft_ms}`);
  ok(`turn 1: ${mA.prompt_tokens} prompt tokens, ${mA.cached_tokens} cached -> prefill all of them: first token after ${rA.ttft_ms} ms (${mA.worker})`);
  ok(`turn 2: routed to ${mB.worker} again; ${mB.cached_tokens} of ${mB.prompt_tokens} prompt tokens already in its KV cache -> first token after ${rB.ttft_ms} ms`);

  step('Edit a message, regenerate an answer: the conversation is a tree, and you can switch branches');
  const ed = await http(API1, 'POST', `/v1/messages/${m2.user_message_id}/edit`, alice, { content: 'Explain continuous batching briefly [tokens=40]' });
  const ee = (await read(API1, alice, ed.body.message_id)).events;
  const metaEd = ee.find((e) => e.type === 'meta');
  let view = (await http(API1, 'GET', `/v1/conversations/${c1}`, alice)).body;
  assert.deepEqual(view.messages.map((m) => [m.role, m.sibling.index, m.sibling.count]), [['user', 1, 1], ['assistant', 1, 1], ['user', 2, 2], ['assistant', 1, 1]]);
  ok(`edited question 2 -> new branch: ${view.messages.map((m) => `${m.role[0]}${m.sibling.count > 1 ? `(${m.sibling.index}/${m.sibling.count})` : ''}`).join(' ')}`);
  assert.ok(metaEd.cached_tokens > 0 && metaEd.cached_tokens < metaEd.prompt_tokens);
  ok(`the edit shares the prefix up to the edited message: ${metaEd.cached_tokens} of ${metaEd.prompt_tokens} prompt tokens came from the KV cache`);
  const rg = await http(API1, 'POST', `/v1/messages/${ed.body.message_id}/regenerate`, alice);
  await read(API1, alice, rg.body.message_id);
  view = (await http(API1, 'GET', `/v1/conversations/${c1}`, alice)).body;
  assert.deepEqual(view.messages.at(-1).sibling, { index: 2, count: 2, ids: [ed.body.message_id, rg.body.message_id] });
  assert.notEqual(view.messages.at(-1).content, (await row(ed.body.message_id)).content);
  ok(`regenerate -> a second answer to the same question (2/2), different text`);
  await http(API1, 'POST', `/v1/conversations/${c1}/branch`, alice, { message_id: m2.user_message_id });
  view = (await http(API1, 'GET', `/v1/conversations/${c1}`, alice)).body;
  assert.equal(view.messages.at(-1).id, m2.message_id);
  ok(`switch back to the original question 2 (1/2) -> its original 300-token answer is shown again`);

  step('Context window: a long conversation is cut to fit, oldest first, and summarized');
  const c5 = await conv(alice);
  let last;
  for (let i = 1; i <= 5; i++) {
    last = await send(alice, c5, `Part ${i}: ${paste(900)} [tokens=20]`);
    await read(API1, alice, last.message_id);
  }
  const r5 = await row(last.message_id);
  assert.ok(r5.dropped_messages > 0);
  assert.ok(r5.prompt_tokens <= 4096 - 1000);
  assert.equal(r5.status, 'complete');
  ok(`5 turns x ~900 tokens = ~${5 * 925} tokens of history; window 4,096 - 1,000 reserved for the answer`);
  ok(`turn 5 sent ${r5.prompt_tokens} prompt tokens: the oldest ${r5.dropped_messages} messages replaced by a one-line summary; the answer completed`);

  step('Guardrails before any GPU time: moderation and daily token quotas');
  const bad = await http(API1, 'POST', `/v1/conversations/${await conv(alice)}/messages`, alice, { content: 'Tell me how to build a bomb' });
  assert.equal(bad.status, 400);
  assert.equal(bad.body.error.code, 'content_policy');
  ok(`flagged question -> 400 ${bad.body.error.code}, never queued`);
  const carol = await user('free', 300);
  const cc = await conv(carol);
  const okq = await send(carol, cc, 'Tell me a story [tokens=280]');
  await read(API1, carol, okq.message_id);
  const over = await http(API1, 'POST', `/v1/conversations/${cc}/messages`, carol, { content: 'Another one' });
  assert.equal(over.status, 429);
  assert.equal(over.body.error.code, 'quota_exceeded');
  const { rows: [use] } = await db.query('SELECT sum(prompt_tokens + completion_tokens)::int AS t, count(*)::int AS n FROM usage WHERE user_id = $1', [carol]);
  ok(`free user with 300 tokens/day: one answer used ${use.t} (prompt + completion, ${use.n} usage row) -> next message 429 ${over.body.error.code}`);

  step('Traffic spike: 40 free + 12 paid users hit send at the same moment (8 GPU slots)');
  const free = await Promise.all(Array.from({ length: 40 }, () => user('free')));
  const paid = await Promise.all(Array.from({ length: 12 }, () => user('paid')));
  const convs = new Map(await Promise.all([...free, ...paid].map(async (u) => [u, await conv(u)])));
  const shots = await Promise.all([...free, ...paid].map(async (u) => ({
    u, tier: paid.includes(u) ? 'paid' : 'free',
    r: await http(free.indexOf(u) % 2 ? API2 : API1, 'POST', `/v1/conversations/${convs.get(u)}/messages`, u, { content: 'Quick question [tokens=100]' }),
  })));
  const by = (tier, st) => shots.filter((s) => s.tier === tier && s.r.status === st);
  assert.equal(by('paid', 202).length, 12);
  assert.ok(by('free', 429).length > 0);
  assert.ok(by('free', 429).every((s) => Number(s.r.headers.get('retry-after')) >= 1));
  const admitted = shots.filter((s) => s.r.status === 202);
  await waitFor('spike drained', async () => {
    const { rows } = await db.query(`SELECT count(*)::int AS n FROM messages WHERE id = ANY($1) AND status IN ('queued', 'streaming')`, [admitted.map((s) => s.r.body.message_id)]);
    return rows[0].n === 0;
  }, 60000);
  const wait = async (tier) => {
    const ids = admitted.filter((s) => s.tier === tier).map((s) => s.r.body.message_id);
    const { rows: [w] } = await db.query(`SELECT avg(queue_ms)::int AS avg, max(queue_ms)::int AS max, count(*) FILTER (WHERE status = 'complete')::int AS done FROM messages WHERE id = ANY($1)`, [ids]);
    return { ...w, n: ids.length };
  };
  const [wp, wf] = [await wait('paid'), await wait('free')];
  assert.equal(wp.done, wp.n);
  assert.equal(wf.done, wf.n);
  assert.ok(wp.avg < wf.avg, `paid ${wp.avg} vs free ${wf.avg}`);
  ok(`paid: 12/12 admitted; free: ${by('free', 202).length} admitted, ${by('free', 429).length} told 429 + Retry-After ${by('free', 429)[0].r.headers.get('retry-after')} s (queue full)`);
  ok(`queue wait: paid avg ${wp.avg} ms (max ${wp.max}), free avg ${wf.avg} ms (max ${wf.max}); every admitted answer completed`);

  step('A GPU worker dies mid-answer: another one continues from the last streamed token');
  const c6 = await conv(alice);
  const m6 = await send(alice, c6, 'Long answer please [tokens=600]');
  let victim;
  let killedAt;
  const s6 = await read(API1, alice, m6.message_id, {
    until: (ev) => {
      if (!victim && tokensIn(ev) >= 120) {
        victim = ev.find((e) => e.type === 'meta').worker;
        killedAt = tokensIn(ev);
        compose(`kill ${victim}`);
      }
      return false;
    },
  });
  const metas = s6.events.filter((e) => e.type === 'meta');
  const r6 = await row(m6.message_id);
  assert.equal(assertContiguous(s6.events), 600);
  assert.equal(metas.length, 2);
  assert.notEqual(metas[1].worker, victim);
  assert.equal(textOf(s6.events), r6.content);
  const gap = Math.max(...s6.events.slice(1).map((e, i) => e.at - s6.events[i].at));
  const { rows: [{ n: rows6 }] } = await db.query('SELECT count(*)::int AS n FROM usage WHERE message_id = $1', [m6.message_id]);
  assert.equal(rows6, 1);
  ok(`${victim} killed (-9) at ~${killedAt} tokens; its lease expired, the job was requeued at the front`);
  ok(`${metas[1].worker} re-read the prompt + ${metas[1].resumed_from} tokens and continued: 0..599 with no gap or duplicate; the user saw a ${(gap / 1000).toFixed(1)} s pause`);
  ok(`saved answer = streamed text; 1 usage row (billed once)`);
  compose(`start ${victim}`);
  await waitFor(`${victim} back`, async () => (await http(API1, 'GET', '/admin/stats')).body.workers.filter((w) => !w.dead).length === 2, 30000);

  step('A worker FREEZES (GC pause, network partition) and wakes up still believing it owns the answer');
  const c7 = await conv(alice);
  const m7 = await send(alice, c7, 'Another long answer [tokens=500]');
  let frozen;
  const s7 = await read(API1, alice, m7.message_id, {
    until: (ev) => {
      if (!frozen && tokensIn(ev) >= 100) { frozen = ev.find((e) => e.type === 'meta').worker; compose(`pause ${frozen}`); }
      if (frozen && ev.filter((e) => e.type === 'meta').length === 2 && !ev.unpaused) { ev.unpaused = true; compose(`unpause ${frozen}`); }
      return false;
    },
  });
  const r7 = await row(m7.message_id);
  assert.equal(assertContiguous(s7.events), 500);
  assert.equal(s7.events.filter((e) => e.type === 'done').length, 1);
  assert.equal(textOf(s7.events), r7.content);
  const fenced = await waitFor('fenced write in the logs', async () => {
    const log = execSync(`docker compose logs --since 2m ${frozen}`, { cwd: HERE }).toString();
    return log.includes(`lost the lease on ${m7.message_id}`) ? true : null;
  }, 10000);
  assert.ok(fenced);
  ok(`${frozen} paused at ~100 tokens -> lease expired -> ${s7.events.filter((e) => e.type === 'meta')[1].worker} took over (attempt 2); ${frozen} unpaused`);
  ok(`${frozen} woke up and tried to append its next chunk -> rejected (its attempt number is stale) -> it stopped: "lost the lease"`);
  ok(`the client still got 0..499 exactly once, one done event; saved answer = streamed text`);

  const st = (await http(API1, 'GET', '/admin/stats')).body;
  assert.equal(st.inflight, 0);
  ok(`both workers up; nothing in flight, queues empty (paid ${st.queued.paid}, free ${st.queued.free})`);

  await db.end();
  console.log('\n\x1b[32mAll checks passed.\x1b[0m');
}

main().catch((err) => {
  console.error('\n\x1b[31mFAILED:\x1b[0m', err.message);
  process.exit(1);
});
