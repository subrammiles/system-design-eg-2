// The pure logic of an LLM chat service: tokens, the context window, the conversation tree,
// scheduling order, and a deterministic mock model. No I/O, so it is all unit-tested.

// ---------------------------------------------------------------- tokens
// A stand-in tokenizer: words and punctuation. Real ones (BPE) give ~0.75 words per token, but the
// accounting works the same way: everything (context, quotas, billing, cache) is counted in tokens.
export const tokenize = (text) => String(text).match(/\w+|[^\s\w]/g) ?? [];
export const countTokens = (text) => tokenize(text).length;
export const renderMessages = (msgs) => msgs.map((m) => `${m.role}: ${m.content}\n`).join('');

// ---------------------------------------------------------------- context window
/**
 * What gets sent to the model for the next answer. Always: the system prompt and the newest user
 * message. Then as many recent messages as fit in the budget, newest first. Older ones are dropped
 * and replaced by a short summary, so the model knows something came before.
 * (The summary here is the first words of each dropped message; production systems ask a small
 * model to write a real summary in the background and store it on the conversation.)
 */
export function buildContext(path, { system, contextTokens, maxOutput }) {
  const budget = contextTokens - maxOutput;
  const sys = { role: 'system', content: system };
  const last = path.at(-1);
  let used = countTokens(sys.content) + countTokens(last.content) + 4;
  const kept = [];
  let i = path.length - 2;
  for (; i >= 0; i--) {
    const cost = countTokens(path[i].content) + 2;
    if (used + cost > budget - 60) break; // leave room for the summary line
    used += cost;
    kept.unshift(path[i]);
  }
  const dropped = path.slice(0, i + 1);
  const messages = [sys];
  if (dropped.length) {
    let summary = `Summary of ${dropped.length} earlier messages:`;
    for (const [n, m] of dropped.entries()) {
      const item = `${n ? ';' : ''} ${m.role} said "${tokenize(m.content).slice(0, 6).join(' ')}..."`;
      if (countTokens(summary + item) > 50) break; // the summary has a budget too
      summary += item;
    }
    messages[0] = { role: 'system', content: `${system}\n${summary}` };
  }
  messages.push(...kept.map(({ role, content }) => ({ role, content })), { role: last.role, content: last.content });
  return { messages, promptTokens: countTokens(renderMessages(messages)), dropped: dropped.length };
}

// ---------------------------------------------------------------- conversation tree
// Messages form a tree (parent_id). Editing a message or regenerating an answer adds a SIBLING;
// the conversation shows one path, from the root to its current leaf.
export function pathTo(byId, leafId) {
  const path = [];
  for (let m = byId.get(leafId); m; m = byId.get(m.parent_id)) path.unshift(m);
  return path;
}

/** For each message on the path: its position among its siblings ("< 2 / 3 >" in the UI). */
export function withSiblings(all, path) {
  return path.map((m) => {
    const sibs = all.filter((x) => (x.parent_id ?? null) === (m.parent_id ?? null)).sort((a, b) => a.seq - b.seq);
    return { ...m, sibling: { index: sibs.findIndex((s) => s.id === m.id) + 1, count: sibs.length, ids: sibs.map((s) => s.id) } };
  });
}

/** Switching branch: from a message, follow the newest child down to a leaf. */
export function newestLeaf(all, fromId) {
  let id = fromId;
  for (;;) {
    const kids = all.filter((x) => x.parent_id === id).sort((a, b) => b.seq - a.seq);
    if (!kids.length) return id;
    id = kids[0].id;
  }
}

// ---------------------------------------------------------------- scheduling
/**
 * The queues a worker pulls from when a slot frees up. `mine`, in priority order: paid before free,
 * its OWN queue (conversations whose KV cache it holds) before the shared one. If a free request
 * has waited too long, free goes first for this pick: free users are slowed down, never starved.
 * `steal`: other workers' queues. Only taken from when this worker is idle AND the job there has
 * waited a while (its owner is busy or dead): affinity is a preference, never a reason to leave a
 * GPU idle, but stealing at once would throw the KV cache benefit away.
 */
export function pullOrder(me, others, { freeStarving = false } = {}) {
  const paid = [`q:w:${me}:paid`, 'q:shared:paid'];
  const free = [`q:w:${me}:free`, 'q:shared:free'];
  return {
    mine: freeStarving ? [...free, ...paid] : [...paid, ...free],
    steal: [...others.map((w) => `q:w:${w}:paid`), ...others.map((w) => `q:w:${w}:free`)],
  };
}

/** Retry-After for a rejected request: how long until the queue ahead of it would have drained. */
export const retryAfterSec = (queued, slots, avgGenSec) => Math.max(1, Math.ceil(((queued + 1) * avgGenSec) / Math.max(1, slots)));

// ---------------------------------------------------------------- mock model
// A deterministic "LLM": token i of an answer depends only on (seed, i). That stands in for the
// property that matters for crash recovery: a new worker can continue an answer from token N by
// re-reading the prompt plus the first N tokens (a real model then samples a continuation).
const VOCAB = ('the a system design cache queue token stream request model worker latency user answer context '
  + 'prefix batch memory scale shard replica load fast slow simple because so then when it we you this that '
  + 'is are can will should makes keeps sends reads writes holds frees GPU KV time first next every each').split(' ');

export function seedOf(text) {
  let h = 2166136261;
  for (let i = 0; i < text.length; i++) h = Math.imul(h ^ text.charCodeAt(i), 16777619) >>> 0;
  return h;
}

function mix(seed, i) {
  let x = (seed ^ Math.imul(i + 1, 2654435761)) >>> 0;
  x = Math.imul(x ^ (x >>> 16), 2246822507) >>> 0;
  x = Math.imul(x ^ (x >>> 13), 3266489909) >>> 0;
  return (x ^ (x >>> 16)) >>> 0;
}
// A sentence ends about every 11 tokens, never twice in a row.
const isPeriod = (seed, i) => i > 0 && mix(seed, i) % 11 === 0 && !isPeriod(seed, i - 1);

export function tokenAt(seed, i) {
  if (isPeriod(seed, i)) return '.';
  const w = VOCAB[mix(seed, i) % VOCAB.length];
  return i === 0 || isPeriod(seed, i - 1) ? w[0].toUpperCase() + w.slice(1) : w;
}

/** How long the answer is: "[tokens=N]" in the last user message (for demos), else 40-80. */
export function answerLength(lastUser, seed, maxOutput) {
  const m = /\[tokens=(\d+)\]/.exec(lastUser);
  return Math.min(maxOutput, m ? Number(m[1]) : 40 + (seed % 41));
}

export const joinTokens = (tokens) => tokens.map((t, i) => (i === 0 || t === '.' ? t : ` ${t}`)).join('');

// ---------------------------------------------------------------- moderation
// Input check BEFORE queueing: a refused request costs no GPU time. (A real classifier is a small
// model; production also checks the output stream as it is generated.)
const BLOCKED = [/\bhow to (make|build) (a )?(bomb|weapon)\b/i, /\bstolen credit cards?\b/i];
export const moderate = (text) => (BLOCKED.some((r) => r.test(text)) ? 'content_policy' : null);
