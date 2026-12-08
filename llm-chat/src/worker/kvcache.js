// A worker's KV cache, modelled. A transformer must "prefill" every prompt token before writing the
// first answer token, and the keys/values it computes for a prefix can be kept in GPU memory and
// reused. A chat turn's prompt is the previous turn's prompt + answer + the new message, so a
// worker that served turn N can skip almost all of turn N+1's prefill. That is why routing sends a
// conversation back to the same worker (affinity).
//
// Entries are token sequences; a lookup returns the longest common prefix with the cached entry
// for that conversation (an edited message shares the prefix up to the edit). Memory is bounded in
// tokens and evicted least-recently-used, like GPU memory.
export class KvCache {
  constructor(capacityTokens) {
    this.capacity = capacityTokens;
    this.entries = new Map(); // key -> tokens (Map order = LRU order)
    this.size = 0;
    this.stats = { hits: 0, misses: 0, evictions: 0, hitTokens: 0 };
  }

  /** How many leading tokens of `tokens` are already cached. */
  lookup(key, tokens) {
    const cached = this.entries.get(key);
    if (!cached) { this.stats.misses++; return 0; }
    this.entries.delete(key);
    this.entries.set(key, cached); // most recently used
    let n = 0;
    while (n < cached.length && n < tokens.length && cached[n] === tokens[n]) n++;
    if (n > 0) { this.stats.hits++; this.stats.hitTokens += n; } else this.stats.misses++;
    return n;
  }

  put(key, tokens) {
    if (this.entries.has(key)) this.size -= this.entries.get(key).length;
    this.entries.delete(key);
    if (tokens.length > this.capacity) return;
    this.entries.set(key, tokens);
    this.size += tokens.length;
    for (const [k, v] of this.entries) {
      if (this.size <= this.capacity) break;
      this.entries.delete(k);
      this.size -= v.length;
      this.stats.evictions++;
    }
  }
}
