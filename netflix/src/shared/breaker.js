// Circuit breaker (Hystrix-style): a failing dependency is cut off quickly and a fallback is served,
// instead of every request waiting for timeouts and the page returning 500.
//   CLOSED     calls pass; `threshold` consecutive failures (errors/timeouts) -> OPEN
//   OPEN       calls fail fast (fallback) for `openMs`
//   HALF_OPEN  one trial call: success -> CLOSED, failure -> OPEN again
export class CircuitBreaker {
  constructor(name, { threshold = 3, openMs = 10_000, timeoutMs = 400 } = {}) {
    Object.assign(this, { name, threshold, openMs, timeoutMs, state: 'CLOSED', failures: 0, openedAt: 0, stats: { ok: 0, failed: 0, short_circuited: 0 } });
  }

  async call(fn, fallback) {
    if (this.state === 'OPEN') {
      if (Date.now() - this.openedAt < this.openMs) {
        this.stats.short_circuited++;
        return { value: await fallback(), source: 'fallback', state: 'OPEN' };
      }
      this.state = 'HALF_OPEN';
    }
    try {
      const value = await Promise.race([fn(), new Promise((_, rej) => setTimeout(() => rej(new Error('timeout')), this.timeoutMs))]);
      this.failures = 0;
      this.state = 'CLOSED';
      this.stats.ok++;
      return { value, source: 'primary', state: this.state };
    } catch (err) {
      this.stats.failed++;
      this.failures++;
      if (this.state === 'HALF_OPEN' || this.failures >= this.threshold) {
        this.state = 'OPEN';
        this.openedAt = Date.now();
      }
      return { value: await fallback(), source: 'fallback', state: this.state, error: err.message };
    }
  }
}
