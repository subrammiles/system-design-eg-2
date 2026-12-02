// The ACTOR's mailbox: messages for one table are handled strictly one at a time, in arrival order,
// even though each handler is async (it awaits Redis to persist events). Many tables share one event
// loop / thread; at any instant a table is processed by at most one handler. No locks needed.
export class Mailbox {
  #tail = Promise.resolve();
  #depth = 0;
  get depth() { return this.#depth; }
  /** Enqueue fn; resolves/rejects with fn's result once every earlier message has finished. */
  post(fn) {
    this.#depth++;
    const run = this.#tail.then(() => fn());
    this.#tail = run.catch(() => {}).finally(() => { this.#depth--; });
    return run;
  }
}
