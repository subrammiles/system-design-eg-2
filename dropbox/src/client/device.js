// A sync client: what runs on each laptop and phone. It keeps a local folder and one namespace in sync.
//
//   push:  scan the folder -> changed files -> chunk (CDC) -> hash each block
//          -> ask the server which blocks it lacks -> upload only those -> commit the block list
//   pull:  long-poll wakes us -> fetch journal entries after our cursor -> for each file, download
//          only the blocks we don't already have locally -> reassemble -> write
//
// The client remembers, per path, the revision and content hash it last synced (the "index").
// That is how it tells "I edited this" (hash differs from the index) from "someone else did"
// (the server has a newer revision), and what baseRev to send so the server can detect conflicts.
import { mkdir, readdir, readFile, rm, writeFile } from 'node:fs/promises';
import { dirname, join, relative } from 'node:path';
import { sha256, toBlocks } from '../shared/chunker.js';

export class Device {
  constructor({ api, user, name, dir, ns }) {
    Object.assign(this, { api, user, name, dir, ns });
    this.index = new Map();  // path -> { rev, hash, deleted }
    this.blocks = new Map(); // local block cache: hash -> bytes (in a real client: the files themselves + a small DB)
    this.cursor = 0;
    this.stats = { uploaded: 0, downloaded: 0, commits: 0 };
    this.conflicts = [];
  }

  async req(method, path, { body, raw } = {}) {
    const headers = { 'X-User': this.user };
    if (body) headers['content-type'] = 'application/json';
    if (raw) headers['content-type'] = 'application/octet-stream';
    const res = await fetch(`${this.api}${path}`, { method, headers, body: raw ?? (body && JSON.stringify(body)) });
    const out = res.headers.get('content-type')?.includes('json') ? await res.json() : Buffer.from(await res.arrayBuffer());
    if (!res.ok && ![409].includes(res.status)) throw new Error(`${method} ${path} -> ${res.status} ${JSON.stringify(out)}`);
    return { status: res.status, body: out };
  }

  async localFiles(dir = this.dir, out = new Map()) {
    for (const e of await readdir(dir, { withFileTypes: true }).catch(() => [])) {
      const full = join(dir, e.name);
      if (e.isDirectory()) await this.localFiles(full, out);
      else out.set(relative(this.dir, full).split('\\').join('/'), await readFile(full));
    }
    return out;
  }

  /** Upload local changes. Returns what was committed. */
  async push() {
    const local = await this.localFiles();
    const done = [];
    for (const [path, data] of local) {
      const hash = sha256(data);
      const known = this.index.get(path);
      if (known && !known.deleted && known.hash === hash) continue; // unchanged since last sync
      const blocks = toBlocks(data);
      for (const b of blocks) this.blocks.set(b.hash, b.data);
      const hashes = blocks.map((b) => b.hash);
      // Dedupe: only blocks the server has never seen (from ANY file, ANY user) are uploaded.
      const { body: { missing } } = await this.req('POST', '/blocks/check', { body: { hashes } });
      await parallel(missing, 8, async (h) => {
        await this.req('PUT', `/blocks/${h}`, { raw: this.blocks.get(h) });
        this.stats.uploaded += this.blocks.get(h).length;
      });
      const r = await this.req('POST', `/ns/${this.ns}/commit`, { body: { path, blocks: hashes, size: data.length, baseRev: known?.rev ?? 0, device: this.name } });
      if (r.status === 409) throw new Error(`commit ${path}: ${JSON.stringify(r.body)}`);
      this.stats.commits++;
      if (r.body.conflict) {
        // Someone changed this file since we last synced. The server kept OUR version as a
        // conflicted copy; the next pull brings down theirs (at `path`) and ours (at r.body.path).
        this.conflicts.push(r.body.path);
        const copy = join(this.dir, r.body.path);
        await mkdir(dirname(copy), { recursive: true });
        await writeFile(copy, data);
        this.index.set(r.body.path, { rev: r.body.rev, hash });
        await this.refetch(path, { overwrite: true }); // our edit is safe in the copy: take theirs
      } else {
        this.index.set(r.body.path, { rev: r.body.rev, hash });
      }
      done.push({ path: r.body.path, rev: r.body.rev, conflict: !!r.body.conflict });
    }
    // Files we had synced that are gone locally -> delete on the server.
    for (const [path, known] of this.index) {
      if (known.deleted || local.has(path)) continue;
      // Look again: the scan above is a snapshot, and this push may have created files since
      // (a conflicted copy). Deleting from a stale view would delete what we just saved.
      if (await readFile(join(this.dir, path)).catch(() => null)) continue;
      const r = await this.req('POST', `/ns/${this.ns}/delete`, { body: { path, baseRev: known.rev, device: this.name } });
      if (r.status === 200) { this.index.set(path, { rev: r.body.rev, deleted: true }); done.push({ path, deleted: true }); }
      else await this.refetch(path, { overwrite: true }); // 409 MODIFIED_SINCE: their edit wins over our delete
    }
    return done;
  }

  /** Download changes since our cursor. */
  async pull() {
    const applied = [];
    for (;;) {
      const { body } = await this.req('GET', `/ns/${this.ns}/changes?cursor=${this.cursor}`);
      // Only the latest entry per path in this page matters.
      const latest = new Map(body.entries.map((e) => [e.path, e]));
      for (const e of latest.values()) if (await this.apply(e)) applied.push(e.path);
      this.cursor = body.cursor;
      if (!body.hasMore) return applied;
    }
  }

  /** New device: start from the current file list (not by replaying all history). */
  async initialSync() {
    const { body } = await this.req('GET', `/ns/${this.ns}/snapshot`);
    for (const e of body.files) await this.apply(e);
    this.cursor = body.cursor;
  }

  /** Fetch the server's latest version of one path and apply it (used after a conflict). */
  async refetch(path, opts) {
    const { body } = await this.req('GET', `/ns/${this.ns}/file?path=${encodeURIComponent(path)}`);
    return this.apply(body, opts);
  }

  async apply(e, { overwrite = false } = {}) {
    const known = this.index.get(e.path);
    if (known && known.rev >= e.rev && !overwrite) return false; // we already have it (often: our own commit)
    const file = join(this.dir, e.path);
    const onDisk = await readFile(file).catch(() => null);
    // Never overwrite a local edit that hasn't been pushed yet: the next push commits it, and if the
    // server moved on meanwhile, it becomes a conflicted copy and we refetch their version then.
    const unpushedEdit = onDisk && (!known || known.deleted || sha256(onDisk) !== known.hash);
    if (unpushedEdit && !overwrite) return false;
    if (e.deleted) {
      await rm(file, { force: true });
      this.index.set(e.path, { rev: e.rev, deleted: true });
      return true;
    }
    // Download only the blocks we don't have (from this file's old version, or any other file).
    await parallel([...new Set(e.blocks.filter((h) => !this.blocks.has(h)))], 8, async (h) => {
      const { body } = await this.req('GET', `/blocks/${h}`);
      if (sha256(body) !== h) throw new Error(`corrupt block ${h}`);
      this.blocks.set(h, body);
      this.stats.downloaded += body.length;
    });
    const data = Buffer.concat(e.blocks.map((h) => this.blocks.get(h)));
    await mkdir(dirname(file), { recursive: true });
    await writeFile(file, data);
    this.index.set(e.path, { rev: e.rev, hash: sha256(data) });
    return true;
  }

  async sync() {
    const pushed = await this.push();
    const pulled = await this.pull();
    return { pushed, pulled };
  }

  /** Stay in sync in the background: long-poll, pull when woken. */
  live(onChange = () => {}) {
    let stopped = false;
    const ctrl = new AbortController();
    (async () => {
      while (!stopped) {
        try {
          const res = await fetch(`${this.api}/ns/${this.ns}/longpoll?cursor=${this.cursor}&timeoutMs=20000`, { headers: { 'X-User': this.user }, signal: ctrl.signal });
          const { changes } = await res.json();
          if (changes && !stopped) onChange(await this.pull());
        } catch (err) {
          if (!stopped) await new Promise((r) => setTimeout(r, 500));
        }
      }
    })();
    return () => { stopped = true; ctrl.abort(); };
  }
}

/** Run fn over items with at most `n` in flight. */
async function parallel(items, n, fn) {
  let i = 0;
  await Promise.all(Array.from({ length: Math.min(n, items.length) }, async () => {
    while (i < items.length) await fn(items[i++]);
  }));
}
