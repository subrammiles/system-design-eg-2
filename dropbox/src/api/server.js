// Metadata + block server (stateless; run several). The user is the X-User header.
//
// Blocks (bytes, content-addressed):
//   POST /blocks/check   { hashes }  -> { missing }      upload only what the server doesn't have
//   PUT  /blocks/:hash   raw bytes                       server verifies sha256(bytes) == hash
//   GET  /blocks/:hash                                   only if one of your files uses it
// Metadata (namespaces = home folders or shared folders):
//   POST /namespaces { name }   POST /namespaces/:ns/members { user, role }
//   POST /ns/:ns/commit   { path, blocks, size, baseRev, device }  -> rev (or a conflicted copy)
//   POST /ns/:ns/delete   { path, baseRev, device }
//   GET  /ns/:ns/snapshot                 latest state of every file + cursor (new device)
//   GET  /ns/:ns/file?path=               latest version of one file
//   GET  /ns/:ns/changes?cursor=          journal entries after the cursor
//   GET  /ns/:ns/longpoll?cursor=&timeoutMs=   waits until something changes
//   GET  /ns/:ns/history?path=   POST /ns/:ns/restore { path, rev, device }
import { randomUUID } from 'node:crypto';
import { GetObjectCommand, PutObjectCommand } from '@aws-sdk/client-s3';
import express from 'express';
import { config, createPg, createRedis, createS3, retry } from '../shared/clients.js';
import { sha256 } from '../shared/chunker.js';
import { cleanPath, conflictedName } from '../shared/paths.js';

const pg = createPg();
const redis = createRedis();
const sub = createRedis();
const s3 = createS3();
await retry('postgres', () => pg.query('SELECT 1'));

const app = express();
const wrap = (fn) => (req, res, next) => fn(req, res, next).catch(next);
const fail = (res, status, error, extra = {}) => res.status(status).json({ error, ...extra });
const json = express.json({ limit: '2mb' });

app.get('/health', (_req, res) => res.json({ status: 'ok', instance: config.instance }));
app.use((req, res, next) => {
  req.user = req.get('X-User');
  if (!req.user && req.path !== '/health') return fail(res, 401, 'X-User required');
  next();
});

// ---------------------------------------------------------------- blocks
app.post('/blocks/check', json, wrap(async (req, res) => {
  const hashes = [...new Set(req.body?.hashes ?? [])];
  const { rows } = await pg.query('SELECT hash FROM blocks WHERE hash = ANY($1)', [hashes]);
  const have = new Set(rows.map((r) => r.hash));
  res.json({ missing: hashes.filter((h) => !have.has(h)) });
}));

app.put('/blocks/:hash', express.raw({ type: '*/*', limit: config.maxBlockBytes }), wrap(async (req, res) => {
  const { hash } = req.params;
  const body = Buffer.isBuffer(req.body) ? req.body : Buffer.alloc(0);
  // Never trust the client's address for its bytes: a buggy or malicious client could otherwise
  // poison a block that thousands of other files point to.
  if (sha256(body) !== hash) return fail(res, 400, 'HASH_MISMATCH', { expected: hash, actual: sha256(body) });
  await s3.send(new PutObjectCommand({ Bucket: config.bucket, Key: `b/${hash.slice(0, 2)}/${hash}`, Body: body }));
  await pg.query('INSERT INTO blocks (hash, size) VALUES ($1, $2) ON CONFLICT DO NOTHING', [hash, body.length]);
  res.status(201).json({ hash, size: body.length });
}));

app.get('/blocks/:hash', wrap(async (req, res) => {
  // A hash is not a password: only serve blocks used by a file in a namespace you belong to.
  const { rows } = await pg.query(
    `SELECT 1 FROM journal j JOIN members m ON m.ns_id = j.ns_id
     WHERE m.user_id = $1 AND j.blocks @> ARRAY[$2] LIMIT 1`, [req.user, req.params.hash]);
  if (!rows.length) return fail(res, 404, 'NO_SUCH_BLOCK');
  const obj = await s3.send(new GetObjectCommand({ Bucket: config.bucket, Key: `b/${req.params.hash.slice(0, 2)}/${req.params.hash}` }));
  res.set('content-type', 'application/octet-stream');
  res.set('cache-control', 'private, max-age=31536000, immutable'); // content-addressed: never changes
  res.send(Buffer.from(await obj.Body.transformToByteArray()));
}));

// ---------------------------------------------------------------- namespaces
app.post('/namespaces', json, wrap(async (req, res) => {
  const id = `ns_${randomUUID().slice(0, 8)}`;
  await pg.query('INSERT INTO namespaces (id, name, owner) VALUES ($1, $2, $3)', [id, req.body?.name ?? 'Untitled', req.user]);
  await pg.query("INSERT INTO members (ns_id, user_id, role) VALUES ($1, $2, 'owner')", [id, req.user]);
  res.status(201).json({ id });
}));

async function roleIn(ns, user) {
  const { rows: [m] } = await pg.query('SELECT role FROM members WHERE ns_id = $1 AND user_id = $2', [ns, user]);
  return m?.role ?? null;
}

app.post('/namespaces/:ns/members', json, wrap(async (req, res) => {
  if (await roleIn(req.params.ns, req.user) !== 'owner') return fail(res, 403, 'ONLY_THE_OWNER_CAN_SHARE');
  const { user, role = 'editor' } = req.body ?? {};
  await pg.query('INSERT INTO members (ns_id, user_id, role) VALUES ($1, $2, $3) ON CONFLICT (ns_id, user_id) DO UPDATE SET role = $3', [req.params.ns, user, role]);
  res.status(201).json({ ns: req.params.ns, user, role });
}));

// Everything under /ns/:ns requires membership; writes require owner or editor.
app.use('/ns/:ns', wrap(async (req, res, next) => {
  req.role = await roleIn(req.params.ns, req.user);
  if (!req.role) return fail(res, 403, 'NOT_A_MEMBER');
  if (req.method !== 'GET' && req.role === 'viewer') return fail(res, 403, 'READ_ONLY');
  next();
}));

// ---------------------------------------------------------------- commit / delete
/**
 * Record a new revision of `path` = these blocks. Optimistic concurrency: the client says which
 * revision it edited (baseRev). If someone else committed in the meantime, nothing is lost:
 * this version is saved next to it as a "conflicted copy", and the user decides.
 */
async function commit({ ns, path, blocks, size, baseRev, deleted = false, user, device }) {
  const client = await pg.connect();
  try {
    await client.query('BEGIN');
    // Serialise commits to one path (row lock; the advisory lock covers paths with no row yet).
    await client.query('SELECT pg_advisory_xact_lock(hashtext($1))', [`${ns}/${path}`]);
    const { rows: [cur] } = await client.query('SELECT f.rev, f.deleted, j.blocks FROM files f JOIN journal j ON j.id = f.journal_id WHERE f.ns_id = $1 AND f.path = $2', [ns, path]);
    const curRev = cur?.rev ?? 0;
    let target = path;
    let rev = curRev + 1;
    let conflict = false;
    if (curRev !== baseRev) {
      // Same content as what's there (e.g. the client retries a commit whose response it never got): no-op.
      if (cur && !cur.deleted && !deleted && cur.blocks.join() === blocks.join()) {
        await client.query('COMMIT');
        return { path, rev: curRev, unchanged: true };
      }
      if (deleted) { // an edit elsewhere wins over a delete: keep the file
        await client.query('ROLLBACK');
        return { error: 'MODIFIED_SINCE', rev: curRev };
      }
      conflict = true;
      target = conflictedName(path, device ?? user);
      await client.query('SELECT pg_advisory_xact_lock(hashtext($1))', [`${ns}/${target}`]);
      const { rows: [c2] } = await client.query('SELECT rev FROM files WHERE ns_id = $1 AND path = $2', [ns, target]);
      rev = (c2?.rev ?? 0) + 1;
    }
    const { rows: [j] } = await client.query(
      `INSERT INTO journal (ns_id, path, rev, deleted, blocks, size, user_id, device) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING id`,
      [ns, target, rev, deleted, blocks, size, user, device]);
    await client.query(
      `INSERT INTO files (ns_id, path, rev, deleted, journal_id) VALUES ($1, $2, $3, $4, $5)
       ON CONFLICT (ns_id, path) DO UPDATE SET rev = $3, deleted = $4, journal_id = $5`, [ns, target, rev, deleted, j.id]);
    await client.query('COMMIT');
    await redis.publish(`ns:${ns}`, String(j.id)); // wake every long-poll on this namespace, on every API instance
    return { path: target, rev, cursor: Number(j.id), conflict };
  } catch (err) {
    await client.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    client.release();
  }
}

app.post('/ns/:ns/commit', json, wrap(async (req, res) => {
  const path = cleanPath(req.body?.path);
  const { blocks = [], size = 0, baseRev = 0, device } = req.body ?? {};
  if (!path) return fail(res, 400, 'BAD_PATH');
  // Every block must already be stored. If not, tell the client exactly which ones to upload:
  // the commit is retried after, and the file never points at bytes that don't exist.
  const { rows } = await pg.query('SELECT hash FROM blocks WHERE hash = ANY($1)', [blocks]);
  const have = new Set(rows.map((r) => r.hash));
  const missing = [...new Set(blocks.filter((h) => !have.has(h)))];
  if (missing.length) return fail(res, 409, 'MISSING_BLOCKS', { missing });
  res.json({ ...(await commit({ ns: req.params.ns, path, blocks, size, baseRev: Number(baseRev), user: req.user, device })), servedBy: config.instance });
}));

app.post('/ns/:ns/delete', json, wrap(async (req, res) => {
  const path = cleanPath(req.body?.path);
  if (!path) return fail(res, 400, 'BAD_PATH');
  const r = await commit({ ns: req.params.ns, path, blocks: [], size: 0, baseRev: Number(req.body?.baseRev ?? 0), deleted: true, user: req.user, device: req.body?.device });
  if (r.error) return fail(res, 409, r.error, { rev: r.rev });
  res.json(r);
}));

// ---------------------------------------------------------------- reading changes
const entry = (r) => ({ path: r.path, rev: r.rev, deleted: r.deleted, blocks: r.blocks, size: Number(r.size), cursor: Number(r.id), device: r.device });

app.get('/ns/:ns/snapshot', wrap(async (req, res) => {
  // One consistent view: the file list and the cursor it corresponds to.
  const client = await pg.connect();
  try {
    await client.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
    const { rows } = await client.query('SELECT j.* FROM files f JOIN journal j ON j.id = f.journal_id WHERE f.ns_id = $1 AND NOT f.deleted ORDER BY f.path', [req.params.ns]);
    const { rows: [c] } = await client.query('SELECT coalesce(max(id), 0) AS cursor FROM journal WHERE ns_id = $1', [req.params.ns]);
    await client.query('COMMIT');
    res.json({ files: rows.map(entry), cursor: Number(c.cursor) });
  } finally {
    client.release();
  }
}));

app.get('/ns/:ns/file', wrap(async (req, res) => {
  const { rows: [r] } = await pg.query('SELECT j.* FROM files f JOIN journal j ON j.id = f.journal_id WHERE f.ns_id = $1 AND f.path = $2', [req.params.ns, req.query.path]);
  if (!r) return fail(res, 404, 'NO_SUCH_FILE');
  res.json(entry(r));
}));

app.get('/ns/:ns/changes', wrap(async (req, res) => {
  const cursor = Number(req.query.cursor ?? 0);
  const limit = Math.min(Number(req.query.limit ?? 500), 2000);
  const { rows } = await pg.query('SELECT * FROM journal WHERE ns_id = $1 AND id > $2 ORDER BY id LIMIT $3', [req.params.ns, cursor, limit + 1]);
  const page = rows.slice(0, limit);
  res.json({ entries: page.map(entry), cursor: page.length ? Number(page.at(-1).id) : cursor, hasMore: rows.length > limit });
}));

// Long-poll: devices hold one cheap request open instead of polling every few seconds.
// One Redis pattern subscription per API instance fans notifications out to local waiters.
const waiters = new Map(); // ns -> Set(resolve)
await sub.psubscribe('ns:*');
sub.on('pmessage', (_pattern, channel) => {
  const ns = channel.slice(3);
  for (const wake of waiters.get(ns) ?? []) wake(true);
  waiters.delete(ns);
});

app.get('/ns/:ns/longpoll', wrap(async (req, res) => {
  const { ns } = req.params;
  const cursor = Number(req.query.cursor ?? 0);
  const timeoutMs = Math.min(Number(req.query.timeoutMs ?? 30000), 90000);
  let wake;
  const woken = new Promise((resolve) => { wake = resolve; });
  // Register BEFORE checking the database, so a commit in between can't be missed.
  if (!waiters.has(ns)) waiters.set(ns, new Set());
  waiters.get(ns).add(wake);
  const { rows: [c] } = await pg.query('SELECT coalesce(max(id), 0) AS latest FROM journal WHERE ns_id = $1', [ns]);
  if (Number(c.latest) > cursor) wake(true);
  const timer = setTimeout(() => wake(false), timeoutMs);
  res.on('close', () => wake(false)); // client went away (req 'close' fires once the request is read)
  const changes = await woken;
  clearTimeout(timer);
  waiters.get(ns)?.delete(wake);
  if (!res.writableEnded) res.json({ changes, servedBy: config.instance });
}));

// ---------------------------------------------------------------- versions
app.get('/ns/:ns/history', wrap(async (req, res) => {
  const { rows } = await pg.query('SELECT * FROM journal WHERE ns_id = $1 AND path = $2 ORDER BY rev DESC', [req.params.ns, req.query.path]);
  res.json(rows.map((r) => ({ ...entry(r), user: r.user_id, at: r.created_at })));
}));

app.post('/ns/:ns/restore', json, wrap(async (req, res) => {
  const { path, rev, device } = req.body ?? {};
  const { rows: [old] } = await pg.query('SELECT * FROM journal WHERE ns_id = $1 AND path = $2 AND rev = $3', [req.params.ns, path, rev]);
  if (!old || old.deleted) return fail(res, 404, 'NO_SUCH_VERSION');
  const { rows: [cur] } = await pg.query('SELECT rev FROM files WHERE ns_id = $1 AND path = $2', [req.params.ns, path]);
  // Restoring = committing the old block list as a new revision. No bytes move at all.
  res.json(await commit({ ns: req.params.ns, path, blocks: old.blocks, size: Number(old.size), baseRev: cur.rev, user: req.user, device }));
}));

app.use((err, _req, res, _next) => {
  console.error(`[${config.instance}]`, err);
  res.status(500).json({ error: err.message });
});

app.listen(config.port, () => console.log(`[${config.instance}] listening on :${config.port}`));
