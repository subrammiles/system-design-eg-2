// End-to-end walkthrough against the running stack (docker compose up -d --build).
// Devices are real folders in the OS temp directory, synced by src/client/device.js.
// Every step asserts; exits non-zero on the first failure. Re-runnable (new users every run).
//   node scripts/demo.js           (~15 s)
import assert from 'node:assert/strict';
import { randomBytes, randomUUID } from 'node:crypto';
import { cp, mkdir, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Device } from '../src/client/device.js';
import { cdcChunks, fixedChunks, sha256 } from '../src/shared/chunker.js';

const API1 = process.env.API1_URL ?? 'http://localhost:8370';
const API2 = process.env.API2_URL ?? 'http://localhost:8371';
const RUN = randomUUID().slice(0, 6);
const ROOT = join(tmpdir(), `dropbox-demo-${RUN}`);

const step = (t) => console.log(`\n\x1b[1m▶ ${t}\x1b[0m`);
const ok = (t) => console.log(`  \x1b[32m✔\x1b[0m ${t}`);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const kb = (n) => (n < 1024 ? `${n} B` : n < 1048576 ? `${(n / 1024).toFixed(1)} KB` : `${(n / 1048576).toFixed(2)} MB`);
const u = (name) => `${name}-${RUN}`;

async function api(base, user, method, path, body, raw) {
  const headers = { 'X-User': user };
  if (body) headers['content-type'] = 'application/json';
  const res = await fetch(`${base}${path}`, { method, headers, body: raw ?? (body && JSON.stringify(body)) });
  return { status: res.status, body: await res.json() };
}
const newNs = async (user, name) => (await api(API1, user, 'POST', '/namespaces', { name })).body.id;
const device = (user, name, ns, base = API1) => new Device({ api: base, user, name, ns, dir: join(ROOT, `${user}-${name}`) });
const read = (d, p) => readFile(join(d.dir, p)).catch(() => null);
const write = async (d, p, data) => { await mkdir(join(d.dir, p, '..'), { recursive: true }); await writeFile(join(d.dir, p), data); };
const same = async (a, b, p) => { const [x, y] = [await read(a, p), await read(b, p)]; return x && y && x.equals(y); };
const delta = (d) => { const s = { ...d.stats }; return () => ({ up: d.stats.uploaded - s.uploaded, down: d.stats.downloaded - s.downloaded }); };

async function waitFor(what, fn, ms = 10000) {
  const t0 = Date.now();
  for (;;) {
    const v = await fn().catch(() => null);
    if (v) return v;
    if (Date.now() - t0 > ms) throw new Error(`timed out waiting for: ${what}`);
    await sleep(50);
  }
}

async function main() {
  for (const a of [API1, API2]) await waitFor(a, async () => (await fetch(`${a}/health`)).ok, 60000);
  const alice = u('alice');
  const home = await newNs(alice, 'Alice home');
  const laptop = device(alice, 'laptop', home, API1);
  const phone = device(alice, 'phone', home, API2); // different API instance on purpose
  await mkdir(laptop.dir, { recursive: true }); await mkdir(phone.dir, { recursive: true });
  let stopPhone = phone.live();

  step('Save on the laptop, appears on the phone (long-poll, across API instances)');
  const photo = randomBytes(1536 * 1024);
  await write(laptop, 'notes.txt', 'Groceries: milk, eggs\n');
  await write(laptop, 'photos/trip.jpg', photo);
  const up1 = delta(laptop);
  await laptop.sync();
  const t0 = Date.now();
  await waitFor('phone has both files', async () => (await same(laptop, phone, 'notes.txt')) && (await same(laptop, phone, 'photos/trip.jpg')));
  ok(`laptop uploaded ${kb(up1().up)} as ${cdcChunks(photo).length + 1} blocks; phone (long-polling api-2) had both files ${Date.now() - t0} ms after the commit`);

  step('Dedupe: a copy of a file uploads nothing');
  const up2 = delta(laptop); const down2 = delta(phone);
  await cp(join(laptop.dir, 'photos/trip.jpg'), join(laptop.dir, 'photos/trip-copy.jpg'));
  await laptop.sync();
  await waitFor('copy on phone', () => same(laptop, phone, 'photos/trip-copy.jpg'));
  assert.equal(up2().up, 0);
  assert.equal(down2().down, 0);
  ok('1.5 MB copy -> uploaded 0 B (every block already on the server) and downloaded 0 B (already on the phone)');

  step('Delta sync: insert 100 bytes at the start of a 1.5 MB file');
  const edited = Buffer.concat([randomBytes(100), photo]);
  const up3 = delta(laptop); const down3 = delta(phone);
  await write(laptop, 'photos/trip.jpg', edited);
  await laptop.sync();
  await waitFor('edit on phone', () => same(laptop, phone, 'photos/trip.jpg'));
  const fixedChanged = fixedChunks(edited).filter((c) => !new Set(fixedChunks(photo).map(sha256)).has(sha256(c))).length;
  assert.ok(up3().up < 140 * 1024, `uploaded ${up3().up}`);
  assert.ok(down3().down < 140 * 1024, `downloaded ${down3().down}`);
  ok(`content-defined chunking: uploaded ${kb(up3().up)}, phone downloaded ${kb(down3().down)}`);
  ok(`fixed-size chunks would have shifted: ${fixedChanged}/${fixedChunks(edited).length} blocks changed -> ~1.5 MB again`);

  step('Dedupe across users, but a block hash is not a key to someone else\'s data');
  const bob = u('bob');
  const bobLaptop = device(bob, 'laptop', await newNs(bob, 'Bob home'));
  await write(bobLaptop, 'same-photo.jpg', photo);
  await bobLaptop.sync();
  assert.equal(bobLaptop.stats.uploaded, 0);
  ok('bob saves the same 1.5 MB photo -> uploaded 0 B (content-addressed storage is global)');
  const anyBlock = sha256(cdcChunks(photo)[3]);
  const snoop = await api(API1, u('mallory'), 'GET', `/blocks/${anyBlock}`);
  assert.equal(snoop.status, 404);
  ok('mallory asks for one of those blocks by hash -> 404 (served only if one of YOUR files uses it)');

  step('Integrity: the server verifies every block and every commit');
  const bad = await api(API1, alice, 'PUT', `/blocks/${'0'.repeat(64)}`, null, Buffer.from('not what the hash says'));
  assert.equal(bad.status, 400);
  ok(`upload whose bytes don't match its hash -> 400 ${bad.body.error}`);
  const ghost = sha256(randomBytes(32));
  const miss = await api(API1, alice, 'POST', `/ns/${home}/commit`, { path: 'ghost.bin', blocks: [ghost], size: 32, baseRev: 0 });
  assert.equal(miss.status, 409);
  assert.deepEqual(miss.body.missing, [ghost]);
  ok('commit pointing at a block never uploaded -> 409 MISSING_BLOCKS with the list to upload first');

  step('Offline edits on two devices: nothing is lost, the loser becomes a "conflicted copy"');
  stopPhone();
  await write(laptop, 'notes.txt', 'Groceries: milk, eggs, bread\n');
  await write(phone, 'notes.txt', 'Groceries: milk, eggs, coffee\n');
  const r1 = await laptop.sync();
  const r2 = await phone.sync();
  await laptop.sync();
  const copy = r2.pushed.find((p) => p.conflict)?.path;
  assert.equal(r1.pushed[0].conflict, false);
  assert.match(copy, /^notes \(phone's conflicted copy \d{4}-\d{2}-\d{2}\)\.txt$/);
  assert.equal(String(await read(phone, 'notes.txt')), 'Groceries: milk, eggs, bread\n');
  assert.equal(String(await read(laptop, copy)), 'Groceries: milk, eggs, coffee\n');
  ok('laptop synced first -> notes.txt = "...bread" (rev 2)');
  ok(`phone synced second (baseRev 1 is stale) -> its edit saved as "${copy}"`);
  ok('both devices now have both files: the user merges them, no edit silently overwritten');

  step('Version history and restore (no bytes move)');
  const hist = (await api(API1, alice, 'GET', `/ns/${home}/history?path=notes.txt`)).body;
  assert.deepEqual(hist.map((h) => h.rev), [2, 1]);
  const up4 = delta(laptop);
  const restored = await api(API2, alice, 'POST', `/ns/${home}/restore`, { path: 'notes.txt', rev: 1, device: 'web' });
  assert.equal(restored.body.rev, 3);
  await laptop.sync(); await phone.sync();
  assert.equal(String(await read(laptop, 'notes.txt')), 'Groceries: milk, eggs\n');
  assert.equal(String(await read(phone, 'notes.txt')), 'Groceries: milk, eggs\n');
  assert.equal(up4().up, 0);
  ok(`history: revs ${hist.map((h) => `${h.rev} (${h.device})`).join(', ')}; restore rev 1 -> new rev 3 = the old block list, 0 B uploaded`);

  step('Delete syncs, and deleted files stay restorable');
  stopPhone = phone.live();
  await rm(join(phone.dir, 'photos/trip-copy.jpg'));
  await phone.sync();
  await laptop.sync();
  assert.equal(await read(laptop, 'photos/trip-copy.jpg'), null);
  const back = await api(API1, alice, 'POST', `/ns/${home}/restore`, { path: 'photos/trip-copy.jpg', rev: 1 });
  assert.equal(back.status, 200);
  await laptop.sync();
  assert.ok((await read(laptop, 'photos/trip-copy.jpg'))?.equals(photo));
  await waitFor('restored on the phone', () => same(laptop, phone, 'photos/trip-copy.jpg'));
  ok('phone deletes trip-copy.jpg -> gone from the laptop -> restored from history -> back on both');

  step('Shared folder: editors sync both ways, viewers read only, strangers nothing');
  const team = await newNs(alice, 'Team');
  await api(API1, alice, 'POST', `/namespaces/${team}/members`, { user: bob, role: 'editor' });
  await api(API1, alice, 'POST', `/namespaces/${team}/members`, { user: u('dave'), role: 'viewer' });
  const aliceTeam = device(alice, 'team-laptop', team, API1);
  const bobTeam = device(bob, 'team-laptop', team, API2);
  await mkdir(bobTeam.dir, { recursive: true });
  const stopBob = bobTeam.live();
  await write(aliceTeam, 'plan.md', '# Q1 plan\n- ship sync\n');
  await aliceTeam.sync();
  await waitFor('bob gets plan.md', () => same(aliceTeam, bobTeam, 'plan.md'));
  await write(bobTeam, 'plan.md', '# Q1 plan\n- ship sync\n- add sharing\n');
  await bobTeam.sync();
  await aliceTeam.sync();
  assert.equal(String(await read(aliceTeam, 'plan.md')), '# Q1 plan\n- ship sync\n- add sharing\n');
  ok('alice writes plan.md -> bob (editor) receives it live -> bob edits -> alice receives his edit');
  const daveWrite = await api(API1, u('dave'), 'POST', `/ns/${team}/commit`, { path: 'x.txt', blocks: [], size: 0, baseRev: 0 });
  const daveRead = await api(API1, u('dave'), 'GET', `/ns/${team}/snapshot`);
  const malloryRead = await api(API1, u('mallory'), 'GET', `/ns/${team}/snapshot`);
  assert.equal(daveWrite.status, 403); assert.equal(daveRead.status, 200); assert.equal(malloryRead.status, 403);
  ok(`dave (viewer): read 200, write 403 ${daveWrite.body.error}; mallory: 403 ${malloryRead.body.error}`);
  stopBob();

  step('A new device starts from a snapshot, not from the whole history');
  const tablet = device(alice, 'tablet', home, API2);
  await tablet.initialSync();
  const files = [...(await tablet.localFiles()).keys()].sort();
  assert.deepEqual(files, ['notes (phone\'s conflicted copy ' + copy.match(/\d{4}-\d{2}-\d{2}/)[0] + ').txt', 'notes.txt', 'photos/trip-copy.jpg', 'photos/trip.jpg'].sort());
  assert.ok(tablet.stats.downloaded < 1.7 * 1024 * 1024, `downloaded ${tablet.stats.downloaded}`);
  ok(`tablet: ${files.length} files (deleted ones skipped); downloaded ${kb(tablet.stats.downloaded)} for 3 MB of files (shared blocks fetched once)`);

  stopPhone();
  await rm(ROOT, { recursive: true, force: true });
  console.log('\n\x1b[32mAll checks passed.\x1b[0m');
}

main().catch(async (err) => {
  console.error('\n\x1b[31mFAILED:\x1b[0m', err.message);
  await rm(ROOT, { recursive: true, force: true }).catch(() => {});
  process.exit(1);
});
