import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { test } from 'node:test';
import { DEFAULTS, cdcChunks, fixedChunks, sha256, toBlocks } from '../src/shared/chunker.js';

const file = randomBytes(1024 * 1024); // 1 MB of incompressible data

test('chunks reassemble to the original, and chunking is deterministic', () => {
  const chunks = cdcChunks(file);
  assert.ok(Buffer.concat(chunks).equals(file));
  assert.deepEqual(cdcChunks(file).map(sha256), chunks.map(sha256));
});

test('chunk sizes stay within [min, max]; the average is near min + avg', () => {
  const sizes = cdcChunks(file).map((c) => c.length);
  assert.ok(sizes.slice(0, -1).every((s) => s >= DEFAULTS.min && s <= DEFAULTS.max));
  const mean = file.length / sizes.length;
  assert.ok(mean > 6000 && mean < 16000, `mean chunk ${mean}`);
});

const changed = (a, b) => {
  const before = new Set(a.map(sha256));
  return b.filter((c) => !before.has(sha256(c))).length;
};

test('insert 100 bytes at the start: CDC re-uploads 1-2 blocks, fixed-size chunking re-uploads everything', () => {
  const edited = Buffer.concat([randomBytes(100), file]);
  const cdc = changed(cdcChunks(file), cdcChunks(edited));
  const fixed = changed(fixedChunks(file), fixedChunks(edited));
  assert.ok(cdc <= 2, `CDC changed ${cdc} blocks`);
  assert.equal(fixed, fixedChunks(edited).length);
});

test('an edit in the middle only touches the blocks around it', () => {
  const edited = Buffer.from(file);
  edited.write('hello world', 500_000);
  assert.ok(changed(cdcChunks(file), cdcChunks(edited)) <= 2);
});

test('identical content -> identical block addresses (dedupe across files and users)', () => {
  const a = toBlocks(Buffer.concat([file, file]));
  assert.ok(new Set(a.map((b) => b.hash)).size < a.length);
});
