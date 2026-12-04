import assert from 'node:assert/strict';
import { test } from 'node:test';
import { cleanPath, conflictedName } from '../src/shared/paths.js';

test('unsafe paths are rejected', () => {
  for (const p of ['', '/etc/passwd', '../x', 'a/../b', 'a//b', './a', 'a/', 42, null]) assert.equal(cleanPath(p), null, String(p));
  assert.equal(cleanPath('docs\\notes.txt'), 'docs/notes.txt');
  assert.equal(cleanPath('a/b c/d.txt'), 'a/b c/d.txt');
});

test("conflicted copies keep the folder and the extension", () => {
  const d = new Date('2026-12-04T10:00:00Z');
  assert.equal(conflictedName('docs/notes.txt', 'phone', d), "docs/notes (phone's conflicted copy 2026-12-04).txt");
  assert.equal(conflictedName('Makefile', 'laptop', d), "Makefile (laptop's conflicted copy 2026-12-04)");
  assert.equal(conflictedName('.env', 'laptop', d), ".env (laptop's conflicted copy 2026-12-04)");
  assert.equal(conflictedName('a/archive.tar.gz', 'pc', d), "a/archive.tar (pc's conflicted copy 2026-12-04).gz");
});
