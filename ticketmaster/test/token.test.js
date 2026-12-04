import assert from 'node:assert/strict';
import { test } from 'node:test';
import { signAccess, verifyAccess } from '../src/shared/token.js';

const S = 'secret';
const now = 1_000_000;
const tok = signAccess(S, { event: 'e1', user: 'u1', ttlS: 60, now });

test('a valid token for the right event and user passes', () => {
  assert.equal(verifyAccess(S, tok, { event: 'e1', user: 'u1', now: now + 1000 }), null);
});

test('tokens are bound to one event and one user', () => {
  assert.match(verifyAccess(S, tok, { event: 'e2', user: 'u1', now }), /another event or user/);
  assert.match(verifyAccess(S, tok, { event: 'e1', user: 'u2', now }), /another event or user/);
});

test('expired, tampered, forged or missing tokens fail', () => {
  assert.match(verifyAccess(S, tok, { event: 'e1', user: 'u1', now: now + 61_000 }), /expired/);
  const [payload, sig] = tok.split('.');
  const forgedPayload = Buffer.from(JSON.stringify({ e: 'e1', u: 'bot', exp: now + 60_000 })).toString('base64url');
  assert.match(verifyAccess(S, `${forgedPayload}.${sig}`, { event: 'e1', user: 'bot', now }), /invalid/);
  assert.match(verifyAccess('other-secret', tok, { event: 'e1', user: 'u1', now }), /invalid/);
  assert.match(verifyAccess(S, `${payload}.x`, { event: 'e1', user: 'u1', now }), /invalid/);
  assert.match(verifyAccess(S, undefined, { event: 'e1', user: 'u1', now }), /missing/);
});
