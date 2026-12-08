import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { test } from 'node:test';
import { sign, verify } from '../src/shared/signature.js';
import { brandOf, decryptPan, encryptPan, expired, fingerprint, luhnValid } from '../src/vault/card.js';

test('Luhn catches typos', () => {
  assert.ok(luhnValid('4242424242424242'));
  assert.ok(!luhnValid('4242424242424241')); // one digit wrong
  assert.ok(!luhnValid('2442424242424242')); // two digits swapped
  assert.ok(!luhnValid('4242-4242'));
  assert.deepEqual(['4242424242424242', '5555555555554444', '378282246310005'].map(brandOf), ['visa', 'mastercard', 'amex']);
  assert.ok(expired(1, 2020) && !expired(12, 2099));
});

test('envelope encryption round-trips, and tampering is detected', () => {
  const master = randomBytes(32);
  const sealed = encryptPan(master, '4242424242424242');
  assert.equal(decryptPan(master, sealed), '4242424242424242');
  assert.ok(!sealed.panCipher.includes(Buffer.from('4242424242424242')));
  const tampered = { ...sealed, panCipher: Buffer.from(sealed.panCipher) };
  tampered.panCipher[tampered.panCipher.length - 1] ^= 1;
  assert.throws(() => decryptPan(master, tampered));
  assert.throws(() => decryptPan(randomBytes(32), sealed)); // wrong master key
  assert.equal(fingerprint(master, '4242424242424242'), fingerprint(master, '4242424242424242'));
});

test('webhook signatures: valid, tampered, wrong secret, replayed', () => {
  const body = JSON.stringify({ id: 'evt_1', type: 'payment_intent.succeeded' });
  const now = 1_800_000_000;
  const h = sign('whsec_a', body, now);
  assert.equal(verify('whsec_a', body, h, { now }), null);
  assert.match(verify('whsec_a', body.replace('evt_1', 'evt_2'), h, { now }), /mismatch/);
  assert.match(verify('whsec_b', body, h, { now }), /mismatch/);
  assert.match(verify('whsec_a', body, h, { now: now + 3600 }), /tolerance/);
  assert.match(verify('whsec_a', body, undefined, { now }), /missing/);
});
