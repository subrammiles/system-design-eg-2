import assert from 'node:assert/strict';
import { test } from 'node:test';
import { feeFor, format, validateAmount } from '../src/shared/money.js';
import { canMove } from '../src/shared/intents.js';

test('fee = 2.9% + 30, in integer minor units', () => {
  assert.equal(feeFor(10000), 320);   // $100.00 -> $3.20
  assert.equal(feeFor(1999), 88);     // 57.97 rounds to 58, + 30
  assert.equal(feeFor(50), 31);
});

test('amounts must be integers in the minor unit, above the minimum, in a known currency', () => {
  assert.equal(validateAmount(10000, 'usd'), null);
  assert.match(validateAmount(10.5, 'usd'), /integer/);
  assert.match(validateAmount(49, 'usd'), /at least/);
  assert.match(validateAmount(100, 'xyz'), /currency/);
  assert.equal(format(123456, 'usd'), '1234.56 USD');
  assert.equal(format(500, 'jpy'), '500 JPY');
});

test('the PaymentIntent state machine only allows legal moves', () => {
  assert.ok(canMove('requires_payment_method', 'processing'));
  assert.ok(canMove('processing', 'requires_payment_method')); // declined: try another card
  assert.ok(canMove('requires_capture', 'canceled'));
  assert.ok(!canMove('succeeded', 'canceled'));                // refund instead
  assert.ok(!canMove('canceled', 'processing'));
  assert.ok(!canMove('requires_payment_method', 'succeeded')); // never skip authorization
});
