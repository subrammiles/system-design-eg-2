// Double-entry chip ledger. Every movement is one transaction with two entries that sum to zero:
//   deposit   house:cashier -> wallet:{user}
//   buy-in    wallet:{user} -> escrow:{table}      (the chips are now "on the table")
//   cash-out  escrow:{table} -> wallet:{user}
//   refund    escrow:{table} -> wallet:{user}      (saga compensation: the seat could not be taken)
// Hands move chips between players INSIDE the table (in memory, event-sourced); the escrow total only
// changes when chips enter or leave the table. Wallets can never go negative (CHECK constraint).
import { randomBytes } from 'node:crypto';

const negativeOk = (a) => a.startsWith('house:');
/** Idempotent on `ref`: repeating a transfer returns the original transaction. Must run inside a DB transaction. */
export async function transfer(c, { from, to, amount, kind, ref }) {
  if (!(Number.isInteger(amount) && amount > 0)) throw Object.assign(new Error('amount must be a positive integer'), { code: 'BAD_AMOUNT' });
  const prior = (await c.query('SELECT txn_id FROM ledger_txns WHERE ref = $1', [ref])).rows[0];
  if (prior) return { txn_id: prior.txn_id, duplicate: true };
  const txn = `tx_${randomBytes(6).toString('hex')}`;
  await c.query('INSERT INTO accounts (account, balance, allow_negative) VALUES ($1, 0, $2), ($3, 0, $4) ON CONFLICT DO NOTHING', [from, negativeOk(from), to, negativeOk(to)]);
  // lock both balances in a fixed order: two transfers between the same accounts can't deadlock
  for (const a of [from, to].sort()) await c.query('SELECT 1 FROM accounts WHERE account = $1 FOR UPDATE', [a]);
  try {
    await c.query('UPDATE accounts SET balance = balance - $2 WHERE account = $1', [from, amount]);
  } catch (e) {
    if (e.code === '23514') throw Object.assign(new Error('insufficient chips'), { code: 'INSUFFICIENT_FUNDS' });
    throw e;
  }
  await c.query('UPDATE accounts SET balance = balance + $2 WHERE account = $1', [to, amount]);
  await c.query('INSERT INTO ledger_txns (txn_id, kind, ref, amount, from_account, to_account) VALUES ($1, $2, $3, $4, $5, $6)', [txn, kind, ref, amount, from, to]);
  await c.query('INSERT INTO ledger_entries (txn_id, account, amount) VALUES ($1, $2, $3), ($1, $4, $5)', [txn, from, -amount, to, amount]);
  return { txn_id: txn, duplicate: false };
}
