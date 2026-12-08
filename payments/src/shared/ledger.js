// Posting to the double-entry ledger. Each call books ONE transaction whose entries sum to zero.
// `(kind, ref)` is unique, so booking the same capture twice is a no-op (returns false), which is
// what makes retries, races between the API and the reconciler, and replays safe.
export const acct = {
  receivable: 'acquirer:receivable',       // money the card network owes us
  fees: 'platform:fees',                   // our revenue
  payoutsSent: 'bank:payouts_sent',        // money that left for merchants' bank accounts
  pending: (m) => `merchant:${m}:pending`, // owed to the merchant, not yet settled
  available: (m) => `merchant:${m}:available`,
};

export async function post(client, { kind, ref, currency, entries }) {
  if (entries.reduce((s, [, a]) => s + a, 0) !== 0) throw new Error(`unbalanced ${kind} ${ref}`);
  const { rows: [t] } = await client.query('INSERT INTO ledger_txns (kind, ref) VALUES ($1, $2) ON CONFLICT DO NOTHING RETURNING id', [kind, ref]);
  if (!t) return false; // already booked
  await client.query(
    'INSERT INTO ledger_entries (txn_id, account, currency, amount) SELECT $1, a, $2, x FROM unnest($3::text[], $4::bigint[]) AS e(a, x)',
    [t.id, currency, entries.map((e) => e[0]), entries.map((e) => e[1])]);
  return true;
}

/** What we owe the merchant on an account (liabilities are credits, i.e. negative sums). */
export async function owed(client, account) {
  const { rows: [r] } = await client.query('SELECT coalesce(sum(amount), 0)::bigint AS s FROM ledger_entries WHERE account = $1', [account]);
  return -Number(r.s);
}
