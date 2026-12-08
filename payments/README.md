# Stripe-style payments

A runnable implementation of the "design a payment system / design Stripe" problem:

> A merchant creates a payment → the customer's card is charged → money lands in the merchant's
> balance → the merchant gets a webhook → later the money is paid out to their bank

The hard parts get the most attention:
- **never charge twice, never lose a charge**, even when requests are retried, run concurrently or time out;
- **money is never created or destroyed**: every cent is in a double-entry ledger that must sum to zero;
- **card numbers stay in one small, isolated place** (the PCI scope).

| Requirement | Built here as |
|---|---|
| Accept card details safely | A separate **card vault** service. The card number (PAN) is checked (Luhn, expiry), **envelope-encrypted** (AES-256-GCM with a per-card data key, wrapped by a master key), and swapped for a `pm_...` token. The CVC is checked and thrown away. Everything else only ever sees the token. |
| PCI scope isolation | Separate Postgres **roles and schemas**: `vault_svc` owns `vault.cards`, while `api_svc` owns `pay.*` and gets *permission denied* on the vault. Only the vault decrypts PANs and talks to the bank with them. |
| Charge a card | **PaymentIntent** state machine: `requires_payment_method → processing → succeeded / requires_capture / requires_payment_method (declined) / canceled`. Every transition is a conditional `UPDATE ... WHERE status = <expected>`, so concurrent confirms can't both win. |
| Retries never double-charge | **Idempotency keys** (Stripe semantics): the first response is stored and replayed; a retry while the first is still running gets 409; reusing a key with different parameters gets 400; a 5xx isn't stored, so the request can be retried. The bank call is idempotent too, on `payment_intent:attempt`. |
| Authorize now, capture later | `capture_method: manual` puts a hold on the card. `capture` takes some or all of it, and `cancel` voids the hold at the bank. |
| Refunds | Partial or full. The amount is **reserved first** with a conditional update (`amount_refunded + x <= amount_received`), so 5 concurrent refunds can't exceed the charge. A failed refund at the bank rolls the reservation back. |
| Bank timeout: did it go through? | The outcome is **unknown**, so the payment stays `processing` and is not marked failed. A **reconciler** asks the bank about that exact reference and applies the answer. The conditional update plus the ledger's `UNIQUE (kind, ref)` book it once, even if the late reply and the reconciler race. |
| Money accounting | A **double-entry ledger**: each capture books `receivable +gross`, `merchant pending −net` and `platform fees −fee`. A deferred **constraint trigger** rejects any transaction whose entries don't sum to zero at COMMIT, and another trigger makes entries **append-only**. Balances are sums over the ledger, never a mutable column. |
| Merchant notifications | **Outbox** pattern: the event row and its webhook delivery are written in the same DB transaction as the state change. A worker claims deliveries (`FOR UPDATE SKIP LOCKED`, lease) and POSTs them **HMAC-signed** (`t=…,v1=…`, timestamp tolerance against replays). It retries with exponential backoff. The merchant verifies the raw body and dedupes on the event id. |
| Payouts | Captured money is *pending* until settlement (here 3 s; T+2 days in real life), then *available*. A payout locks the merchant row, **then** reads the balance, so concurrent payouts can't overdraw. |
| Do our books match the bank? | **Settlement reconciliation** compares the bank's report with our payments: `matched`, `missing_in_ledger` (money moved that we never booked), `missing_at_bank`, `amount_mismatch`. |

## Architecture

```
 merchant server ──Bearer sk_...──► api (:8380)  ─── Postgres schema pay (role api_svc)
   ▲   (Idempotency-Key)              │  idempotency_keys, payment_intents, refunds, payouts,
   │                                  │  ledger_txns/ledger_entries (zero-sum + append-only triggers),
   │                                  │  events + webhook_deliveries (outbox)
   │                                  │ X-Internal-Token
 browser ──card number──► vault (:8381) ── Postgres schema vault (role vault_svc): encrypted PANs
                                      │ PAN, only from here
                                      ▼
                               acquirer / bank (:8382)  simulated: authorize, capture, void, refund,
                                      ▲                 lookup by reference, settlement report
          reconciler ─────────────────┘  processing too long? ask the bank. Then settle pending -> available
          webhooks worker ── signed POST, retry with backoff ──► merchant /webhooks (:8383)
```

| Component | Code |
|---|---|
| Merchant API: intents, refunds, balance, payouts, idempotency, reconciliation | [src/api/server.js](src/api/server.js) |
| Card vault: tokenize, decrypt only to authorize | [src/vault/server.js](src/vault/server.js), [src/vault/card.js](src/vault/card.js) |
| Applying an authorization result (shared by API and reconciler) | [src/shared/outcomes.js](src/shared/outcomes.js) |
| Double-entry ledger | [src/shared/ledger.js](src/shared/ledger.js), triggers in [scripts/schema.sql](scripts/schema.sql) |
| Fees, amounts, state machine | [src/shared/money.js](src/shared/money.js), [src/shared/intents.js](src/shared/intents.js) |
| Webhook signing | [src/shared/signature.js](src/shared/signature.js) |
| Workers: webhook delivery, reconciler + settlement | [src/workers/webhooks.js](src/workers/webhooks.js), [src/workers/reconciler.js](src/workers/reconciler.js) |
| Simulated bank, simulated merchant | [src/acquirer/server.js](src/acquirer/server.js), [src/merchant/server.js](src/merchant/server.js) |
| Roles, schemas, tables | [scripts/roles.sql](scripts/roles.sql), [scripts/vault.sql](scripts/vault.sql), [scripts/schema.sql](scripts/schema.sql) |

## Run it

```bash
docker compose up -d --build     # api :8380, vault :8381, bank :8382, merchant :8383, postgres :5462
npm install && npm test          # fees, amounts, state machine, Luhn, envelope encryption, webhook signatures
npm run demo                     # every step asserts, ~20 s, re-runnable
docker compose down -v
```

Demo timings in `docker-compose.yml`: bank timeout 2 s, settlement after 3 s, webhook retry base 500 ms.
Test cards: `4242 4242 4242 4242` approved, `4000 0000 0000 0002` declined,
`4000 0000 0000 9995` insufficient funds, `4000 0000 0000 0259` approved but the bank answers after 5 s.

### Demo output

```
▶ Tokenization: the card number goes to the vault, everything else sees pm_...
  ✔ 4242 4242 4242 4242 -> pm_d71e3508a6a9c0491763; a mistyped number -> 402 incorrect_number (Luhn check, no bank call)
  ✔ the API's database role reading vault.cards -> "permission denied for schema vault"

▶ A $100.00 payment, and the double-entry ledger behind it
  ✔ pi_1f42c7293b5da92ab65f: succeeded, card visa ...4242
  ✔ ledger: acquirer:receivable +$100.00, platform:fees $-3.20, merchant:shop:pending $-96.80 (sums to 0)
  ✔ merchant balance: pending $96.80 (= $100 - 2.9% - 30c), available $0.00

▶ Idempotency keys: a retried request never charges twice
  ✔ same key twice -> same pi_49b830e4d1fc2a608cf9 (2nd response replayed, Idempotent-Replayed: true); same key, other amount -> 400 idempotency_key_reused
  ✔ 5 simultaneous requests, one key -> 1 PaymentIntent (200, 409, 409, 409, 409): 409 = "first one still running, retry"

▶ Declined card, then another card on the same PaymentIntent
  ✔ card ...0002 -> 402, status requires_payment_method (generic_decline); confirm with ...4242 -> succeeded

▶ Authorize now, capture later (hotels, marketplaces): partial capture, or cancel to release the hold
  ✔ authorized $50.00 -> captured $30.00 (the other $20.00 is released, never taken); a second hold canceled -> voided at the bank

▶ Refunds: partial, too much, and five at once
  ✔ refund $20 -> ok; $90 more -> 400 (only $80 left); 5 x $20 at once -> exactly 4 succeed: refunded $100.00 of $100, never more

▶ The bank times out: the outcome is UNKNOWN, so we ask instead of guessing
  ✔ no answer from the bank within 2 s -> status "processing" (not failed: it may have gone through)
  ✔ reconciler looked up reference pi_cf9bbfbe5900af96678f:1 at the bank -> approved -> succeeded after 3.9 s, booked once, charged once

▶ Webhooks: signed, retried until the merchant says 200, deduplicated by event id
  ✔ merchant returned 500 twice -> retried with backoff -> delivered on attempt 3 (evt_1a8ce54733666aea1e5f)
  ✔ a forged "payment succeeded" webhook (wrong secret) -> merchant rejects it: 400 signature mismatch

▶ Settlement and payouts: only available money can leave, one payout at a time
  ✔ after the settlement delay: pending $0.00, available $193.41
  ✔ payout of available + 1c -> 400; 5 simultaneous payouts of half -> exactly 2 paid, $0.01 left (row lock, then read)

▶ The ledger defends itself
  ✔ editing an entry -> "the ledger is append-only: post a reversing transaction instead"
  ✔ a transaction that creates $1 from nothing -> COMMIT fails: "ledger transaction 22 does not balance"

▶ Load: 200 payments at once for one merchant
  ✔ 200 payments in 1.4 s; merchant balance $9031.48 to the cent
  ✔ whole ledger: 649 entries, sum = 0, unbalanced transactions = 0

▶ Reconciliation: our books vs the bank's settlement report
  ✔ 207 transactions match the bank exactly, including the timed-out one
  ✔ a capture at the bank that we never booked (rogue-5d3ef7, $7.77) -> flagged as missing_in_ledger for investigation

All checks passed.
```

## Design notes

- **Why "unknown" is a real state.** When the bank call times out, the money may or may not have
  moved. Marking the payment *failed* invites the customer to pay again (double charge). Retrying
  blindly can charge twice too, unless the bank call is idempotent. Here it is: every attempt has a
  reference, and the reconciler *asks* the bank about that reference instead of guessing. This is the
  single most important idea in payments interviews.
- **Why idempotency at two levels.** The merchant's `Idempotency-Key` protects the API from client
  retries. The `payment_intent:attempt` reference protects the bank call from *our* retries and
  races. Either alone leaves a gap.
- **Why a ledger instead of a `balance` column.** A balance column can be updated wrong and the
  evidence is gone. A ledger is append-only. Every movement is a transaction whose entries sum to
  zero, so a balance is always explainable, and the whole ledger summing to zero proves no money was
  created. Mistakes are fixed with reversing entries, like accountants do. The rule is enforced in
  the database (a deferred constraint trigger), not only in application code.
- **Sign convention.** Accounts the platform *has* (money at the bank) are positive; accounts it
  *owes* (merchant balances, fee revenue) are negative. The merchant's balance is `-sum(entries)`.
- **Why the vault is a separate service with its own DB role.** PCI DSS applies to every system
  that can see a card number. Keeping PANs in one tiny service, readable by one role, means the
  large API codebase is out of scope. A leaked API database dump holds tokens, not cards. Envelope
  encryption means the master key (an HSM/KMS in production) never touches bulk data, and each card
  can be re-keyed independently.
- **Why the outbox.** "Update the payment, then publish the event" as two steps loses the event if
  the process crashes in between, or sends an event for a change that rolled back. Writing both in
  one transaction makes them atomic. The worker delivers *at least once*, so merchants must dedupe
  on the event id (the demo's merchant does).
- **Why lock-then-read for payouts.** Reading the balance and then inserting the payout is a race:
  5 concurrent payouts all see the full balance. Locking the merchant row first serializes them per
  merchant without a global lock.
- **Scaling.** Everything is keyed by merchant, so the payments tables shard by `merchant_id`. The
  ledger is the hottest table and grows forever. Production systems partition it by time and keep
  running balances (snapshots) so a balance query doesn't sum all history.

## Bugs found while building it

1. **The webhook worker could starve.** The first claim query picked the oldest due deliveries,
   *then* filtered out merchants with no webhook URL. With enough URL-less events at the head of the
   queue, nothing was ever claimed. The filter moved inside the subquery that takes the lock.
2. **A merchant with no secret configured accepted everything.** `verify(null, ...)` compared
   against an HMAC keyed with an empty secret. The merchant now rejects all webhooks until a secret is set.
3. **The setup script couldn't retry.** It reused one pg `Client` across connection retries while
   Postgres was starting, and a pg client can only connect once. Each attempt now makes a fresh client.
4. **The demo's webhook-retry check could blame the wrong event.** "Fail the next 2 deliveries"
   could be used up by an earlier event still in flight. The demo now waits for the merchant's
   queue to drain first.

## Simplifications

- The bank (acquirer) is an in-memory service. Real card payments go through a network (Visa,
  Mastercard) to the issuing bank. 3-D Secure, card networks' tokenization and disputes
  (chargebacks) aren't modelled.
- One currency per payment, no FX. Fees are a flat 2.9% + 30c.
- The vault's master key is an environment variable; production uses an HSM or KMS and rotates it.
- Settlement is a timer. Real settlement arrives as a file from the bank once a day, and the
  reconciliation shown here runs against that file.
- The admin endpoints have no auth; they would live on an internal network.
