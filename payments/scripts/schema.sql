-- Owned by api_svc.
CREATE TABLE IF NOT EXISTS merchants (
  id             text PRIMARY KEY,
  name           text NOT NULL,
  api_key_hash   text NOT NULL UNIQUE,   -- only the hash: a database leak doesn't leak keys
  webhook_url    text,
  webhook_secret text NOT NULL,
  created_at     timestamptz NOT NULL DEFAULT now()
);

-- Stripe-style idempotency: the first request with a key runs, every retry gets its stored response.
CREATE TABLE IF NOT EXISTS idempotency_keys (
  merchant_id   text NOT NULL,
  key           text NOT NULL,
  request_hash  text NOT NULL,
  status        text NOT NULL,           -- in_progress | done
  response_code int,
  response_body jsonb,
  created_at    timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (merchant_id, key)
);

CREATE TABLE IF NOT EXISTS payment_intents (
  id                text PRIMARY KEY,    -- pi_...
  merchant_id       text NOT NULL REFERENCES merchants (id),
  amount            bigint NOT NULL,     -- minor units
  currency          text NOT NULL,
  status            text NOT NULL,
  capture_method    text NOT NULL,       -- automatic | manual
  payment_method    text,                -- pm_... (a token; the API never sees the card number)
  card_brand        text,
  card_last4        text,
  amount_capturable bigint NOT NULL DEFAULT 0,
  amount_received   bigint NOT NULL DEFAULT 0,
  amount_refunded   bigint NOT NULL DEFAULT 0,
  attempt           int NOT NULL DEFAULT 0,
  acquirer_ref      text UNIQUE,         -- idempotency reference sent to the bank, per attempt
  auth_id           text,
  last_error        text,
  created_at        timestamptz NOT NULL DEFAULT now(),
  updated_at        timestamptz NOT NULL DEFAULT now(),
  CHECK (amount_refunded <= amount_received)
);
CREATE INDEX IF NOT EXISTS pi_processing ON payment_intents (updated_at) WHERE status = 'processing';

CREATE TABLE IF NOT EXISTS refunds (
  id             text PRIMARY KEY,       -- re_...
  payment_intent text NOT NULL REFERENCES payment_intents (id),
  amount         bigint NOT NULL,
  status         text NOT NULL,          -- pending | succeeded | failed
  created_at     timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS payouts (
  id          text PRIMARY KEY,
  merchant_id text NOT NULL,
  amount      bigint NOT NULL,
  currency    text NOT NULL,
  created_at  timestamptz NOT NULL DEFAULT now()
);

-- DOUBLE-ENTRY LEDGER. Money is never a column that gets updated; it is a list of immutable
-- entries, and every transaction's entries sum to zero (money moves, it is never created).
--   capture 100.00:  acquirer:receivable +10000, merchant:M:pending -9680, platform:fees -320
-- Sign convention: + = debit, - = credit. A merchant's balance is minus the sum of its account.
CREATE TABLE IF NOT EXISTS ledger_txns (
  id         bigserial PRIMARY KEY,
  kind       text NOT NULL,              -- capture | settle | refund | payout
  ref        text NOT NULL,              -- what it books (pi_..., re_..., po_...)
  created_at timestamptz NOT NULL DEFAULT now(),
  UNIQUE (kind, ref)                     -- the same thing can never be booked twice
);
CREATE TABLE IF NOT EXISTS ledger_entries (
  id       bigserial PRIMARY KEY,
  txn_id   bigint NOT NULL REFERENCES ledger_txns (id),
  account  text NOT NULL,
  currency text NOT NULL,
  amount   bigint NOT NULL
);
CREATE INDEX IF NOT EXISTS ledger_account ON ledger_entries (account);

-- The database itself refuses an unbalanced transaction (checked at COMMIT, after all entries)...
CREATE OR REPLACE FUNCTION ledger_balanced() RETURNS trigger AS $$
BEGIN
  IF (SELECT coalesce(sum(amount), 0) FROM ledger_entries WHERE txn_id = NEW.txn_id) <> 0 THEN
    RAISE EXCEPTION 'ledger transaction % does not balance', NEW.txn_id;
  END IF;
  RETURN NULL;
END $$ LANGUAGE plpgsql;
DROP TRIGGER IF EXISTS ledger_balanced ON ledger_entries;
CREATE CONSTRAINT TRIGGER ledger_balanced AFTER INSERT ON ledger_entries
  DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION ledger_balanced();

-- ...and any attempt to edit history. Mistakes are fixed with a new, reversing transaction.
CREATE OR REPLACE FUNCTION ledger_append_only() RETURNS trigger AS $$
BEGIN
  RAISE EXCEPTION 'the ledger is append-only: post a reversing transaction instead';
END $$ LANGUAGE plpgsql;
DROP TRIGGER IF EXISTS ledger_append_only ON ledger_entries;
CREATE TRIGGER ledger_append_only BEFORE UPDATE OR DELETE ON ledger_entries
  FOR EACH ROW EXECUTE FUNCTION ledger_append_only();

-- Events + webhook deliveries are written in the SAME transaction as the state change (outbox).
CREATE TABLE IF NOT EXISTS events (
  id          text PRIMARY KEY,          -- evt_...
  merchant_id text NOT NULL,
  type        text NOT NULL,
  data        jsonb NOT NULL,
  created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS webhook_deliveries (
  event_id        text PRIMARY KEY REFERENCES events (id),
  status          text NOT NULL DEFAULT 'pending',   -- pending | delivered | failed
  attempts        int NOT NULL DEFAULT 0,
  next_attempt_at timestamptz NOT NULL DEFAULT now(),
  last_error      text,
  delivered_at    timestamptz
);
CREATE INDEX IF NOT EXISTS webhook_due ON webhook_deliveries (next_attempt_at) WHERE status = 'pending';
