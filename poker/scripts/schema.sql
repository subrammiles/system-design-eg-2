CREATE TABLE IF NOT EXISTS users (user_id TEXT PRIMARY KEY, name TEXT NOT NULL, rating INT NOT NULL DEFAULT 1200, created_at TIMESTAMPTZ NOT NULL DEFAULT now());
-- double-entry ledger
CREATE TABLE IF NOT EXISTS accounts (account TEXT PRIMARY KEY, balance BIGINT NOT NULL DEFAULT 0, allow_negative BOOLEAN NOT NULL DEFAULT false, CHECK (allow_negative OR balance >= 0));
CREATE TABLE IF NOT EXISTS ledger_txns (txn_id TEXT PRIMARY KEY, kind TEXT NOT NULL, ref TEXT NOT NULL UNIQUE, amount BIGINT NOT NULL, from_account TEXT NOT NULL, to_account TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS ledger_entries (txn_id TEXT NOT NULL REFERENCES ledger_txns, account TEXT NOT NULL, amount BIGINT NOT NULL);
CREATE INDEX IF NOT EXISTS ledger_entries_account ON ledger_entries (account);
-- buy-in saga state: PENDING (chips in escrow) -> SEATED | REFUNDED
CREATE TABLE IF NOT EXISTS buyins (txn_id TEXT PRIMARY KEY, user_id TEXT NOT NULL, table_id TEXT NOT NULL, amount BIGINT NOT NULL, status TEXT NOT NULL CHECK (status IN ('PENDING', 'SEATED', 'REFUNDED')), created_at TIMESTAMPTZ NOT NULL DEFAULT now());
-- slow path: every finished hand, for history, replays, compliance and fraud analysis
CREATE TABLE IF NOT EXISTS hands (table_id TEXT NOT NULL, hand_no INT NOT NULL, summary JSONB NOT NULL, archived_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY (table_id, hand_no));
CREATE TABLE IF NOT EXISTS fraud_flags (id BIGSERIAL PRIMARY KEY, kind TEXT NOT NULL, users TEXT[] NOT NULL, table_id TEXT, detail TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now(), UNIQUE (kind, users));
