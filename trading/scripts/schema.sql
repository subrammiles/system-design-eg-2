-- Exchange: the journal of every input it accepted, in sequence order. Replaying it rebuilds the books.
CREATE TABLE IF NOT EXISTS journal (
  seq        bigint PRIMARY KEY,               -- the exchange's global sequence number
  msg_id     text NOT NULL UNIQUE,             -- the stream message id: a redelivered message is journaled once
  body       jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);

-- Broker: customer accounts, cash and shares, with what open orders have reserved.
CREATE TABLE IF NOT EXISTS accounts (
  id        text PRIMARY KEY,
  name      text NOT NULL,
  cash      bigint NOT NULL CHECK (cash >= 0),                              -- cents
  cash_held bigint NOT NULL DEFAULT 0 CHECK (cash_held >= 0 AND cash_held <= cash)
);

CREATE TABLE IF NOT EXISTS positions (
  account_id text NOT NULL REFERENCES accounts(id),
  symbol     text NOT NULL,
  qty        bigint NOT NULL CHECK (qty >= 0),                              -- no short selling
  qty_held   bigint NOT NULL DEFAULT 0 CHECK (qty_held >= 0 AND qty_held <= qty),
  PRIMARY KEY (account_id, symbol)
);

CREATE TABLE IF NOT EXISTS orders (
  id              text PRIMARY KEY,
  account_id      text NOT NULL REFERENCES accounts(id),
  client_order_id text NOT NULL,
  symbol          text NOT NULL,
  side            text NOT NULL CHECK (side IN ('buy', 'sell')),
  type            text NOT NULL CHECK (type IN ('limit', 'market')),
  tif             text NOT NULL CHECK (tif IN ('day', 'ioc')),
  price           bigint NOT NULL,             -- limit price (for a market order: the collar)
  qty             bigint NOT NULL CHECK (qty > 0),
  filled_qty      bigint NOT NULL DEFAULT 0,
  filled_notional bigint NOT NULL DEFAULT 0,   -- sum(price * qty) of fills, for the average price
  status          text NOT NULL DEFAULT 'pending_new'
                  CHECK (status IN ('pending_new', 'open', 'partially_filled', 'filled', 'canceled', 'rejected')),
  reason          text,
  sent_at         timestamptz,                 -- set once the order is in the exchange's stream
  created_at      timestamptz NOT NULL DEFAULT now(),
  updated_at      timestamptz NOT NULL DEFAULT now(),
  UNIQUE (account_id, client_order_id),        -- a retried "place order" never places two
  CHECK (filled_qty <= qty)
);
CREATE INDEX IF NOT EXISTS orders_unsent ON orders (created_at) WHERE sent_at IS NULL;

CREATE TABLE IF NOT EXISTS executions (
  exec_id    text PRIMARY KEY,                 -- from the exchange: applying a fill twice is impossible
  symbol     text NOT NULL,
  price      bigint NOT NULL,
  qty        bigint NOT NULL,
  buy_order  text NOT NULL,
  sell_order text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);
