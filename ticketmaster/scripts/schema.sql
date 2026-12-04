CREATE TABLE IF NOT EXISTS events (
  id              uuid PRIMARY KEY,
  name            text NOT NULL,
  venue           text NOT NULL,
  sale_starts_at  timestamptz NOT NULL,
  queue_enabled   boolean NOT NULL DEFAULT false,  -- hot events go through the waiting room
  max_per_user    int NOT NULL DEFAULT 4,
  created_at      timestamptz NOT NULL DEFAULT now()
);

-- The durable seat state. Holds are NOT here: they live in Redis (short-lived, very hot).
CREATE TABLE IF NOT EXISTS seats (
  event_id    uuid NOT NULL REFERENCES events (id),
  seat_id     text NOT NULL,          -- 'C-07'
  row_label   text NOT NULL,
  number      int NOT NULL,
  position    int NOT NULL,           -- best-first order (rows from the stage, left to right)
  price_cents int NOT NULL,
  status      text NOT NULL DEFAULT 'available' CHECK (status IN ('available', 'sold')),
  order_id    uuid,
  PRIMARY KEY (event_id, seat_id)
);

CREATE TABLE IF NOT EXISTS orders (
  id           uuid PRIMARY KEY,
  hold_id      text NOT NULL UNIQUE,   -- one order per hold: a double-clicked "Buy" can't buy twice
  event_id     uuid NOT NULL,
  user_id      text NOT NULL,
  seat_ids     text[] NOT NULL,
  amount_cents int NOT NULL,
  charge_id    text NOT NULL,
  created_at   timestamptz NOT NULL DEFAULT now()
);

-- Last line of defence: whatever happens in Redis or the app, a seat is sold once.
CREATE TABLE IF NOT EXISTS tickets (
  id       uuid PRIMARY KEY,
  order_id uuid NOT NULL REFERENCES orders (id),
  event_id uuid NOT NULL,
  seat_id  text NOT NULL,
  UNIQUE (event_id, seat_id)
);
CREATE INDEX IF NOT EXISTS orders_user ON orders (event_id, user_id);
