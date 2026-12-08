CREATE EXTENSION IF NOT EXISTS btree_gist;   -- lets an exclusion constraint mix "=" (listing) and "&&" (dates)

CREATE TABLE IF NOT EXISTS users (
  id   text PRIMARY KEY,
  name text NOT NULL
);

CREATE TABLE IF NOT EXISTS listings (
  id            text PRIMARY KEY,
  host_id       text NOT NULL REFERENCES users(id),
  title         text NOT NULL,
  city          text,
  lat           double precision NOT NULL,
  lng           double precision NOT NULL,
  geohash       text COLLATE "C" NOT NULL,  -- precision 9; radius search = a few range scans on this index.
                                            -- "C": plain byte order, so 'u09t' <= x < 'u09t~' is exactly "starts with u09t".
  max_guests    int NOT NULL,
  base_price    int NOT NULL,               -- cents per night
  weekend_price int NOT NULL,               -- Friday and Saturday nights
  cleaning_fee  int NOT NULL DEFAULT 0,
  min_nights    int NOT NULL DEFAULT 1,
  instant_book  boolean NOT NULL DEFAULT true,
  cancel_policy text NOT NULL DEFAULT 'moderate' CHECK (cancel_policy IN ('flexible', 'moderate', 'strict')),
  created_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS listings_geohash ON listings (geohash);

-- Host-set prices for specific nights (holidays, events).
CREATE TABLE IF NOT EXISTS price_overrides (
  listing_id text NOT NULL REFERENCES listings(id),
  night      date NOT NULL,
  price      int NOT NULL CHECK (price > 0),
  PRIMARY KEY (listing_id, night)
);

-- The calendar IS this table: every row that occupies dates is a reservation (or a host block).
CREATE TABLE IF NOT EXISTS reservations (
  id              text PRIMARY KEY,
  listing_id      text NOT NULL REFERENCES listings(id),
  guest_id        text REFERENCES users(id),        -- NULL for a host block
  stay            daterange NOT NULL,               -- [checkin, checkout): nights; checkout day is free
  guests          int NOT NULL DEFAULT 1,
  status          text NOT NULL CHECK (status IN
                    ('held', 'requested', 'confirmed', 'completed', 'blocked',    -- occupy the dates
                     'expired', 'declined', 'canceled')),                         -- don't
  expires_at      timestamptz,                      -- for held (checkout in progress) and requested (host to answer)
  quote           jsonb,
  total           int,
  payment_state   text NOT NULL DEFAULT 'none' CHECK (payment_state IN ('none', 'pending', 'authorized', 'captured', 'voided', 'refunded', 'failed')),
  refund_amount   int NOT NULL DEFAULT 0,
  cancel_reason   text,
  idempotency_key text,
  review_deadline timestamptz,
  created_at      timestamptz NOT NULL DEFAULT now(),
  UNIQUE (guest_id, idempotency_key),
  -- THE rule: no two active reservations of a listing share a night. Enforced by the database, so
  -- no race between app servers can ever double-book.
  CONSTRAINT no_double_booking EXCLUDE USING gist (listing_id WITH =, stay WITH &&)
    WHERE (status IN ('held', 'requested', 'confirmed', 'completed', 'blocked'))
);
CREATE INDEX IF NOT EXISTS reservations_expiring ON reservations (expires_at) WHERE status IN ('held', 'requested');

-- Double-blind reviews: hidden until both sides have written one, or the window closes.
CREATE TABLE IF NOT EXISTS reviews (
  reservation_id text NOT NULL REFERENCES reservations(id),
  author_role    text NOT NULL CHECK (author_role IN ('guest', 'host')),
  rating         int NOT NULL CHECK (rating BETWEEN 1 AND 5),
  body           text NOT NULL DEFAULT '',
  revealed       boolean NOT NULL DEFAULT false,
  created_at     timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (reservation_id, author_role)
);
