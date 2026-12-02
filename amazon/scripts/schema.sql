CREATE TABLE IF NOT EXISTS users (user_id TEXT PRIMARY KEY, name TEXT NOT NULL, city TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS products (
  product_id TEXT PRIMARY KEY, seller TEXT NOT NULL, name TEXT NOT NULL, brand TEXT NOT NULL, category TEXT NOT NULL, description TEXT NOT NULL DEFAULT '',
  price_cents BIGINT NOT NULL CHECK (price_cents > 0), attributes JSONB NOT NULL DEFAULT '{}',
  rating_avg NUMERIC(3,2) NOT NULL DEFAULT 0, rating_count INT NOT NULL DEFAULT 0, sales BIGINT NOT NULL DEFAULT 0, updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS warehouses (warehouse_id TEXT PRIMARY KEY, city TEXT NOT NULL, lat DOUBLE PRECISION NOT NULL, lng DOUBLE PRECISION NOT NULL);
-- available = on_hand - reserved. The CHECKs are the last line of defence: the database itself
-- refuses any write that would oversell.
CREATE TABLE IF NOT EXISTS inventory (
  product_id TEXT NOT NULL REFERENCES products, warehouse_id TEXT NOT NULL REFERENCES warehouses,
  on_hand INT NOT NULL, reserved INT NOT NULL DEFAULT 0,
  PRIMARY KEY (product_id, warehouse_id), CHECK (reserved >= 0), CHECK (on_hand >= reserved)
);
CREATE TABLE IF NOT EXISTS orders (
  order_id TEXT PRIMARY KEY, user_id TEXT NOT NULL REFERENCES users, status TEXT NOT NULL, reason TEXT,
  payment_method TEXT NOT NULL, payment_status TEXT NOT NULL DEFAULT 'NONE', card TEXT, charge_id TEXT,
  total_cents BIGINT NOT NULL, city TEXT NOT NULL, idempotency_key TEXT NOT NULL,
  reserved_until TIMESTAMPTZ, created_at TIMESTAMPTZ NOT NULL DEFAULT now(), updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (user_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS orders_user ON orders (user_id, created_at DESC);
CREATE INDEX IF NOT EXISTS orders_waiting ON orders (status, reserved_until);
CREATE TABLE IF NOT EXISTS order_items (order_id TEXT NOT NULL REFERENCES orders, product_id TEXT NOT NULL REFERENCES products, qty INT NOT NULL CHECK (qty > 0), price_cents BIGINT NOT NULL, PRIMARY KEY (order_id, product_id));
CREATE TABLE IF NOT EXISTS reservations (
  order_id TEXT NOT NULL REFERENCES orders, product_id TEXT NOT NULL, warehouse_id TEXT NOT NULL, qty INT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('RESERVED', 'COMMITTED', 'RELEASED')), PRIMARY KEY (order_id, product_id, warehouse_id)
);
CREATE TABLE IF NOT EXISTS order_events (id BIGSERIAL PRIMARY KEY, order_id TEXT NOT NULL, status TEXT NOT NULL, note TEXT, at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE INDEX IF NOT EXISTS order_events_order ON order_events (order_id, id);
-- webhook de-duplication: the gateway delivers at least once
CREATE TABLE IF NOT EXISTS payment_events (charge_id TEXT NOT NULL, status TEXT NOT NULL, order_id TEXT NOT NULL, at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY (charge_id, status));
CREATE TABLE IF NOT EXISTS shipments (shipment_id TEXT PRIMARY KEY, order_id TEXT NOT NULL REFERENCES orders, warehouse_id TEXT NOT NULL, status TEXT NOT NULL, items JSONB NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE INDEX IF NOT EXISTS shipments_open ON shipments (status, updated_at);
CREATE TABLE IF NOT EXISTS shipment_events (id BIGSERIAL PRIMARY KEY, shipment_id TEXT NOT NULL, status TEXT NOT NULL, at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS reviews (product_id TEXT NOT NULL REFERENCES products, user_id TEXT NOT NULL REFERENCES users, rating INT NOT NULL CHECK (rating BETWEEN 1 AND 5), text TEXT NOT NULL DEFAULT '', created_at TIMESTAMPTZ NOT NULL DEFAULT now(), PRIMARY KEY (product_id, user_id));
CREATE TABLE IF NOT EXISTS notifications (id BIGSERIAL PRIMARY KEY, user_id TEXT NOT NULL, kind TEXT NOT NULL, channels TEXT[] NOT NULL, text TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE INDEX IF NOT EXISTS notifications_user ON notifications (user_id, id);

INSERT INTO warehouses VALUES ('W-MUM', 'Mumbai', 19.076, 72.877), ('W-DEL', 'Delhi', 28.614, 77.209), ('W-BLR', 'Bengaluru', 12.972, 77.594) ON CONFLICT DO NOTHING;
