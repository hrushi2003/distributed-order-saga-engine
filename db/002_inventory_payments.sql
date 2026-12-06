CREATE TABLE IF NOT EXISTS stock (
  product_id  TEXT PRIMARY KEY,
  available   INTEGER NOT NULL CHECK (available >= 0)
);

INSERT INTO stock (product_id, available) VALUES ('p-1', 10), ('p-2', 0)
ON CONFLICT (product_id) DO NOTHING;

CREATE TABLE IF NOT EXISTS reservations (
  order_id    TEXT PRIMARY KEY,
  product_id  TEXT NOT NULL REFERENCES stock(product_id),
  quantity    INTEGER NOT NULL CHECK (quantity > 0),
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS payments (
  order_id        TEXT PRIMARY KEY,
  transaction_id  TEXT NOT NULL UNIQUE,
  amount          INTEGER NOT NULL,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);