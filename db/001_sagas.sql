CREATE TABLE IF NOT EXISTS sagas (
  order_id    TEXT PRIMARY KEY,
  status      TEXT NOT NULL CHECK (status IN ('CREATED', 'INVENTORY_RESERVED', 'PAID', 'COMPLETED', 'CANCELLED', 'COMPENSATING')),
  product_id  TEXT NOT NULL,
  quantity    INTEGER NOT NULL CHECK (quantity > 0),
  price       INTEGER NOT NULL,                        
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);