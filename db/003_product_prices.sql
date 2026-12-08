ALTER TABLE stock ADD COLUMN IF NOT EXISTS price INTEGER NOT NULL DEFAULT 0 CHECK (price >= 0);

UPDATE stock SET price = 20 WHERE product_id = 'p-1';
UPDATE stock SET price = 50 WHERE product_id = 'p-2';

-- p-3: expensive, so ordering 2 (= 1200) gets declined by payment (> 1000) → compensation test
INSERT INTO stock (product_id, available, price) VALUES ('p-3', 5, 600)
ON CONFLICT (product_id) DO NOTHING;