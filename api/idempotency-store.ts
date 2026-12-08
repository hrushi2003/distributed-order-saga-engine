import { pool } from "../core-structure/db";

export type KeyRecord = { orderId: string; productId: string; quantity: number };

// true = this request owns the key (first time), false = key already used
export async function claimKey(key: string, rec: KeyRecord): Promise<boolean> {
  const result = await pool.query(
    `INSERT INTO idempotency_keys (key, order_id, product_id, quantity) VALUES ($1, $2, $3, $4)
     ON CONFLICT (key) DO NOTHING`,
    [key, rec.orderId, rec.productId, rec.quantity]
  );
  return result.rowCount === 1;
}

export async function getKey(key: string): Promise<KeyRecord | null> {

  const result = await pool.query(
    `SELECT order_id, product_id, quantity FROM idempotency_keys WHERE key = $1`,[key]
  );

  if(result.rowCount === 0) return null;
  const r = result.rows[0];
  return {
    orderId : r.order_id,
    productId: r.product_id,
    quantity : r.quantity
  }
}

// undo a claim when publishing failed, so the client's retry can try again
export async function releaseKey(key: string): Promise<void> {
  await pool.query(`DELETE FROM idempotency_keys WHERE key = $1`, [key]);
}