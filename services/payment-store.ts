import { pool } from "../core-structure/db";

// true = saved (first time), false = this order was already paid
export async function savePayment(orderId: string, transactionId: string, amount: number): Promise<boolean> {
  const result = await pool.query(
    `INSERT INTO payments (order_id, transaction_id, amount) VALUES ($1, $2, $3)
     ON CONFLICT (order_id) DO NOTHING`,
    [orderId, transactionId, amount]
  );
  return result.rowCount === 1;
}

// the transaction id already saved for this order, or null
export async function getPayment(orderId: string): Promise<string | null> {
  const result = await pool.query(
    `SELECT transaction_id FROM payments WHERE order_id = $1`,
    [orderId]
  );
  return result.rows[0]?.transaction_id ?? null;     // careful: which column did you SELECT?
}