import { pool } from "../core-structure/db";

// price of a product, or null if the product doesn't exist
export async function getPrice(productId: string): Promise<number | null> {
  const result = await pool.query(`SELECT price FROM stock WHERE product_id = $1`, [productId]);
  return result.rows[0]?.price ?? null;
}