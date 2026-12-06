import { pool } from "../core-structure/db";

export type ReserveResult = "RESERVED" | "DUPLICATE" | "OUT_OF_STOCK";

export async function reserve(orderId: string, productId: string, quantity: number): Promise<ReserveResult> {
  const client = await pool.connect();
  try {
    await client.query("BEGIN");

    // 1. record the reservation — PK makes a duplicate impossible
    const ins = await client.query(
      `INSERT INTO reservations (order_id, product_id, quantity) VALUES ($1, $2, $3)
       ON CONFLICT (order_id) DO NOTHING`,
      [orderId, productId, quantity]
    );
    if (ins.rowCount === 0) {
      await client.query("ROLLBACK");          // undo nothing, but end the transaction
      return "DUPLICATE";
    }

    // 2. take the stock — only if enough is left
    const upd = await client.query(
      `UPDATE stock SET available = available - $2
       WHERE product_id = $1 AND available >= $2`,
      [productId, quantity]
    );
    if (upd.rowCount === 0) {
      await client.query("ROLLBACK");          // this also removes the reservation row from step 1!
      return "OUT_OF_STOCK";
    }

    await client.query('COMMIT');
    return "RESERVED";
  } catch (err) {
    await client.query("ROLLBACK");
    throw err;
  } finally {
    client.release();
  }
}

// true = released, false = nothing to release (duplicate)
export async function release(orderId: string): Promise<boolean> {
  // same shape: BEGIN →
  //   DELETE FROM reservations WHERE order_id = $1 RETURNING product_id, quantity
  //   0 rows → ROLLBACK, return false
  //   UPDATE stock SET available = available + $2 WHERE product_id = $1   (use the RETURNING values)
  // → COMMIT, return true

  const client = await pool.connect();

  try {
    await client.query("BEGIN")
 
    const del = await client.query(
        `DELETE FROM RESERVATIONS WHERE order_id = $1 RETURNING product_id, quantity`,[orderId]
    );

    if(del.rowCount === 0){
        await client.query("ROLLBACK");          // undo nothing, but end the transaction
        return false;
    }

    const { product_id, quantity } = del.rows[0];   // trust OUR record
    await client.query(
      `UPDATE stock SET available = available + $2 WHERE product_id = $1`,
      [product_id, quantity]
    );

    await client.query("COMMIT");
    return true;
  }catch(e){
    await client.query("ROLLBACK");
    throw e;
  } finally{
    client.release();
  }
}

export async function getStock(productId: string): Promise<number | null> {
  const result = await pool.query(`SELECT available FROM stock WHERE product_id = $1`, [productId]);
  return result.rows[0]?.available ?? null;
}