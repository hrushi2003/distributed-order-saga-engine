import { pool } from "../core-structure/db";
import { OrderStatus, transition } from "../core-structure/order-state";

export type OrderSaga = {
  orderId: string;
  status: OrderStatus;
  productId: string;
  quantity: number;
  price: number;
};

// true = created, false = already existed (duplicate OrderCreated)
export async function createSaga(saga: OrderSaga): Promise<boolean> {
  const result = await pool.query(
    `INSERT INTO sagas (order_id, status, product_id, quantity, price)
     VALUES ($1, $2, $3, $4, $5)
     ON CONFLICT (order_id) DO NOTHING`,
    [saga.orderId,saga.status,saga.productId,saga.quantity,saga.price]
  );
  return result.rowCount === 1;
}

export async function getSaga(orderId: string): Promise<OrderSaga | null> {
  const { rows } = await pool.query(
    `SELECT order_id, status, product_id, quantity, price FROM sagas WHERE order_id = $1`,
    [orderId]
  );
  if (rows.length === 0) return null;
  const r = rows[0];
  return {
    orderId: r.order_id,
    status: r.status,
    productId: r.product_id,
    quantity: r.quantity,
    price: r.price,
  };
}

// true = moved, false = status wasn't `from` (duplicate or late event)
export async function moveStatus(orderId: string, from: OrderStatus, to: OrderStatus): Promise<boolean> {
  transition(from, to);                      // still throws if the move itself is illegal
  const result = await pool.query(
    `UPDATE sagas SET status = $3, updated_at = now()
     WHERE order_id = $1 AND status = $2`,
    [orderId, from, to]
  );
  return result.rowCount === 1;
}