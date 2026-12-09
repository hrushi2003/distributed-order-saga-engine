import express, { Request, Response, NextFunction } from "express";
import { getSaga } from "../services/saga-store";
import { randomUUID } from "node:crypto";
import { z } from "zod";
import type { KafkaProducerService } from "../core-structure/producer";
import { OrderCreated } from "../core-structure/types";
import { getPrice } from "./product-store";
import { claimKey, getKey, releaseKey } from "./idempotency-store";

// only the one method we actually use → easy to fake in tests
type Publisher = Pick<KafkaProducerService, "sendMessage">;


const CreateOrderBody = z.object({
    productId: z.string().min(1),
    quantity: z.number().int().positive().max(10),     // pick a sane max per order
  });

export function createApp(producer: Publisher) {
  const app = express();
  app.use(express.json());

  app.get("/health", (_req, res) => {
    res.json({ status: "ok" });
  });
  
  // look up an order's current saga status
  app.get("/orders/:id", async (req, res) => {
    const saga = await getSaga(req.params.id);                      // where does ":id" end up?
    if (!saga) {
      res.status(404).json({ error: "order not found" });  // which status code = "doesn't exist"?
      return;
    }
    res.json(saga);
  });
  
  
  
  
  app.post("/orders", async (req, res) => {
      // 1. validate the shape
      const parsed = CreateOrderBody.safeParse(req.body);
      if (!parsed.success) {
        res.status(400).json({ error: "invalid body", details: parsed.error.issues });
        return;
      }
      const { productId, quantity } = parsed.data;          // fully typed from here on
    
      // 2. the price comes from OUR database, never from the client
      const price = await getPrice(productId);
      if (price === null) {
        res.status(400).json({ error: `unknown product: ${productId}` });
        return;
      }
    
        // 3. idempotency (optional header — no header = old behaviour)
    const idemKey = req.header("Idempotency-Key");
    if (idemKey !== undefined && (idemKey.length === 0 || idemKey.length > 255)) {
      res.status(400).json({ error: "Idempotency-Key must be 1-255 characters" });
      return;
    }
  
    const orderId = randomUUID();
  
    if (idemKey) {
      const claimed = await claimKey(idemKey, { orderId, productId, quantity });
      if (!claimed) {
        const existing = await getKey(idemKey);
        if (!existing) {
          res.status(409).json({ error: "request in progress, retry" });
          return;
        }
        // same key, DIFFERENT order? → the client has a bug; don't guess
        if (existing.productId !== productId || existing.quantity !== quantity) {
          res.status(422).json({ error: "Idempotency-Key reused with a different request" });
          return;
        }
        // a genuine retry → same answer as the first time, nothing published
        res.status(202)
          .location(`/orders/${existing.orderId}`)
          .json({ orderId: existing.orderId, statusUrl: `/orders/${existing.orderId}`, replayed: true });
        return;
      }
    }
  
    // 4. publish — if it fails, free the key so a retry isn't stuck with a ghost orderId
    const event: OrderCreated = { orderId, productId, quantity, price, status: "CREATED" };
    try {
      await producer.sendMessage("order-events", orderId, event, "OrderCreated");
    } catch (err) {
      if (idemKey) await releaseKey(idemKey);
      throw err;                       // → your error handler → 500
    }
    
      // 4. "accepted, not finished": tell the client where to watch
      res.status(202)
        .location(`/orders/${orderId}`)
        .json({ orderId, statusUrl: `/orders/${orderId}` });
  });
  
  // unknown route → JSON 404 instead of Express's HTML page
  app.use((_req: Request, res: Response) => {
    res.status(404).json({ error: "route not found" });
  });
  
  // every error from every route ends up here (needs ALL 4 params to be an error handler)
  app.use((err: unknown, _req: Request, res: Response, _next: NextFunction) => {
    // express.json() throws a SyntaxError (with a `body` field) on malformed JSON → client's fault
    if (err instanceof SyntaxError && "body" in err) {
      res.status(400).json({ error: "malformed JSON" });
      return;
    }
    console.error("[API] unhandled error:", err);              
    res.status(500).json({ error: "internal error" });         
  });

  return app;
}