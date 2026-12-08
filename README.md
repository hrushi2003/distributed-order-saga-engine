# Distributed Order Saga Engine

An event-driven **order saga** built with **TypeScript**, **Apache Kafka** and **PostgreSQL**. Clients place orders through an **HTTP API**; an order coordinator drives a multi-service workflow (reserve inventory → take payment → complete), and when a step fails it runs **compensating actions** to undo the earlier ones.

## How it works

```
  POST /orders ──► API ──OrderCreated──┐
                                       ▼
                 order-events
   ┌──────────────────────────────────────────┐
   ▼                                          │
Order Coordinator ──ReserveInventory──► inventory-commands ──► Inventory Service
   │                                                              │
   │                     InventoryReserved / InventoryFailed ─────┘
   │
   ├────ProcessPayment──► payment-commands ──► Payment Service
   │                                              │
   │             PaymentCompleted / PaymentFailed ┘
   │
   └── on PaymentFailed ──ReleaseInventory──► Inventory Service ──InventoryReleased──┘
```

**Happy path:** `OrderCreated` → `ReserveInventory` → `InventoryReserved` → `ProcessPayment` → `PaymentCompleted` → order `COMPLETED`.

**Failure paths:**
- Out of stock: `InventoryFailed` → order `CANCELLED`.
- Payment declined: `PaymentFailed` → `COMPENSATING` → `ReleaseInventory` → `InventoryReleased` → order `CANCELLED`.

## Features

- **HTTP API.** Express 5 with `POST /orders` and `GET /orders/:id`. Requests are validated with zod, prices come from the database (never the client), and `POST` returns `202 Accepted` with a `Location` header to poll.
- **Idempotency keys.** Send an `Idempotency-Key` header and a retried `POST` replays the original order instead of creating a new one. Reusing a key with a different body returns `422`; if publishing fails, the key is released so the client can retry.
- **Fail fast in the API.** The API uses a Kafka client with a small retry budget, so if Kafka is down `POST /orders` returns `500` in about a second instead of hanging. Background services keep a patient retry policy and reconnect on their own.
- **Order state machine.** Explicit allowed transitions (`CREATED → INVENTORY_RESERVED → PAID → COMPLETED`, plus `COMPENSATING` and `CANCELLED`). Invalid transitions throw.
- **Saga coordination.** The coordinator stores per-order saga state in Postgres and sends the next command based on each event.
- **Compensation.** A failed payment triggers `ReleaseInventory`, which returns reserved stock.
- **Persistent state.** Sagas, stock, reservations and payments live in PostgreSQL, so every service can restart mid-saga and carry on where it left off.
- **Atomic status moves.** The saga status changes with `UPDATE ... WHERE status = <expected>`, so only one event can win a transition and duplicate or late events are ignored.
- **Transactional inventory.** Reserving writes the reservation and decrements stock in one transaction. The stock update only succeeds if enough units are left, so stock can never go negative, even under concurrent orders.
- **Idempotent handlers.** Inventory and payment de-duplicate by `orderId` using primary keys and re-acknowledge duplicates instead of acting twice. Payment uses insert-first, read-on-conflict, so a duplicate request re-sends the original transaction ID.
- **Retries with exponential backoff.** Handler failures are retried 3 times (200 ms, 400 ms, ...).
- **Dead-letter queues.** Messages that still fail, or contain invalid JSON, go to `<topic>.dlq` with the original topic, partition, offset, error and attempt count.
- **Reliable producer.** Idempotent producer, `acks: all`, auto topic creation disabled, and `orderId` as the message key so each order's events stay ordered on one partition.
- **Versioned event envelope.** `eventId`, `eventType`, `version`, `payload` and metadata (`correlationId`, `source`, `timestamp`).
- **Graceful shutdown** on `SIGINT` / `SIGTERM`.
- **Unit tests** for the order state machine with Vitest.
- **Local infrastructure** with Docker Compose: single-node KRaft Kafka and Postgres 17, both on persistent volumes.

## Database

| Table | Purpose |
|---|---|
| `sagas` | One row per order: status, product, quantity, price |
| `stock` | Units available per product (`CHECK available >= 0`) |
| `reservations` | What was reserved for each order, used to release it later |
| `payments` | One payment per order, with a unique transaction ID |
| `idempotency_keys` | Maps each `Idempotency-Key` to the order it created |

`stock` also holds each product's `price`.

Schema changes are numbered migrations in `db/`. Postgres runs them in order the first time the volume is created. On an existing volume, apply new ones by hand:

```bash
docker exec -i postgres psql -U saga -d saga < db/004_idempotency_keys.sql
```

## Project structure

```
api/
  server.ts              Express app: routes, validation, error handling
  product-store.ts       Product prices
  idempotency-store.ts   Idempotency-Key records
core-structure/
  config.ts        Kafka config from environment variables (brokers, SASL, TLS)
  db.ts            Postgres connection pool
  admin.ts         Creates topics if missing
  producer.ts      Idempotent producer with a versioned event envelope
  consumer.ts      Consumer with retries, backoff and DLQ
  order-state.ts   Order state machine (+ order-state.test.ts)
  types.ts         Topics, envelope and message types
services/
  order-coordinator.ts   Saga coordinator
  saga-store.ts          Saga persistence
  inventory-service.ts   Reserves and releases stock
  inventory-store.ts     Stock and reservations (transactions)
  payment-service.ts     Processes payments
  payment-store.ts       Payment records
db/                      SQL migrations (001–004)
examples/                Test producers and a debug consumer
docker-compose.yml       Local Kafka (KRaft) and Postgres
```

## Running locally

```bash
npm install
cp .env.example .env          # Kafka brokers and DATABASE_URL
docker compose up -d          # Kafka on localhost:9092, Postgres on localhost:5432
npm run init-topics           # create topics and DLQ topics
npm test                      # unit tests

# in separate terminals
npx ts-node services/order-coordinator.ts
npm run inventory
npm run payment
npm run api                   # HTTP API on localhost:3000

# place an order and check its status
curl -i -X POST localhost:3000/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: my-key-1" \
  -d '{"productId":"p-1","quantity":1}'
curl localhost:3000/orders/<orderId>

# send test messages directly to Kafka
npm run send-orders
npx ts-node examples/send-payment-dup.ts   # duplicate payment → same transaction ID

# inspect state
docker exec postgres psql -U saga -d saga -c "SELECT order_id, status FROM sagas"
```

## Roadmap

- **API tests.** Vitest + supertest for the HTTP routes.
- **Containers and AWS.** Dockerfiles for every service, then deploy with RDS Postgres, EC2 and CloudWatch logs.
- **Transactional outbox.** Save the state change and the outgoing command in one transaction, so a failed publish can't leave a saga stuck.
- **Timeouts.** Cancel and compensate sagas that wait too long for a reply.
- **More tests.** Handler and store tests, and end-to-end tests against real Kafka and Postgres (Testcontainers).
