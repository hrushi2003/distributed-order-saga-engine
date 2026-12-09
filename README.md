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
- **Tests.** Vitest unit tests for the order state machine, plus API route tests with supertest and mocked stores (no Kafka or Postgres needed).
- **Fully containerized.** One `docker compose up` runs Kafka, Postgres, the API and all three services.
- **Small, safe image.** A multi-stage Dockerfile compiles TypeScript in a build stage and ships only `dist/` and production dependencies (about 257 MB), running as the non-root `node` user.
- **Ordered startup.** Health checks on Kafka, Postgres and the API. App containers wait until Kafka and Postgres are healthy and a one-shot `init-topics` container has created the topics, so nothing crashes on startup.
- **Two Kafka listeners.** Containers reach Kafka at `kafka:29092`; your machine still uses `localhost:9092`.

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
  app.ts                 Express app: routes, validation, error handling (+ app.test.ts)
  server.ts              Startup: connects the producer, listens, graceful shutdown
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
Dockerfile               Multi-stage build for all app services
docker-compose.yml       Kafka, Postgres, init-topics, api, coordinator, inventory, payment
tsconfig.build.json      Compiles the services to dist/
```

## Running with Docker (recommended)

```bash
docker compose up -d --build   # builds the image and starts everything in order
docker compose ps              # kafka, postgres, api healthy; init-topics Exited (0)

# place an order and check its status
curl -i -X POST localhost:3000/orders \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: my-key-1" \
  -d '{"productId":"p-1","quantity":1}'
curl localhost:3000/orders/<orderId>

docker compose logs -f coordinator   # follow one service
docker compose down                  # stop (data is kept in volumes)
```

`docker compose down -v` also deletes the volumes, which wipes all orders, stock and Kafka data.

## Running for development

Run only the infrastructure in Docker and the services on your machine with `ts-node`:

```bash
npm install
cp .env.example .env          # Kafka brokers and DATABASE_URL
docker compose up -d kafka postgres
npm run init-topics           # create topics and DLQ topics
npm test                      # unit and API tests

# in separate terminals
npx ts-node services/order-coordinator.ts
npm run inventory
npm run payment
npm run api                   # HTTP API on localhost:3000

# or run the compiled JavaScript
npm run build
npm run start:api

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

- **AWS.** Deploy with RDS Postgres, EC2 running Docker Compose, SSM Parameter Store for secrets and CloudWatch logs.
- **CI/CD.** GitHub Actions to run the tests and build the image on every push.
- **Transactional outbox.** Save the state change and the outgoing command in one transaction, so a failed publish can't leave a saga stuck.
- **Timeouts.** Cancel and compensate sagas that wait too long for a reply.
- **More tests.** Handler and store tests, and end-to-end tests against real Kafka and Postgres (Testcontainers).
