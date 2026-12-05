# Distributed Order Saga Engine

An event-driven **order saga** built with **TypeScript** and **Apache Kafka**. An order coordinator drives a multi-service workflow (reserve inventory → take payment → complete), and when a step fails it runs **compensating actions** to undo the earlier ones.

## How it works

```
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

- **Order state machine.** Explicit allowed transitions (`CREATED → INVENTORY_RESERVED → PAID → COMPLETED`, plus `COMPENSATING` and `CANCELLED`). Invalid transitions throw.
- **Saga coordination.** The coordinator keeps per-order saga state and sends the next command based on each event.
- **Compensation.** A failed payment triggers `ReleaseInventory`, which returns reserved stock.
- **Idempotent handlers.** Inventory and payment de-duplicate by `orderId` and re-acknowledge duplicates instead of acting twice. The coordinator ignores duplicate and late events using status guards.
- **Retries with exponential backoff.** Handler failures are retried 3 times (200 ms, 400 ms, ...).
- **Dead-letter queues.** Messages that still fail, or contain invalid JSON, go to `<topic>.dlq` with the original topic, partition, offset, error and attempt count.
- **Reliable producer.** Idempotent producer, `acks: all`, auto topic creation disabled, and `orderId` as the message key so each order's events stay ordered on one partition.
- **Versioned event envelope.** `eventId`, `eventType`, `version`, `payload` and metadata (`correlationId`, `source`, `timestamp`).
- **Graceful shutdown** on `SIGINT` / `SIGTERM`.
- **Local Kafka** with Docker Compose (single-node KRaft, persistent volume).

## Project structure

```
core-structure/
  config.ts        Kafka config from environment variables (brokers, SASL, TLS)
  admin.ts         Creates topics if missing
  producer.ts      Idempotent producer with a versioned event envelope
  consumer.ts      Consumer with retries, backoff and DLQ
  order-state.ts   Order state machine
  types.ts         Topics, envelope and message types
services/
  order-coordinator.ts   Saga coordinator
  inventory-service.ts   Reserves and releases stock
  payment-service.ts     Processes payments
examples/                Test producers and a debug consumer
docker-compose.yml       Local Kafka (KRaft)
```

## Running locally

```bash
npm install
docker compose up -d          # start Kafka on localhost:9092
npm run init-topics           # create topics and DLQ topics

# in separate terminals
npx ts-node services/order-coordinator.ts
npm run inventory
npm run payment

# send test messages
npx ts-node examples/send-reserve.ts
```

Copy `.env.example` to `.env` and adjust the broker settings if needed.

## Roadmap

- **Persistence.** Store saga state and processed event IDs in a database so sagas and idempotency survive restarts.
- **Transactional outbox.** Save the state change and the outgoing command in one transaction, so a failed publish can't leave a saga stuck.
- **Timeouts.** Cancel and compensate sagas that wait too long for a reply.
- **Tests.** Unit tests for the state machine and handlers, and end-to-end tests against a real Kafka (Testcontainers).
