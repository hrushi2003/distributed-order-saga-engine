import { KafkaConsumerService } from "../core-structure/consumer";
import { OrderStatus, transition } from "../core-structure/order-state";
import { KafkaProducerService } from "../core-structure/producer";
import {
  InventoryFailed,
  InventoryReleased,
  InventoryReserved,
  MessageHandler,
  OrderCreated,
  PaymentCompleted,
  PaymentFailed,
  ProcessPayment,
  ReleaseInventory,
  ReserveInventory,
} from "../core-structure/types";

type OrderSaga = {
  orderId: string;
  status: OrderStatus;
  productId: string;
  quantity: number;
  price: number;
};
const sagas = new Map<string, OrderSaga>();

const consumer = new KafkaConsumerService("order-coordinator");
const producer = new KafkaProducerService();

const handler: MessageHandler<unknown> = async (envelope) => {
  switch (envelope.eventType) {
    case "OrderCreated": {
      const order = envelope.payload as OrderCreated;

      if(sagas.has(order.orderId)){
        console.log("ignoring duplicate order");
        break;
      }
      sagas.set(order.orderId, { ...order, status: "CREATED" });

      const command: ReserveInventory = {
        orderId: order.orderId,
        productId: order.productId,
        quantity: order.quantity,
      };

      await producer.sendMessage(
        "inventory-commands",
        order.orderId,
        command,
        "ReserveInventory"
      );

      break;
    }

    case "InventoryReserved": {
      const order = envelope.payload as InventoryReserved;
      const saga = sagas.get(order.orderId);

      if (saga == null) {
        console.log("[Saga-coordinator] order id missing");
        break;
      }

      if (saga.status !== 'CREATED') {
        console.log(`[Coordinator] ignoring duplicate/late ${envelope.eventType} for ${saga.orderId} (status: ${saga.status})`);
        break;
    }

      saga.status = transition(saga.status, "INVENTORY_RESERVED");

      const command: ProcessPayment = {
        orderId: order.orderId,
        amount: saga.price * saga.quantity,
        currency: "INR",
      };
      await producer.sendMessage(
        "payment-commands",
        order.orderId,
        command,
        "ProcessPayment"
      );

      break;
    }

    case "InventoryFailed": {
      const order = envelope.payload as InventoryFailed;
      const saga = sagas.get(order.orderId);
      if (!saga) {
        console.log("[saga-ordinator] order id missing");
        return;
      }

      if (saga.status !== 'CREATED') {
        console.log(`[Coordinator] ignoring duplicate/late ${envelope.eventType} for ${saga.orderId} (status: ${saga.status})`);
        break;
    }

    saga.status = transition(saga.status, "CANCELLED");

      console.log(
        "[Saga-coordinator] the order id " +
          order.orderId +
          " is failed due to " +
          order.reason
      );
      break;
    }
    case "PaymentCompleted": {
      const payment = envelope.payload as PaymentCompleted;
      const saga = sagas.get(payment.orderId);
      if (!saga) {
        return;
      }

      if (saga.status !== 'INVENTORY_RESERVED') {
        console.log(`[Coordinator] ignoring duplicate/late ${envelope.eventType} for ${saga.orderId} (status: ${saga.status})`);
        break;
    }
      saga.status = transition(saga.status, "PAID");
      saga.status = transition(saga.status, "COMPLETED");

      break;
    }
    case "PaymentFailed": {
      const payment = envelope.payload as PaymentFailed;
      const saga = sagas.get(payment.orderId);
      if (!saga) {
        return;
      }

      if (saga.status !== 'INVENTORY_RESERVED') {
        console.log(`[Coordinator] ignoring duplicate/late ${envelope.eventType} for ${saga.orderId} (status: ${saga.status})`);
        break;
    }
      // 1. move to the "cleaning up" state
      saga.status = transition(saga.status, "COMPENSATING");

      // 2. build the undo command, using data the coordinator SAVED in the saga
      const command: ReleaseInventory = {
        orderId: saga.orderId,
        productId: saga.productId,
        quantity: saga.quantity,
      };

      // 3. send it to the inventory service's mailbox
      await producer.sendMessage(
        'inventory-commands',
        saga.orderId,
        command,
        "ReleaseInventory"
      );

      console.log(
        `[Coordinator] ${saga.orderId} payment failed (${payment.reason}) → COMPENSATING`
      );
      break;
    }

    case "InventoryReleased": {
      const { orderId } = envelope.payload as InventoryReleased;
      const saga = sagas.get(orderId);
      if (!saga) {
        return;
      }

      if (saga.status !== 'COMPENSATING') {
        console.log(`[Coordinator] ignoring duplicate/late ${envelope.eventType} for ${saga.orderId} (status: ${saga.status})`);
        break;
    }
      saga.status = transition(saga.status, "CANCELLED");

      console.log(`${orderId} CANCELLED (compensated)`);
      break;
    }

    default:
      return;
  }
};

async function main() {
  await producer.connect();
  await consumer.start(handler, "order-events");
}

const shutdown = async (signal: string) => {
  await consumer.disconnect();
  await producer.disconnect();
  process.exit(0);
};

process.on("SIGINT", () => shutdown("SIGINT"));
process.on("SIGTERM", () => shutdown("SIGTERM"));

main().catch((e) => {
  console.error("failed to start:", e);
  process.exit(1);
});
