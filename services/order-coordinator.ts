import { KafkaConsumerService } from "../core-structure/consumer";
import { pool } from "../core-structure/db";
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
import { createSaga, getSaga, moveStatus } from "./saga-store";


const consumer = new KafkaConsumerService("order-coordinator");
const producer = new KafkaProducerService();

const handler: MessageHandler<unknown> = async (envelope) => {
  switch (envelope.eventType) {
    case "OrderCreated": {
      const order = envelope.payload as OrderCreated;

      const created = await createSaga({ ...order, status: "CREATED" });
      if (!created) { 
        console.log("duplicate entry found");
        break; 
      }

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
      const saga = await getSaga(order.orderId);

      if (saga == null) {
        console.log("[Saga-coordinator] order id missing");
        break;
      }

      if (!(await moveStatus(order.orderId,'CREATED','INVENTORY_RESERVED'))) {
        console.log(`[Coordinator] ignoring duplicate/late ${envelope.eventType} for ${saga.orderId} (status: ${saga.status})`);
        break;
    }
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
      const saga = await getSaga(order.orderId);
      if (!saga) {
        console.log("[saga-ordinator] order id missing");
        return;
      }

      if (!(await moveStatus(order.orderId,'CREATED','CANCELLED'))) {
        console.log(`[Coordinator] ignoring duplicate/late ${envelope.eventType} for ${saga.orderId} (status: ${saga.status})`);
        break;
      }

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
      const saga = await getSaga(payment.orderId);
      if (!saga) {
        return;
      }

    if (!(await moveStatus(payment.orderId,'INVENTORY_RESERVED','PAID'))) {
        console.log(`[Coordinator] ignoring duplicate/late ${envelope.eventType} for ${saga.orderId} (status: ${saga.status})`);
        break;
    }

    if (!(await moveStatus(payment.orderId,'PAID','COMPLETED'))) {
      console.log(`[Coordinator] ignoring duplicate/late ${envelope.eventType} for ${saga.orderId} (status: ${saga.status})`);
      break;
    }

      break;
    }
    case "PaymentFailed": {
      const payment = envelope.payload as PaymentFailed;
      const saga = await getSaga(payment.orderId);
      if (!saga) {
        return;
      }

      if (!(await moveStatus(payment.orderId,'INVENTORY_RESERVED','COMPENSATING'))) {
        console.log(`[Coordinator] ignoring duplicate/late ${envelope.eventType} for ${saga.orderId} (status: ${saga.status})`);
        break;
    }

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
      const saga = await getSaga(orderId);
      if (!saga) {
        return;
      }

      if (!(await moveStatus(orderId,'COMPENSATING','CANCELLED'))) {
        console.log(`[Coordinator] ignoring duplicate/late ${envelope.eventType} for ${saga.orderId} (status: ${saga.status})`);
        break;
    }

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
  await pool.end();
  process.exit(0);
};

process.on("SIGINT", () => shutdown("SIGINT"));
process.on("SIGTERM", () => shutdown("SIGTERM"));

main().catch((e) => {
  console.error("failed to start:", e);
  process.exit(1);
});
