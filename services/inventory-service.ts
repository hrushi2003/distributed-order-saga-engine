import { KafkaConsumerService } from "../core-structure/consumer";
import { pool } from "../core-structure/db";
import { KafkaProducerService } from "../core-structure/producer";
import { MessageHandler,ReserveInventory,InventoryReserved, InventoryFailed, ReleaseInventory, InventoryReleased, PaymentFailed } from "../core-structure/types";
import { getStock, release, reserve } from "./inventory-store";




const consumer = new KafkaConsumerService('inventory-service');
const producer = new KafkaProducerService();

const handler: MessageHandler<unknown> = async (envelope) => {
    switch(envelope.eventType){

        case 'ReserveInventory': {

        const { orderId, productId, quantity } = envelope.payload as ReserveInventory;

        const result = await reserve(orderId,productId,quantity);
        if(result === 'OUT_OF_STOCK'){
            const event: InventoryFailed = { orderId, reason: "OUT_OF_STOCK" };
            await producer.sendMessage('order-events',orderId,event,'InventoryFailed');
            console.log(`[Inventory] FAILED for ${orderId}: out of stock`);
    break;
        }

        const event: InventoryReserved = { orderId };
        await producer.sendMessage('order-events', orderId, event, 'InventoryReserved');
        console.log(`[Inventory] ${result} ${quantity} × ${productId} for ${orderId}, left: ${await getStock(productId)}`);
        break;
    }

    case 'ReleaseInventory' : {
        const data = envelope.payload as ReleaseInventory;
        const orderId = data.orderId;

        const released = await release(orderId);

        console.log(released ? `[Inventory] released ${orderId}` : `[Inventory] nothing to release for ${orderId}`);
        const event: InventoryReleased = { orderId };

        await producer.sendMessage('order-events',orderId,event,'InventoryReleased');

        break;
    }

    default :
        return;
}
};

async function main() {
    await producer.connect();
    await consumer.start(handler, 'inventory-commands');
}

const shutdown = async (signal: string) => {
    console.log(`[Inventory] ${signal} received`);
    await consumer.disconnect();
    await producer.disconnect();
    await pool.end();
    process.exit(0);
};

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));

main().catch((e) => {
    console.error('[Inventory] failed to start:', e);
    process.exit(1);
})