import { KafkaConsumerService } from "../core-structure/consumer";
import { KafkaProducerService } from "../core-structure/producer";
import { MessageHandler,ReserveInventory,InventoryReserved, InventoryFailed, ReleaseInventory, InventoryReleased } from "../core-structure/types";

const stock = new Map<string, number>([
    ["p-1", 10],
    ["p-2", 0],     // always out of stock: easy way to test failure
]);

// orderId → what was reserved for it
const reservations = new Map<string, { productId: string; quantity: number }>();

const consumer = new KafkaConsumerService('inventory-service');
const producer = new KafkaProducerService();

const handler: MessageHandler<unknown> = async (envelope) => {
    switch(envelope.eventType){

        case 'ReserveInventory': {

            
            const { orderId, productId, quantity } = envelope.payload as ReserveInventory;

            if(reservations.has(orderId)){
                console.log(`[Inventory] duplicate reserve for ${orderId}, re-acking`);
                const event : InventoryReserved = {orderId};
                await producer.sendMessage('order-events',orderId, event , 'InventoryReserved');
                return;
            }
            const available = stock.get(productId) ?? 0;   // ?? 0 → unknown product counts as 0
            if (available >= quantity) {
                stock.set(productId, available - quantity);                // take the units out of stock
                const event: InventoryReserved = { orderId };

                reservations.set(orderId,{
                    productId,
                    quantity
                });

                await producer.sendMessage('order-events',orderId, event, 'InventoryReserved');
                console.log(`[Inventory] reserved ${quantity} × ${productId} for ${orderId}, left: ...`);
                
            } 
        else {
            const event: InventoryFailed = { orderId, reason: "OUT_OF_STOCK" };
            await producer.sendMessage('order-events',orderId, event, 'InventoryFailed');
            console.log(`[Inventory] FAILED for ${orderId}: ...`);
        }
        break;
    }

    case 'ReleaseInventory' : {
        const data = envelope.payload as ReleaseInventory;
        const orderId = data.orderId;
        const reservation = reservations.get(data.orderId);
        if(!reservation){
            console.log('nothing to release');
            const event : InventoryReleased = {
                orderId
            }
            await producer.sendMessage('order-events',data.orderId,event,'InventoryReleased');
            return;
        }
       
        let current = stock.get(reservation.productId) ?? 0;
        stock.set(reservation.productId,current + reservation.quantity);

        const event : InventoryReleased = {
            orderId
        }

        reservations.delete(orderId);
        await producer.sendMessage('order-events',data.orderId,event,'InventoryReleased');

        console.log(`[Inventory] ↩️ released ${reservation.quantity} × ${reservation.productId} for ${orderId}, stock now: ${current + data.quantity}`);  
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
    process.exit(0);
};

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));

main().catch((e) => {
    console.error('[Inventory] failed to start:', e);
    process.exit(1);
})