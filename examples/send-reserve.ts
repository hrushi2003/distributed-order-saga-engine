import { KafkaProducerService } from "../core-structure/producer";
import { OrderCreated, ReleaseInventory, ReserveInventory } from "../core-structure/types";
import { OrderStatus,transition } from "../core-structure/order-state";

async function run() {
    const producer = new KafkaProducerService();
    await producer.connect();

    const topic = 'inventory-commands';
    const status : OrderStatus = 'CREATED';

    const reserve: ReserveInventory = { orderId: 'order-dup', productId: 'p-1', quantity: 4 };
    const release: ReleaseInventory = { orderId: 'order-dup', productId: 'p-1', quantity: 4 };
    
    await producer.sendMessage(topic, reserve.orderId, reserve, 'ReserveInventory');
    await producer.sendMessage(topic, reserve.orderId, reserve, 'ReserveInventory');   // duplicate!
    await producer.sendMessage(topic, release.orderId, release, 'ReleaseInventory');
    await producer.sendMessage(topic, release.orderId, release, 'ReleaseInventory');   // duplicate!

    await producer.disconnect();
}

run().catch(error => {
    console.error('Error in NotificationService:', error);
    process.exit(1);
});