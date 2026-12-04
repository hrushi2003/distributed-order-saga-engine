import { KafkaProducerService } from "../core-structure/producer";
import { OrderCreated, ReserveInventory } from "../core-structure/types";
import { OrderStatus,transition } from "../core-structure/order-state";

async function run() {
    const producer = new KafkaProducerService();
    await producer.connect();

    const topic = 'inventory-commands';
    const status : OrderStatus = 'CREATED';

    const order1 : ReserveInventory = {
        orderId : `order-a`,
        productId : 'p-1',
        quantity : 4
    }
    const order2 : ReserveInventory  = {
        orderId : `order-b`,
        productId : 'p-1',
        quantity : 7
    }

    const order3 : ReserveInventory  = {
        orderId : `order-c`,
        productId : 'p-2',
        quantity : 1
    }

    await producer.sendMessage(topic,order1.orderId,order1,'ReserveInventory');
    await producer.sendMessage(topic,order2.orderId,order2,'ReserveInventory');
    await producer.sendMessage(topic,order3.orderId,order3,'ReserveInventory');

    await producer.disconnect();
}

run().catch(error => {
    console.error('Error in NotificationService:', error);
    process.exit(1);
});