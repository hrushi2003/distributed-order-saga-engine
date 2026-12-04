
import { KafkaProducerService } from "../core-structure/producer";
import { OrderCreated } from "../core-structure/types";
import { OrderStatus,transition } from "../core-structure/order-state";

async function run(){
     const producer = new KafkaProducerService();
        await producer.connect();
        const topic = 'order-events';
        // Send a test message
        const status : OrderStatus = 'CREATED';
        for (let i = 1; i <= 6; i++) {
            const testPayload : OrderCreated = {
                orderId : `order-${i}`,
                "price" : 2000,
                status : status,
                productId : 'p-1',
                quantity : 2
            }
            await producer.sendMessage(topic, `order-${i}`, testPayload, 'OrderCreated');
        }

        try{
            transition('COMPLETED','CREATED');
        }
        catch(e){
            console.log('blocked', (e as Error).message);
        }
    
        await producer.disconnect();
}
run().catch(error => {
    console.error('Error in NotificationService:', error);
    process.exit(1);
});