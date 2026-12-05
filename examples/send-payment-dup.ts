import { KafkaProducerService } from "../core-structure/producer";
import { ProcessPayment } from "../core-structure/types";

async function run() {
    const producer = new KafkaProducerService();
    await producer.connect();

    const pay: ProcessPayment = { orderId: 'order-dup', amount: 40, currency: 'INR' };

    await producer.sendMessage('payment-commands', pay.orderId, pay, 'ProcessPayment');
    await producer.sendMessage('payment-commands', pay.orderId, pay, 'ProcessPayment');   // duplicate!

    await producer.disconnect();
}

run().catch(error => {
    console.error('Error in send-payment-dup:', error);
    process.exit(1);
});
