import { KafkaConsumerService } from "../core-structure/consumer";
import { pool } from "../core-structure/db";
import { KafkaProducerService } from "../core-structure/producer";
import {MessageHandler, ProcessPayment, PaymentCompleted, PaymentFailed} from "../core-structure/types";
import { getPayment, savePayment } from "./payment-store";


const consumer = new KafkaConsumerService('payment-service');
const producer = new KafkaProducerService();
const handler : MessageHandler<ProcessPayment> = async (envelope) => {
    if(envelope.eventType != 'ProcessPayment') return;

    const {orderId, amount,currency } = envelope.payload;
    if(amount > 1000){
        const event: PaymentFailed = { orderId, reason: "CARD_DECLINED" };
        await producer.sendMessage('order-events',orderId, event, 'PaymentFailed');
        console.log(`[Payment] FAILED for ${orderId}: ...`);
        return;
    }
    let transactionId = `txn_${orderId}_${Date.now()}`;
    const saved = await savePayment(orderId,transactionId,amount);
    if(!saved){
        transactionId = (await getPayment(orderId)) ?? transactionId;
        console.log(`[Payment] duplicate for ${orderId}, re-sending ${transactionId}`);
    }

    const event: PaymentCompleted = { orderId, transactionId };
    await producer.sendMessage('order-events', orderId, event, 'PaymentCompleted');
    console.log(`[Payment] completed for ${orderId} with ${transactionId}`);
    
}
async function main() {
    await producer.connect();
    await consumer.start(handler, 'payment-commands');
}

const shutdown = async (signal: string) => {
    console.log(`[Payment] ${signal} received`);
    await consumer.disconnect();
    await producer.disconnect();
    await pool.end();
    process.exit(0);
};

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));

main().catch((e) => {
    console.error('[Payment] failed to start:', e);
    process.exit(1);
})