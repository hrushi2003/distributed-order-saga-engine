import { KafkaConsumerService } from "../core-structure/consumer";
import { KafkaProducerService } from "../core-structure/producer";
import {MessageHandler, ProcessPayment, PaymentCompleted, PaymentFailed} from "../core-structure/types";


var accountBal = 2000;

const payments = new Map<string, { orderId: string; transId: string }>();
const consumer = new KafkaConsumerService('payment-service');
const producer = new KafkaProducerService();
const handler : MessageHandler<ProcessPayment> = async (envelope) => {
    if(envelope.eventType != 'ProcessPayment') return;

    const {orderId, amount,currency } = envelope.payload;

    if(payments.has(orderId)){

        const event : PaymentCompleted = {
            orderId,
            transactionId : payments.get(orderId)?.transId ?? ""
        }

        await producer.sendMessage('order-events',orderId,event,'PaymentCompleted');
        console.log(`[Payment] completed for ${orderId} with ${event.transactionId}`);
        return;
    }

    const available = accountBal;
    if(amount <= 1000){
        accountBal = available - amount;
        const event : PaymentCompleted = {
            orderId,
            transactionId : `txn_${orderId}_${Date.now()}`
        }

        const transactionId = event.transactionId;
        payments.set(orderId,{
            orderId,
            transId : transactionId
        })
        await producer.sendMessage('order-events',orderId,event,'PaymentCompleted');
        console.log(`[Payment] completed for ${orderId} with ${event.transactionId}`);
    }
    else {
        const event: PaymentFailed = { orderId, reason: "CARD_DECLINED" };
        await producer.sendMessage('order-events',orderId, event, 'PaymentFailed');
        console.log(`[Payment] FAILED for ${orderId}: ...`);
    }
}
async function main() {
    await producer.connect();
    await consumer.start(handler, 'payment-commands');
}

const shutdown = async (signal: string) => {
    console.log(`[Payment] ${signal} received`);
    await consumer.disconnect();
    await producer.disconnect();
    process.exit(0);
};

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));

main().catch((e) => {
    console.error('[Payment] failed to start:', e);
    process.exit(1);
})