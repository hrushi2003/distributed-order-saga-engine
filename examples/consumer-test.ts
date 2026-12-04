import {KafkaConsumerService} from "../core-structure/consumer";
import { MessageHandler, ReserveInventory} from "../core-structure/types";
import { OrderCreated } from "../core-structure/types";
let consumer : KafkaConsumerService | undefined;
async function run(){
    consumer = new KafkaConsumerService();
    const handler : MessageHandler<unknown> = async (envelope) => {
        console.log(envelope.payload);
    }

    await consumer.start(handler);
}

const shutdown = async (signal : string) => {
    await consumer?.disconnect();
    process.exit(0);
}

process.on("SIGINT",() => shutdown("SIGINT"));
process.on('SIGTERM', () => shutdown('SIGTERM'));
run().catch((err) => {
    console.log(err);
    process.exit(1);
})