import {Consumer, EachMessagePayload} from "kafkajs";
import {kafka, config} from "./config";
import { MessageEnvelope, MessageHandler } from './types';

export class KafkaConsumerService {
    private consumer: Consumer;
    private isConnected: boolean = false;
    
    constructor(groupId: string = config.groupId) {
        this.consumer = kafka.consumer({ 
            groupId,
            sessionTimeout: 30000, // 30 seconds
            heartbeatInterval: 3000, // 3 seconds
            retry : {
                retries: 5,
                initialRetryTime: 300,
            }
        });
    }

    public async start<T>(handler: MessageHandler<T>, topic: string = config.topic): Promise<void> {
        if (!this.isConnected) {
            console.log('[Consumer] Connecting to Kafka...');
            await this.consumer.connect();
            this.isConnected = true;
            console.log('[Consumer] Connected.');
        }
        console.log(`[Consumer] Subscribing to topic "${topic}"...`);
        await this.consumer.subscribe({ topic, fromBeginning: true });
        console.log(`[Consumer] Subscribed to topic "${topic}".`);
    
        await this.consumer.run({
            eachMessage: async (raw: EachMessagePayload) => {
                const { message, partition } = raw;
    
                // 1. Empty message? Skip it.
                if (!message.value) {
                    console.warn(`[Consumer] Empty message at partition ${partition}, offset ${message.offset}. Skipping.`);
                    return;
                }
    
                try {
                    // 2. Buffer → string
                    const text = message.value.toString();
    
                    // 3. string → object
                    const envelope = JSON.parse(text) as MessageEnvelope<T>;
    
                    // 4. Hand it to whoever is using this consumer
                    await handler(envelope, raw);
                } catch (err) {
                    // 5. Never swallow errors silently
                    console.error(
                        `[Consumer] Failed to process message at partition ${partition}, offset ${message.offset}:`,
                        err
                    );
                }
            },
        });
    }

    public async disconnect() : Promise<void>{
        if(this.isConnected){
            await this.consumer.disconnect();
            this.isConnected = false;
        }
    }

}
