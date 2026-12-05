import { Consumer, EachMessagePayload } from "kafkajs";
import { kafka, config } from "./config";
import { KafkaProducerService } from "./producer";
import { MessageEnvelope, MessageHandler, DeadLetter } from "./types";
const MAX_ATTEMPTS = 3;
const BASE_DELAY_MS = 200;

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
export class KafkaConsumerService {
  private consumer: Consumer;
  private isConnected: boolean = false;
  private dlqProducer = new KafkaProducerService();

  constructor(groupId: string = config.groupId) {
    this.consumer = kafka.consumer({
      groupId,
      sessionTimeout: 30000, // 30 seconds
      heartbeatInterval: 3000, // 3 seconds
      retry: {
        retries: 5,
        initialRetryTime: 300,
      },
    });
  }

  public async start<T>(
    handler: MessageHandler<T>,
    topic: string = config.topic
  ): Promise<void> {
    if (!this.isConnected) {
      console.log("[Consumer] Connecting to Kafka...");
      await this.consumer.connect();
      await this.dlqProducer.connect();
      this.isConnected = true;
      console.log("[Consumer] Connected.");
    }
    console.log(`[Consumer] Subscribing to topic "${topic}"...`);
    await this.consumer.subscribe({ topic, fromBeginning: true });
    console.log(`[Consumer] Subscribed to topic "${topic}".`);

    await this.consumer.run({
      eachMessage: async (raw: EachMessagePayload) => {
        const { message, partition } = raw;

        // parse: NOT retried
        if (!message.value) {
            console.warn(`[Consumer] Empty message at ${partition}/${message.offset}, skipping`);
            return;
        }
        let envelope: MessageEnvelope<T>;
        try {
          envelope = JSON.parse(message.value.toString());
        } catch (err) {
          console.error(
            `[Consumer] Bad JSON at ${partition}/${message.offset} → DLQ`
          );
          await this.sendToDlq(raw, "BAD_JSON", 0);
          return;
        }

        // handler: retried
        for (let attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
          try {
            await handler(envelope, raw);
            return; // success → leave the loop / function
          } catch (err) {
            if (attempt === MAX_ATTEMPTS) {
              console.error(
                `[Consumer] giving up on ${envelope.eventType} after ${attempt} attempts:`,
                (err as Error).message
              );
              await this.sendToDlq(raw, (err as Error).message, attempt);
              return;
            }
            const delay = BASE_DELAY_MS * 2 ** (attempt - 1);
            console.warn(
              `[Consumer] attempt ${attempt} failed, retrying in ${delay}ms`
            );
            await sleep(delay);
          }
        }
      },
    });
  }

  private async sendToDlq(raw: EachMessagePayload, error: string, attempts: number): Promise<void> {
    const { topic, partition, message } = raw;
    const letter: DeadLetter = {
      originalTopic: topic,
      partition,
      offset: message.offset,
      key: message.key?.toString() ?? null,
      value: message.value?.toString() ?? "",
      error,
      attempts,
      failedAt: new Date().toISOString(),
    };
    await this.dlqProducer.sendMessage(`${topic}.dlq`, letter.key ?? "unknown", letter, "DeadLetter");
    console.error(`[Consumer] → DLQ ${topic}.dlq (offset ${message.offset}): ${error}`);
  }

  public async disconnect(): Promise<void> {
    if (this.isConnected) {
      await this.consumer.disconnect();
      await this.dlqProducer.disconnect();
      this.isConnected = false;
    }
  }
}
