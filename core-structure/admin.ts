import {kafka,config} from "./config";
import { topics } from "./types";

export async function createTopicIfNotExists(topic: string = config.topic, numPartitions: number = 2, replicationFactor: number = 1)
{
    const admin = kafka.admin();

    try{
        console.log(`Connecting to Kafka broker(s): ${config.brokers.join(', ')}`);
        await admin.connect();
        console.log(`Connected to Kafka broker(s): ${config.brokers.join(', ')}`);

        const existingTopics = await admin.listTopics();
        if (!existingTopics.includes(topic)) {
            console.log(`Topic "${topic}" does not exist. Creating...`);
            await admin.createTopics({
                topics: [{ topic, numPartitions, replicationFactor }],
            });
            console.log(`Topic "${topic}" created successfully.`);
        } else {
            console.log(`Topic "${topic}" already exists.`);
        }
        try {
            const metadata = await admin.fetchTopicMetadata({ topics: [topic] });
            console.log(`[Admin] Metadata for "${topic}":`, JSON.stringify(metadata.topics[0], null, 2));
            const partitions = metadata.topics[0].partitions.length;
            if(partitions < numPartitions){
                console.log(`[Admin] ${topic} has ${partitions} partition(s), increasing to ${numPartitions}`)
                await admin.createPartitions({ topicPartitions: [{ topic, count: numPartitions }] })
            }
            else{
                console.log("the partions are stated as required");
            }
        }catch (e) {
            console.log(`[Admin] Could not fetch metadata for "${topic}" yet. due to ${e}`);
        }
    }
    catch (error) {
        console.error(`Error while creating topic "${topic}":`, error);
        throw error;
    }
    finally {
        await admin.disconnect();
        console.log(`Disconnected from Kafka broker(s): ${config.brokers.join(', ')}`);
    }  
}

async function main() {
    for(let i = 0; i < topics.length; i++){
        await createTopicIfNotExists(topics[i]);
    }
}
if (require.main === module) {
    main().then(() => {
        process.exit(0);
    }).catch((e) => {
        console.log(e);
        process.exit(1);
    })
}