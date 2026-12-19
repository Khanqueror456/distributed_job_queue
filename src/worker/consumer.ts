import { kafka } from "../kafka/client";
import { TOPICS } from "../kafka/topics";
import { processJob } from "./processor";
import { connectProducer } from "../kafka/producer";
import { startRetryRelay } from "./retry-consumer";

await connectProducer();
const consumer = kafka.consumer({ groupId: 'job-workers' });

async function startWorker(): Promise<void> {
    await consumer.connect();
    await consumer.subscribe({ topic: TOPICS.MAIN, fromBeginning: true });

    await consumer.run({
        // Disable background timer commits-we control exact offset acknowledgement
        autoCommit : false,
        eachMessage: async ({ topic, partition, message }) => {
            if (!message.value) return;

            const { jobId, type } = JSON.parse(message.value.toString()) as {
                jobId: string;
                type: string;
            };

            console.log(`[${topic}:${partition}] Received job ${jobId} (${type})`);

            // Note : processJob handles business/handler error internally by marking FAILED
            // If a transient DB outage throws out of processJob, we intentionally do NOT commit
            // the offset so Kafka redelivers the message once Postgres recovers.
            await processJob(jobId);

            // Kafka expects the NEXT offset to read (current offset + 1) as a BigInt string
            const nextOffset = (BigInt(message.offset) + 1n).toString();
            await consumer.commitOffsets([{ topic, partition, offset : nextOffset }]);
            
        },
    });
}

startWorker().catch((err) => {
    console.error('Worker failed to start', err);
    process.exit(1);
});

startRetryRelay().catch((err) => {
    console.error('Worker failed to start', err);
    process.exit(1);
});