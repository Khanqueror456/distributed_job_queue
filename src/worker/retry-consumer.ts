import { kafka } from "../kafka/client.js";
import { RETRY_TOPICS } from "../kafka/topics.js";
import { connectProducer, publishJob } from "../kafka/producer.js";

const retryConsumer = kafka.consumer({ groupId: 'job-retry-relays' });

export async function startRetryRelay(): Promise<void> {

    await connectProducer();
    await retryConsumer.connect();

    for (const topic of RETRY_TOPICS) {
        await retryConsumer.subscribe({ topic, fromBeginning: false });
    }

    await retryConsumer.run({
        autoCommit: false,
        eachMessage: async ({ topic, partition, message }) => {

            if (!message.value) return;

            const { jobId, type } = JSON.parse(message.value.toString()) as {
                jobId: string;
                type: string;
            };

            const retryAtHeader = message.headers?.retryAt?.toString();
            const retryAt = retryAtHeader ? Number(retryAtHeader) : Date.now();
            const delayMs = Number.isFinite(retryAt) ? Math.max(0, retryAt - Date.now()) : 0;
            const nextOffset = (BigInt(message.offset) + 1n).toString();

            if (delayMs > 0) {
                console.log(`[${topic}:${partition}] Pausing ${delayMs}ms for job ${jobId}`);
                retryConsumer.pause([{ topic, partitions: [partition] }]);

                // Do NOT await this—return immediately so KafkaJS keeps sending heartbeats!
                setTimeout(async () => {
                    try {
                        console.log(`[${topic}:${partition}] Re-queuing job ${jobId} to jobs.main`);
                        await publishJob(jobId, type);
                        await retryConsumer.commitOffsets([{ topic, partition, offset: nextOffset }]);
                    } catch (err) {
                        console.error(`[${topic}:${partition}] Failed to relay job ${jobId}:`, err);
                    } finally {
                        retryConsumer.resume([{ topic, partitions: [partition] }]);
                    }
                }, delayMs);

                return;
            }

            console.log(`[${topic}:${partition}] Re-queuing job ${jobId} to jobs.main`);
            await publishJob(jobId, type);
        }
    });
}