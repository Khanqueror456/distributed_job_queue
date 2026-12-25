import { kafka } from "../kafka/client";
import { TOPICS } from "../kafka/topics";
import { processJob } from "./processor";
import { connectProducer, disconnectProducer } from "../kafka/producer";
import { startRetryRelay } from "./retry-consumer";
import { env } from "../config/env";
import { prisma } from "../db/prisma";

await connectProducer();
const consumer = kafka.consumer({ groupId: 'job-workers' });
const BATCH_CONCURRENCY = Number(env.WORKER_CONCURRENCY ?? 3);

let isShuttingDown = false;
let activeJobs = 0;

async function startWorker(): Promise<void> {
    await connectProducer();
    await consumer.connect();

    consumer.on(consumer.events.GROUP_JOIN, ({ payload }) => {
        console.log(
            `[Worker ${process.pid}] Joined group. Assigned partitions:`,
            payload.memberAssignment[TOPICS.MAIN] ?? []
        );
    });

    await consumer.subscribe({ topic: TOPICS.MAIN, fromBeginning: true });

    await consumer.run({
        // Disable background timer commits-we control exact offset acknowledgement
        autoCommit : false,
        eachBatchAutoResolve : false,
        // eachMessage: async ({ topic, partition, message }) => {
        //     if (!message.value) return;

        //     const { jobId, type } = JSON.parse(message.value.toString()) as {
        //         jobId: string;
        //         type: string;
        //     };

        //     console.log(`[${topic}:${partition}] Received job ${jobId} (${type})`);

        //     // Note : processJob handles business/handler error internally by marking FAILED
        //     // If a transient DB outage throws out of processJob, we intentionally do NOT commit
        //     // the offset so Kafka redelivers the message once Postgres recovers.
        //     await processJob(jobId);

        //     // Kafka expects the NEXT offset to read (current offset + 1) as a BigInt string
        //     const nextOffset = (BigInt(message.offset) + 1n).toString();
        //     await consumer.commitOffsets([{ topic, partition, offset : nextOffset }]);
            
        // },
        eachBatch : async ({ batch, resolveOffset, heartbeat, commitOffsetsIfNecessary, isRunning, isStale }) => {

            const messages = [...batch.messages];

            for (let i = 0; i < messages.length; i+= BATCH_CONCURRENCY) {

                if (!isRunning() || isStale() || isShuttingDown) break;

                const chunk = messages.slice(i, i + BATCH_CONCURRENCY);

                await Promise.all(
                    chunk.map(async (message) => {

                        if (!message.value) {
                            resolveOffset(message.offset);
                            return;
                        }

                        let parsed : {jobId : string; type : string};

                        try {
                            parsed = JSON.parse(message.value.toString());
                            if (!parsed.jobId) throw new Error('Missing jobId');
                        } catch (error) {
                            console.error(`Poison message at offset ${message.offset}, skipping`, error);
                            resolveOffset(message.offset);
                            return;
                        }

                        activeJobs++;

                        try {
                            await processJob(parsed.jobId);
                            resolveOffset(message.offset);
                        }

                        finally {
                            activeJobs--;
                        }
                    })
                );
                await commitOffsetsIfNecessary();
                await heartbeat();
            }
        }
    });

    await startRetryRelay();

}

async function shutdown(signal : string) : Promise<void> {

    if (isShuttingDown) return;
    isShuttingDown = true;
    console.log(`\n[Worker ${process.pid}] Received ${signal}. Draining ${activeJobs} in-flight jobs...`);

    // Wait briefly for in-flight jobs in the current chunk to finish
    while(activeJobs > 0) {
        await new Promise((r) => setTimeout(r, 100));
    }

    await consumer.disconnect();
    await disconnectProducer();
    await prisma.$disconnect();
    console.log(`[Worker ${process.pid}] Clean shutdown complete.`);
    process.exit(0);
}

process.on('SIGTERM', () => void shutdown('SIGTERM'));
process.on('SIGINT', () => void shutdown('SIGINT'));

startWorker().catch((err) => {
    console.error('Worker failed to start', err);
    process.exit(1);
});
