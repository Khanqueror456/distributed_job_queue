import { kafka } from "../kafka/client";
import { TOPICS } from "../kafka/topics";
import { prisma } from "../db/prisma";

const consumer = kafka.consumer({ groupId: 'job-workers' });

async function startWorker(): Promise<void> {
    await consumer.connect();
    await consumer.subscribe({ topic: TOPICS.MAIN, fromBeginning: true });

    await consumer.run({
        eachMessage: async ({ topic, partition, message }) => {
            if (!message.value) return;

            const { jobId, type } = JSON.parse(message.value.toString()) as {
                jobId: string;
                type: string;
            };

            console.log(`[${topic}:${partition}] Received job ${jobId} (${type})`);

            // TODO (Challenge 1B) : Simulate work and update job status to COMPLETED in Postgres
            await new Promise((r) => setTimeout(r, 500))
            try {
                await prisma.job.updateMany({
                    where: { id: jobId, status : 'PENDING' },
                    data: { status: 'COMPLETED' }
                });
            } catch (error) {
                console.error('PRISMA ERROR MESSAGE:', error instanceof Error ? error.message : error);
            }
        },
    });
}

startWorker().catch((err) => {
    console.error('Worker failed to start', err);
    process.exit(1);
});