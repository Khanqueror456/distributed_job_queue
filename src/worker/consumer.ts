import { kafka } from "../kafka/client";
import { TOPICS } from "../kafka/topics";
import { processJob } from "./processor";
import { connectProducer, disconnectProducer } from "../kafka/producer";
import { startRetryRelay } from "./retry-consumer";
import { env } from "../config/env";
import { prisma } from "../db/prisma";

import http from 'http';
import { register } from '../metrics.js';

const METRICS_PORT = Number(env.WORKER_METRICS_PORT);

const metricsServer = http.createServer(async (req, res) => {
    if (req.url === '/metrics') {
        res.setHeader('Content-Type', register.contentType);
        res.end(await register.metrics());
        return;
    }

    res.writeHead(404).end();
});

metricsServer.listen(METRICS_PORT, () => {
    console.log(`[Worker ${process.pid}] Metrics exposted on :${METRICS_PORT}/metrics`);
});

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

    await consumer.subscribe({ topic: TOPICS.MAIN, fromBeginning: false });

    await consumer.run({
        // Disable background timer commits-we control exact offset acknowledgement
        autoCommit: true,
        autoCommitThreshold: 1,
        eachBatchAutoResolve: false,
        eachBatch: async ({ batch, resolveOffset, heartbeat, commitOffsetsIfNecessary, isRunning, isStale }) => {

            const messages = [...batch.messages];
            console.log(`[Batch] p:${batch.partition} size:${batch.messages.length} first:${batch.firstOffset()} last:${batch.lastOffset()}`);
            for (let i = 0; i < messages.length; i += BATCH_CONCURRENCY) {

                if (!isRunning() || isStale() || isShuttingDown) break;

                const chunk = messages.slice(i, i + BATCH_CONCURRENCY);

                await Promise.all(
                    chunk.map(async (message) => {

                        if (!message.value) {
                            // resolveOffset(message.offset);
                            return;
                        }

                        let parsed: { jobId: string; type: string, tenantId: string | undefined };

                        try {
                            parsed = JSON.parse(message.value.toString());
                            if (!parsed.jobId) throw new Error('Missing jobId');
                        } catch (error) {
                            console.error(`Poison message at offset ${message.offset}, skipping`, error);
                            // resolveOffset(message.offset);
                            return;
                        }

                        activeJobs++;

                        try {
                            console.log(`[p:${batch.partition} o:${message.offset}] Received job ${parsed.jobId} (tenant: ${parsed.tenantId}, type: ${parsed.type})`,);
                            await processJob(parsed.jobId);
                            resolveOffset(message.offset);
                        }

                        finally {
                            activeJobs--;
                        }
                    })
                );

                const lastOffset = chunk[chunk.length - 1]?.offset;
                if (lastOffset !== undefined) {
                    resolveOffset(lastOffset);
                }
                await commitOffsetsIfNecessary();
                await heartbeat();
            }
        }
    });

    await startRetryRelay();

}

async function shutdown(signal: string): Promise<void> {

    if (isShuttingDown) return;
    isShuttingDown = true;
    console.log(`\n[Worker ${process.pid}] Received ${signal}. Draining ${activeJobs} in-flight jobs...`);

    // Wait briefly for in-flight jobs in the current chunk to finish
    while (activeJobs > 0) {
        await new Promise((r) => setTimeout(r, 100));
    }

    await consumer.disconnect();
    await disconnectProducer();
    await prisma.$disconnect();
    metricsServer.close();
    console.log(`[Worker ${process.pid}] Clean shutdown complete.`);
    process.exit(0);
}

process.on('SIGTERM', () => void shutdown('SIGTERM'));
process.on('SIGINT', () => void shutdown('SIGINT'));

startWorker().catch((err) => {
    console.error('Worker failed to start', err);
    process.exit(1);
});
