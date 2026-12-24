import { kafka } from "./client"

export const TOPICS = {
    MAIN : 'jobs.main',
    RETRY_5S : 'jobs.retry.5s',
    RETRY_30S : 'jobs.retry.30s',
    RETRY_5M : 'jobs.retry.5m',
    DLQ : 'jobs.dlq',
} as const;

export const RETRY_TOPICS = [
    TOPICS.RETRY_5S,
    TOPICS.RETRY_30S,
    TOPICS.RETRY_5M,
] as const;

export const ensureTopics = async () => {

    const admin = kafka.admin();
    await admin.connect();

    try {
        const existing = await admin.listTopics();
        const allTopics = Object.values(TOPICS);
        const missing = allTopics.filter((t) => !existing.includes(t));
        if (missing.length > 0) {
            await admin.createTopics({
                topics : missing.map((topic) => ({
                    topic,
                    numPartitions : 1,
                    replicationFactor : 1,
                })),
            });
        }
        
    } finally {
        // Always disconnect admin clients-leaving them open hangs process exit
        await admin.disconnect();
    }
}