import { kafka } from "./client"

export const MAIN_PARTITIONS = 6;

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
                    numPartitions : topic === TOPICS.MAIN ? MAIN_PARTITIONS : 1,
                    replicationFactor : 1,
                })),
            });
        }

        // Scale existing jobs.main up to 6 partitions if it was created earlier with 1
        const metadata = await admin.fetchTopicMetadata({ topics : [TOPICS.MAIN]});
        const currentCount = metadata.topics[0]?.partitions.length ?? 0;

        if (currentCount < MAIN_PARTITIONS) {
            await admin.createPartitions({
                topicPartitions : [{ topic : TOPICS.MAIN, count : MAIN_PARTITIONS }]
            });

            console.log(`Scaled ${TOPICS.MAIN} from ${currentCount} -> ${MAIN_PARTITIONS} partitions`);
        }
        
    } finally {
        // Always disconnect admin clients-leaving them open hangs process exit
        await admin.disconnect();
    }
}