import { kafka } from "./client"

export const TOPICS = {
    MAIN : 'jobs.main',
} as const;

export const ensureTopics = async () => {

    const admin = kafka.admin();
    await admin.connect();

    try {
        const existing = await admin.listTopics();
        if (!existing.includes(TOPICS.MAIN)) {
            await admin.createTopics({
                topics : [
                    {
                        topic : TOPICS.MAIN,
                        numPartitions : 1,
                        replicationFactor : 1,
                    },
                ],
            });
        }
        
    } finally {
        // Always disconnect admin clients-leaving them open hangs process exit
        await admin.disconnect();
    }
}