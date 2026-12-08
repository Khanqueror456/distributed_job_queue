import { kafka } from "./client";
import { TOPICS } from "./topics";

const producer = kafka.producer();
let isConnected = false;

export async function connectProducer() : Promise<void> {
    if (!isConnected) {
        await producer.connect();
        isConnected = true;
    }
}

export async function publishJob(jobId: string, type: string): Promise<void> {
  await producer.send({
    topic: TOPICS.MAIN,
    messages: [
      {
        // Messages with the same key always land in the same partition (ordering guarantee)
        key: jobId,
        // Kafka transmits raw bytes—serialize payloads explicitly
        value: JSON.stringify({ jobId, type }),
      },
    ],
  });
}