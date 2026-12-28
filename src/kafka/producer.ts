import { kafka } from "./client";
import { TOPICS } from "./topics";

export const producer = kafka.producer();
let isConnected = false;

export async function connectProducer() : Promise<void> {
    if (!isConnected) {
        await producer.connect();
        isConnected = true;
    }
}

export async function disconnectProducer() : Promise<void> {
  if (isConnected) {
    await producer.disconnect();
    isConnected = false;
  }
}

export async function publishJob(jobId: string, type: string, tenantId? : string): Promise<void> {
  await producer.send({
    topic: TOPICS.MAIN,
    messages: [
      {
        // Messages with the same key always land in the same partition (ordering guarantee)
        // All jobs for the same tenant hash to the same partition -> per-tenant ordering
        key: tenantId ?? jobId,
        // Kafka transmits raw bytes—serialize payloads explicitly
        value: JSON.stringify({ jobId, type, tenantId }),
      },
    ],
  });
}

export async function publishRetryJob(params : {
  topic : string;
  jobId : string;
  type : string;
  attempt : number;
  retryAt : number;
  error : string;
}) : Promise<void> {

    await producer.send({
      topic : params.topic,
      messages : [
        {
          key : params.jobId,
          value : JSON.stringify({ jobId : params.jobId, type : params.type }),
          headers : {
            attempt : String(params.attempt),
            retryAt : String(params.retryAt),
            error : params.error
          }
        }
      ]
    })
}


export async function publishDlqJob(params : {
  jobId : string;
  type : string;
  payload : unknown;
  attempts : number;
  error : string;
}) : Promise<void> {

  await producer.send({
    topic : TOPICS.DLQ,
    messages : [
      {
        key : params.jobId,
        value : JSON.stringify({
          jobId : params.jobId,
          type : params.type,
          payload : params.payload,
          attempts : params.attempts,
          error : params.error,
          failedAt : new Date().toISOString(),
        }),
        headers : {
          error : params.error,
          attempts : String(params.attempts),
        }
      }
    ]
  })
}