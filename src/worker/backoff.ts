import { RETRY_TOPICS } from "../kafka/topics";

export async function computeRetryPlan(attempt : number) {

    let baseMs = 0;
    let topic : string = "";
    if (attempt === 1) {
        baseMs = 10_000;
        topic = RETRY_TOPICS[0];
    }
    
    else if (attempt === 2) {
        baseMs = 30_000;
        topic = RETRY_TOPICS[1];
    }
    
    else if (attempt >= 3) {
        baseMs = 300_000;
        topic = RETRY_TOPICS[2];
    }

    const jitter = baseMs * 0.2 * (Math.random() * 2 - 1);
    const delayMs : number = Math.max(1000, Math.round(baseMs + jitter));
    const retryAt : number = Date.now() + delayMs;

    return { topic, retryAt, delayMs };

}