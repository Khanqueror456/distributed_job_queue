import { Kafka, logLevel } from "kafkajs";

export const kafka = new Kafka({
    clientId : 'job-queue-service',
    brokers : (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(','),
    logLevel : logLevel.WARN
})