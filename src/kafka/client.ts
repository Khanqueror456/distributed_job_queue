import { Kafka, logLevel } from "kafkajs";
import { env } from "../config/env";

export const kafka = new Kafka({
    clientId : 'job-queue-service',
    brokers : (env.KAFKA_BROKERS ?? 'localhost:9092').split(','),
    logLevel : logLevel.WARN
})