import 'dotenv/config';
import { z } from "zod";

const schema = z.object({
    PORT : z.coerce.number().default(3000),
    DATABASE_URL : z.string().default("postgresql://postgres:postgres@localhost:5432/jobqueue?schema=public"),
    KAFKA_BROKERS : z.string().default("localhost:9092"),
    WORKER_CONCURRENCY : z.coerce.number().int().optional(),
    WORKER_METRICS_PORT : z.coerce.number().int().default(9100),
});

const parsed = schema.safeParse(process.env);

if (!parsed.success) {
    console.error("Invalid environmental variables", parsed.error.flatten().fieldErrors);
    process.exit(1);
}

export const env = parsed.data;