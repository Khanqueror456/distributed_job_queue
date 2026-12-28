import express from "express";
import { env } from "../config/env";
import { ensureTopics } from "../kafka/topics";
import { connectProducer } from "../kafka/producer";
import { router } from "./routes";
import { startOutboxRelay } from "../worker/outbox-relay";
import { shutdown } from "../utils/shutdown";
import { register } from "../metrics";

const app = express();

app.use(express.json());
await ensureTopics();
await connectProducer();
const timer : NodeJS.Timeout = startOutboxRelay();
app.get('/', (req, res) => {
    res.status(200).json({message : "Hello World!"})
});

app.use('/api/v1', router);
app.get('/metrics', async (req, res) => {
    res.set('Content-Type', register.contentType);
    res.end(await register.metrics());
});

app.listen(env.PORT, () => console.log(`Server is running on PORT ${env.PORT}`));

process.on('SIGTERM', () => shutdown('SIGTERM', timer));
process.on('SIGINT', () => shutdown('SIGINT', timer));