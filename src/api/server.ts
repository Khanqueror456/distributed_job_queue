import express from "express";
import { env } from "../config/env";
import { ensureTopics } from "../kafka/topics";
import { connectProducer } from "../kafka/producer";
import { router } from "./routes";

const app = express();

app.use(express.json());
await ensureTopics();
await connectProducer();
app.get('/', (req, res) => {
    res.status(200).json({message : "Hello World!"})
});

app.use('/api/v1', router);

app.listen(env.PORT, () => console.log(`Server is running on PORT ${env.PORT}`));