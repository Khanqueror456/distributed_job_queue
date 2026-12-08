import express from "express";
import { env } from "../config/env";
import { ensureTopics } from "../kafka/topics";
import { connectProducer } from "../kafka/producer";

const app = express();

await ensureTopics();
await connectProducer();
app.get('/', (req, res) => {
    res.status(200).json({message : "Hello World!"})
});

app.post('/jobs', (res, req) => {
    
});

app.listen(env.PORT, () => console.log(`Server is running on PORT ${env.PORT}`));