import express from "express";
import { env } from "../config/env";

const app = express();

// app.post('');
app.get('/', (req, res) => {
    res.status(200).json({message : "Hello World!"})
});

app.listen(env.PORT, () => console.log(`Server is running on PORT ${env.PORT}`));