import express from "express";
import { env } from "../config/env";

const app = express();

app.post('');
app.get('');

app.listen(env.PORT, () => console.log(`Server is running on PORT ${env.PORT}`));