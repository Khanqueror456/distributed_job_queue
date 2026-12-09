import { Router } from "express";
import { getJobController, createJobController } from "./controllers";

export const router = Router();

router.post("/jobs", createJobController);
router.get('/jobs/:id', getJobController);
