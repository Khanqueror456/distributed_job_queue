import { Router } from "express";
import { getJobController, createJobController, retryJobController } from "./controllers";

export const router = Router();

router.post("/jobs", createJobController);
router.get('/jobs/:id', getJobController);
router.post("/jobs/:id/retry",  retryJobController);