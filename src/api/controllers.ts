import { createJob, retryJob } from "./services";
import { getJob } from "./services";
import { Request, Response } from "express";
import { getJobSchema, createJobSchema, idempotencyKeySchema } from "./schema";
import { jobsEnqueuedTotal } from "../metrics";
export const createJobController = async (req: Request, res: Response) => {

    try {
        let idempotencyKey = req.header('Idempotency-Key');
        let parsedIdempotencyKey;

        parsedIdempotencyKey = idempotencyKeySchema.safeParse({ idempotencyKey });
        
        if (!parsedIdempotencyKey?.success) {
            res.status(400).json({ error: "Invalid Idempotency-Key error" });
            return;
        }

        const parsedBody = createJobSchema.safeParse(req.body);
        if (!parsedBody.success) {

            throw new Error('Invalid schema for creating a job');
        }

        const { type, payload, tenantId } = parsedBody.data;
        const { job, isDuplicate } = await createJob(type, payload, idempotencyKey, tenantId);

        if (!isDuplicate) {
            jobsEnqueuedTotal.inc({ type });
        }

        res.status(isDuplicate ? 200 : 202).json({ job });

    } catch (error) {

        console.error(error);
        return;
    }

}

export const getJobController = async (req: Request, res: Response) => {

    try {

        // console.log(req.params.id);
        const id = req.params.id as string;
        const parsedId = getJobSchema.safeParse({ id });
        if (!parsedId.success) {
            res.status(400).json({ error: 'Invalid job ID format' });
            return;
        }

        const job = await getJob(parsedId.data.id);
        // console.log(job);
        if (!job) {
            res.status(404).json({ error: 'Job not found' });
            return;
        }
        res.status(200).json({ job });

    } catch (error) {
        console.error('Failed to fetch job', error);
        res.status(500).json({ error: 'Internal server error' });
    }
};

export const retryJobController = async (req: Request, res: Response) => {

    try {
        const id = req.params.id as string;
        const parsedId = getJobSchema.safeParse({ id });

        if (!parsedId.success) {
            res.status(400).json({ error: 'Invalid job ID format' });
            return;
        }

        const { outcome, job } = await retryJob(parsedId.data.id);

        if (outcome === 'NOT_FOUND') {
            res.status(404).json({ error: 'Job not found' });
            return;
        }

        else if (outcome === 'NOT_FAILED') {
            res.status(409).json({ error: `Job is ${job?.status}, only FAILED jobs can be replayed` });
            return;
        }

        res.status(202).json({ job: job });
        return;
    } catch (error) {
        console.error("Failed to replay job", error);
        res.status(500).json({ error : "Internal server error" });
    }

}