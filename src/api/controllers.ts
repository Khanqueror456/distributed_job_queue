import { createJob } from "./services";
import { getJob } from "./services";
import { Request, Response } from "express";
import { getJobSchema, createJobSchema, idempotencyKeySchema } from "./schema";
export const createJobController = async (req: Request, res: Response) => {

    try {
        let idempotencyKey = req.header('Idempotency-Key');
        let parsedIdempotencyKey;

        if (idempotencyKey)
            parsedIdempotencyKey = idempotencyKeySchema.safeParse({idempotencyKey});

        // console.log("parsedIdempotencyKey", parsedIdempotencyKey);

        if (!parsedIdempotencyKey?.success) {
            res.status(400).json({ error : "Invalid Idempotency-Key error", idempotencyKey});
            return;
        }

        const parsedBody = createJobSchema.safeParse(req.body);
        if (!parsedBody.success) {

            throw new Error('Invalid schema for creating a job');
        }

        const { type, payload } = parsedBody.data;
        const {job, isDuplicate} = await createJob(type, payload, idempotencyKey);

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
        const parsedId = getJobSchema.safeParse({id});
        if (!parsedId.success) {
            res.status(400).json({ error : 'Invalid job ID format' });
            return;
        }

        const job = await getJob(parsedId.data.id);
        // console.log(job);
        if (!job) {
            res.status(404).json({ error : 'Job not found' });
            return;
        }
        res.status(200).json({ job });

    } catch (error) {
        console.error('Failed to fetch job', error);
        res.status(500).json({ error : 'Internal server error' });
    }
};