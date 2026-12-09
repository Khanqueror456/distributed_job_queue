import { createJob } from "./services";
import { getJob } from "./services";
import { Request, Response } from "express";
import { getJobSchema, createJobSchema } from "./schema";
export const createJobController = async (req: Request, res: Response) => {

    try {

        const parsedBody = createJobSchema.safeParse(req.body);
        if (!parsedBody.success) {

            throw new Error('Invalid schema for creating a job');
        }

        const { type, payload } = parsedBody.data;
        const job = await createJob(type, payload);

        res.status(200).json({ job });

    } catch (error) {

        console.error(error);
    }

}

export const getJobController = async (req: Request, res: Response) => {

    try {

        const parsedId = getJobSchema.safeParse(req.params.id);

        if (!parsedId.success) {
            throw new Error('Invalid schema for getting a job');
        }

        const job = await getJob(parsedId.data.id);
        res.status(200).json({ job });

    } catch (error) {
        console.error(error);
    }
}