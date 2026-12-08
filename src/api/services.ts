import { Prisma } from "../../generated/prisma/client";
import { prisma } from "../db/prisma";

export const createJob = async (type: string, payload: Record<string, unknown>) => {

    try {

        const newJob = await prisma.job.create({
            data: {
                type,
                payload: payload as Prisma.InputJsonObject
            }
        });

        return newJob;

    } catch (error) {
        console.error(error);
    }

}


export const getJob = async (id : string) => {

    try {
        const job = await prisma.job.findFirst({ where: { id } });

        if (!job)
            throw new Error("Job not Found");

        return job;
    } catch (error) {
        console.log(error);
    }
}