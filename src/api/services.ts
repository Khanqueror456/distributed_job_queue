import { Prisma } from "../../generated/prisma/client";
import { prisma } from "../db/prisma";
import { publishJob } from "../kafka/producer";

export const createJob = async (type: string, payload: Record<string, unknown>) => {

    try {
        
        const newJob = await prisma.$transaction(async (tx) => {

            const job = await tx.job.create({
                data : {
                    type,
                    payload : payload as Prisma.InputJsonObject
                }
            });

            await tx.jobEvent.create({
                data : {
                    jobId : job.id,
                    fromStatus : "PENDING",
                    toStatus : "PENDING",
                    metadata : payload as Prisma.InputJsonObject
                }
            });

            return job;
        });

        await publishJob(newJob.id, newJob.type);
        return newJob;

    } catch (error) {
        console.error(error);
    }

}


export const getJob = async (id: string) => {
  return prisma.job.findUnique({ where: { id } });
};