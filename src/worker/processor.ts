import { prisma } from "../db/prisma";
import { Prisma } from "../../generated/prisma/client";

export const processJob = async (jobId: string) => {

    try {
        await prisma.$transaction(async (tx) => {

            const job = await tx.job.findFirst({
                where : { id : jobId }
            });

            const result = await tx.job.updateMany({
                where : { id : jobId, status : 'PENDING' },
                data : { status : 'COMPLETED' }
            });

            if (result.count === 0) {
                return;
            }

            await tx.jobEvent.create({
                data : { jobId : jobId, metadata : job?.payload as Prisma.InputJsonObject, fromStatus : job?.status, toStatus : 'COMPLETED' }
            });
        })
    } catch (error) {
        console.error('PRISMA ERROR MESSAGE:', error instanceof Error ? error.message : error);
    }
}