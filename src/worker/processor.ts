import { prisma } from "../db/prisma";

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
                data : { jobId : jobId, payload : job?.payload, fromStatus : job?.status, toStatus : 'COMPLETED' }
            });
        })
    } catch (error) {
        console.error('PRISMA ERROR MESSAGE:', error instanceof Error ? error.message : error);
    }
}