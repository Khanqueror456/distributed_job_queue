import { prisma } from "../db/prisma";

export const processJob = async (jobId: string) => {

    try {
        await prisma.$transaction(async (tx) => {
            await tx.job.updateMany({
                where : { id : jobId, status : 'PENDING' },
                data : { status : 'COMPLETED' }
            });

            await tx.jobEvent.updateMany({
                where : { jobId, fromStatus : 'PENDING' },
                data : { toStatus : 'COMPLETED' }
            });
        })
    } catch (error) {
        console.error('PRISMA ERROR MESSAGE:', error instanceof Error ? error.message : error);
    }
}