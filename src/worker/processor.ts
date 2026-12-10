import { prisma } from "../db/prisma";

export const processJob = async (jobId: string) => {

    try {
        await prisma.job.updateMany({
            where: { id: jobId, status: 'PENDING' },
            data: { status: 'COMPLETED' }
        });
    } catch (error) {
        console.error('PRISMA ERROR MESSAGE:', error instanceof Error ? error.message : error);
    }
}