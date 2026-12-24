import { includes } from "zod";
import { Prisma } from "../../generated/prisma/client";
import { prisma } from "../db/prisma";
import { publishJob } from "../kafka/producer";

export const createJob = async (type: string, payload: Record<string, unknown>, idempotencyKey? : string | undefined) => {

    try {

        if (idempotencyKey) {

            const job = await prisma.job.findUnique({ where : { idempotencyKey }});

            if (job)
                return {job, isDuplicate : true};
        }

        const newJob = await prisma.$transaction(async (tx) => {

            const job = await tx.job.create({
                data : {
                    type,
                    payload : payload as Prisma.InputJsonObject,
                    idempotencyKey
                }
            });

            await tx.jobEvent.create({
                data : {
                    jobId : job.id,
                    fromStatus : "PENDING",
                    toStatus : "PENDING",
                    metadata : { workerPid : process.pid }
                }
            });

            return job;
        });

        await publishJob(newJob.id, newJob.type);
        return {job : newJob, isDuplicate : false};

    } catch (error) {

        if (error instanceof Prisma.PrismaClientKnownRequestError && error.code === 'P2002') {
            const job = await prisma.job.findUnique({ where : { idempotencyKey }});
            if (job)
                return { job, isDuplicate : true}
        }
        console.error(error);
        throw error;
    }

}


export const getJob = async (id: string) => {
  return prisma.job.findUnique({ where: { id },  include : {events : {orderBy : { createdAt : 'asc' }}}} );
};

export const retryJob = async (id : string) => {

    const updated = await prisma.job.updateMany({
        where : {id, status : 'FAILED'},
        data : {status : 'PROCESSING'}
    });

    if (updated.count > 0) {

        await prisma.jobEvent.create({
            data : {
                jobId : id,
                fromStatus : 'FAILED',
                toStatus : 'PROCESSING',
                metadata : { reason : 'manual_dlq_replay' }
            }
        });
    }

    const job = await prisma.job.findUnique({
        where : {
            id : id
        }
    });

    return job;
}