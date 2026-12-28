import { Prisma } from "../../generated/prisma/client";
import { prisma } from "../db/prisma";
import { publishJob } from "../kafka/producer";
import { TOPICS } from "../kafka/topics";

export const createJob = async (type: string, payload: Record<string, unknown>, idempotencyKey?: string | undefined, tenantId?: string | undefined) => {

    try {

        if (idempotencyKey) {

            const job = await prisma.job.findUnique({ where: { idempotencyKey } });

            if (job)
                return { job, isDuplicate: true };
        }

        const newJob = await prisma.$transaction(async (tx) => {

            const job = await tx.job.create({
                data: {
                    type,
                    payload: payload as Prisma.InputJsonObject,
                    idempotencyKey
                }
            });

            await tx.jobEvent.create({
                data: {
                    jobId: job.id,
                    fromStatus: "PENDING",
                    toStatus: "PENDING",
                    metadata: { workerPid: process.pid }
                }
            });

            await tx.outboxEvent.create({
                data: {
                    topic: TOPICS.MAIN,
                    key: tenantId ?? job.id,
                    payload: { jobId: job.id, type: job.type, tenantId }
                },
            });

            return job;
        });

        return { job: newJob, isDuplicate: false };

    } catch (error) {

        if (error instanceof Prisma.PrismaClientKnownRequestError && error.code === 'P2002') {
            const job = await prisma.job.findUnique({ where: { idempotencyKey } });
            if (job)
                return { job, isDuplicate: true }
        }
        console.error(error);
        throw error;
    }

}


export const getJob = async (id: string) => {
    return prisma.job.findUnique({ where: { id }, include: { events: { orderBy: { createdAt: 'asc' } } } });
};

export const retryJob = async (id: string) => {

    const { outcome, job } = await prisma.$transaction(async (tx) => {

        const updated = await tx.job.updateMany({
            where: { id, status: 'FAILED' },
            data: { status: 'PENDING', attempts: 0, lastError: null }
        });

        if (updated.count === 0) {

            const existing = await tx.job.findUnique({ where: { id } });
            return existing ? { outcome: 'NOT_FAILED' as const, job: existing } : { outcome: 'NOT_FOUND' as const, job: null };
        }

        await tx.jobEvent.create({
            data: {
                jobId: id,
                fromStatus: 'FAILED',
                toStatus: 'PENDING',
                metadata: { reason: 'manual_dlq_replay' }
            }
        });

        const job = await tx.job.findUniqueOrThrow({ where: { id } });

        await tx.outboxEvent.create({
            data: {
                topic: TOPICS.MAIN,
                key: job.tenantId ?? job.id,
                payload: { jobId: job.id, type: job.type, tenantId : job.tenantId }
            },
        })

        return { outcome: 'REQUED', job: job };

    })

    return { outcome, job };
}