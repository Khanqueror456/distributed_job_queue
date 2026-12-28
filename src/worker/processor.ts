import { prisma } from '../db/prisma.js';
import { publishDlqJob, publishRetryJob } from '../kafka/producer.js';
import { TOPICS } from '../kafka/topics.js';
import { jobDurationSeconds, jobsProcessedTotal, activeJobsGauge } from '../metrics.js';
import { computeRetryPlan } from './backoff.js';

export const processJob = async (jobId: string): Promise<void> => {
  // 1. Transaction 1: Atomic Claim (PENDING -> PROCESSING)
  const claimed = await prisma.$transaction(async (tx) => {

    const job = await tx.job.findFirst({ where: { id: jobId } });
    const result = await tx.job.updateMany({
      where: { id: jobId, status: { in: ['PENDING', 'RETRYING'] } },
      data: { status: 'PROCESSING', attempts: { increment: 1 } },
    });

    if (result.count === 0) {
      return false;
    }


    await tx.jobEvent.create({
      data: {
        jobId,
        fromStatus: job?.status,
        toStatus: 'PROCESSING',
        metadata: { workerPid: process.pid },
      },
    });

    return job;
  });

  if (!claimed) {
    console.log(`[${jobId}] Already claimed or not PENDING, skipping`);
    return;
  }
  
  activeJobsGauge.inc();
  const endTimer = jobDurationSeconds.startTimer({ type : claimed.type })
  // 2. Execute Work OUTSIDE any DB transaction
  try {
    const job = await prisma.job.findUnique({ where: { id: jobId } });
    if (!job) {
      throw new Error(`Job ${jobId} disappeared after claiming`);
    }

    // await new Promise((r) => setTimeout(r, 500));

    if (job.type === 'fail-test') {
      throw new Error('Simulated handler failure');
    }

    // Challenge 4C: Test Transient Failure → Auto-Recovery

    if (job.type === 'flaky-test') {

      if (job.attempts < 3) {
        throw new Error("Simulated failure for retry");
      }
    }

    // 3a. Transaction 2 (Success): PROCESSING -> COMPLETED
    await prisma.$transaction(async (tx) => {
      const updated = await tx.job.updateMany({
        where: { id: jobId, status: 'PROCESSING' },
        data: { status: 'COMPLETED' },
      });

      if (updated.count === 1) {
        await tx.jobEvent.create({
          data: {
            jobId,
            fromStatus: 'PROCESSING',
            toStatus: 'COMPLETED',
            metadata: { workerPid: process.pid },
          },
        });
      }
    });

    jobsProcessedTotal.inc({ type : claimed.type, outcome : 'completed' });
  } catch (error) {
    const errorMessage = error instanceof Error ? error.message : String(error);

    const job = await prisma.job.findFirst({ where: { id: jobId } });

    if (!job)
      return;

    if (job?.attempts < job?.maxAttempts) {

      console.log("Retrying job with attempt -", job.attempts);
      const { topic, retryAt, delayMs } = await computeRetryPlan(job.attempts);
      await prisma.$transaction(async (tx) => {

        const updated = await tx.job.updateMany({
          where: { id: jobId, status: 'PROCESSING' },
          data: { status: 'RETRYING', lastError : errorMessage }
        });

        if (updated.count === 1) {

          await tx.jobEvent.create({
            data: {
              jobId,
              fromStatus: 'PROCESSING',
              toStatus: 'RETRYING',
              metadata: { attempt: job.attempts, nextRetryAt: new Date(retryAt), error: errorMessage }
            }
          })
        }
      });

      // Publish after DB transaction commit
      await publishRetryJob({ topic, jobId, type: job.type, attempt: job.attempts, retryAt, error: errorMessage })
      jobsProcessedTotal.inc({ type : job.type, outcome : 'retrying' });
    }

    else if (job.attempts >= job.maxAttempts) {

      // 3b. Transaction 2 (Failure): PROCESSING -> FAILED
      await prisma.$transaction(async (tx) => {
        const updated = await tx.job.updateMany({
          where: { id: jobId, status: 'PROCESSING' },
          data: { status: 'FAILED', lastError: errorMessage },
        });

        if (updated.count === 1) {
          await tx.jobEvent.create({
            data: {
              jobId,
              fromStatus: 'PROCESSING',
              toStatus: 'FAILED',
              metadata: { workerPid: process.pid, error: errorMessage, dlqTopic : TOPICS.DLQ },
            },
          });
        }
      });

      await publishDlqJob({
        jobId, 
        type : job.type,
        payload : job.payload,
        attempts : job.attempts,
        error : errorMessage
      });

      jobsProcessedTotal.inc({ type : job.type, outcome : 'failed' });
    }
  } finally {
    endTimer();
    activeJobsGauge.dec();
  }
};