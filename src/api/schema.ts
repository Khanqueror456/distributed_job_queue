import { z } from 'zod';

export const createJobSchema = z.object({
    type : z.string().min(1),
    payload : z.record(z.string(), z.unknown())
});

export const getJobSchema = z.object({
    id : z.string().trim().pipe(z.uuid())
})

export const idempotencyKeySchema = z.object({
    idempotencyKey : z.string().trim().min(1).max(255).optional()
})