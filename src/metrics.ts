import client from 'prom-client';

export const register = new client.Registry();
client.collectDefaultMetrics({ register });

export const jobsEnqueuedTotal = new client.Counter({
    name : 'jobs_enqueued_total',
    help : 'Total jobs accepted by the API',
    labelNames : ['type'],
    registers : [register],
});

export const jobsProcessedTotal = new client.Counter({
    name : 'jobs_processed_total',
    help : 'Total jobs processed by workers',
    labelNames : ['type', 'outcome'], // completed | retrying | failed
    registers : [register],
});

export const jobDurationSeconds = new client.Histogram({
    name : 'job_duration_seconds',
    help : 'Time taken to execute a job',
    labelNames : ['type'],
    buckets : [0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10],
    registers : [register],
});

export const activeJobsGauge = new client.Gauge({
    name : 'worker_active_jobs',
    help : 'Number of jobs currently executing in this worker',
    registers : [register],
});