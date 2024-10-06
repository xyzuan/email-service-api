import { Queue, type Job } from 'bullmq';
import { config } from '../config/env.js';
import { redisConnection } from '../config/redis.js';
import type { MailPayload } from '../mail/mailer.js';

export const QUEUE_MAIL_SEND = 'mail-send';
export const QUEUE_MAIL_DLQ = 'mail-dlq';

const sendDefaultJobOptions = {
  attempts: config.retryAttempts,
  backoff: { type: config.retryMode, delay: config.retryDelayMs },
  removeOnComplete: { count: 5000 },
  removeOnFail: { count: 1000 },
};

const dlqDefaultJobOptions = {
  removeOnComplete: { count: 5000 },
  removeOnFail: { count: 5000 },
};

export const mailSendQueue: Queue = new Queue(QUEUE_MAIL_SEND, {
  connection: redisConnection,
  defaultJobOptions: sendDefaultJobOptions,
});

export const mailDlqQueue: Queue = new Queue(QUEUE_MAIL_DLQ, {
  connection: redisConnection,
  defaultJobOptions: dlqDefaultJobOptions,
});

/**
 * Enqueue a mail job with jobId = payload.messageId for idempotent dedup.
 * Returns the Job, or null if a job with that messageId already exists
 * (BullMQ silently ignores a duplicate jobId).
 */
export async function enqueueMailJob(payload: MailPayload): Promise<Job | null> {
  return mailSendQueue.add('mail', payload, { jobId: payload.messageId });
}

export async function closeQueues(): Promise<void> {
  await Promise.all([mailSendQueue.close(), mailDlqQueue.close()]);
}
