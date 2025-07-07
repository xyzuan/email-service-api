import { Worker, type Job } from 'bullmq';
import { config } from '../config/env.js';
import { redisConnection } from '../config/redis.js';
import { mailSendQueue, mailDlqQueue } from '../queue/mail.queue.js';
import { getDefaultMailer, type Mailer } from '../mail/mailer.js';

export interface CreateWorkerOpts {
  mailer?: Mailer;
  concurrency?: number;
}

/**
 * A job is exhausted (no more retries) when BullMQ will not retry it.
 * Per BullMQ: retry happens only when `attemptsMade + 1 < attempts`; a final
 * failure is when `attemptsMade + 1 >= attempts`. We use that form so a job
 * that still has retries left is NOT moved to the DLQ prematurely, while a
 * job that has used all attempts IS. The two worker tests pin this boundary.
 */
function isExhausted(job: Job): boolean {
  const attempts = job.opts?.attempts ?? config.retryAttempts;
  return job.attemptsMade + 1 >= attempts;
}

export interface MailWorker {
  close(): Promise<void>;
}

/**
 * Create a BullMQ worker on 'mail-send'. Each job calls mailer.send(job.data).
 * Throwing lets BullMQ schedule the next attempt per backoff. On a FINAL
 * (exhausted) failure, the job is copied to mail-dlq (preserving payload +
 * metadata) and then removed from mail-send, freeing its jobId so a later
 * DLQ replay can re-add it (BullMQ's jobId dedup otherwise blocks re-add).
 */
export function createMailWorker(opts: CreateWorkerOpts = {}): MailWorker {
  const mailer = opts.mailer ?? getDefaultMailer();
  const concurrency = opts.concurrency ?? config.workerConcurrency;

  const worker = new Worker(
    'mail-send',
    async (job) => {
      await mailer.send(job.data);
    },
    { concurrency, connection: redisConnection },
  );

  worker.on('failed', async (job, err) => {
    if (!job) return;
    if (isExhausted(job)) {
      await mailDlqQueue.add(
        'dlq',
        {
          ...job.data,
          _meta: {
            messageId: job.data.messageId,
            attemptsMade: job.attemptsMade,
            lastError: job.failedReason ?? err?.message,
          },
        },
        { jobId: job.id },
      );
      await job.remove();
    }
  });

  return {
    async close() {
      await worker.close();
    },
  };
}

/**
 * Close a worker returned by createMailWorker (or a raw BullMQ Worker).
 */
export async function closeWorker(worker: { close(): Promise<void> }): Promise<void> {
  await worker.close();
}
