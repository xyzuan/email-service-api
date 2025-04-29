import { mailSendQueue, mailDlqQueue } from '../queue/mail.queue.js';
import { config } from '../config/env.js';

/**
 * Move DLQ jobs back to the main queue (one round). For each DLQ job in
 * wait/delayed/active (capped at dlqReplayBatchSize), re-add it to mail-send
 * with its original jobId (jobId = job.data.messageId), then remove the DLQ
 * copy. Because exhausted jobs were removed from mail-send on DLQ (see
 * worker), the jobId is free and the re-add succeeds — no dedup blocking.
 */
export async function replayDlq(): Promise<{ moved: number }> {
  const jobs = await mailDlqQueue.getJobs(
    ['wait', 'delayed', 'active'],
    0,
    config.dlqReplayBatchSize - 1,
  );
  let moved = 0;
  for (const job of jobs) {
    const data = job.data as any;
    const messageId: string | undefined = data?.messageId ?? data?._meta?.messageId;
    if (!messageId) continue;
    await mailSendQueue.add('mail', data, { jobId: messageId });
    await job.remove();
    moved++;
  }
  return { moved };
}

// CLI entrypoint (pnpm dlq:replay)
if (import.meta.url === `file://${process.argv[1]}`) {
  replayDlq()
    .then((r) => {
      console.log(JSON.stringify(r));
      process.exit(0);
    })
    .catch((e) => {
      console.error(e);
      process.exit(1);
    });
}
