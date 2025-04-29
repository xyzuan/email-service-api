import { describe, it, expect, beforeEach, afterEach, afterAll } from 'vitest';
import { TransientSmtpError } from '../../src/mail/mailer.js';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

describe('drainQueues', () => {
  let worker: { close(): Promise<void> } | undefined;

  beforeEach(async () => {
    const { mailSendQueue, mailDlqQueue } = await import('../../src/queue/mail.queue.js');
    await mailSendQueue.obliterate({ force: true });
    await mailDlqQueue.obliterate({ force: true });
    worker = undefined;
  });

  afterEach(async () => {
    if (worker) await worker.close();
  });

  afterAll(async () => {
    const { closeQueues } = await import('../../src/queue/mail.queue.js');
    await closeQueues();
  });

  it('returns ok=true quickly when both queues empty', async () => {
    const { drainQueues } = await import('../../src/admin/drain-check.js');
    const r = await drainQueues(5000);
    expect(r.ok).toBe(true);
    expect(r.mailSendDepth).toBe(0);
    expect(r.dlqDepth).toBe(0);
    expect(r.drainedMs).toBeLessThan(2000);
  });

  it('handles a job that exhausts mid-drain then succeeds on replay', async () => {
    const { enqueueMailJob, mailSendQueue, mailDlqQueue } = await import('../../src/queue/mail.queue.js');
    const { createMailWorker } = await import('../../src/worker/mail.worker.js');
    // Mailer fails the first 2 global attempts (so the job exhausts with
    // attempts:3 -> 2 actual tries -> DLQ), then succeeds on the 3rd call,
    // i.e. on replay the job's first attempt succeeds.
    let calls = 0;
    const mailer = {
      send: async () => {
        calls++;
        if (calls < 3) throw new TransientSmtpError();
      },
    };
    worker = createMailWorker({ mailer, concurrency: 5 });
    await enqueueMailJob({ messageId: 'mid-drain-1', to: 'a@x.test', subject: 's', body: 'b' });

    const { drainQueues } = await import('../../src/admin/drain-check.js');
    const r = await drainQueues(10000);
    expect(r.ok).toBe(true);
    expect(r.mailSendDepth).toBe(0);
    expect(r.dlqDepth).toBe(0);
    // confirm the job actually delivered (completed, then removed by removeOnComplete)
    const sendCounts = await mailSendQueue.getJobCounts('wait', 'active', 'delayed', 'failed');
    expect(sendCounts.wait + sendCounts.active + sendCounts.delayed + sendCounts.failed).toBe(0);
  }, 30000);
});
