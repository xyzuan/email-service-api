import { describe, it, expect, afterEach, afterAll } from 'vitest';

describe('mail.queue', () => {
  // Queue instances are module-level singletons; closing them in afterEach
  // would break the next test (closed connection). Isolate by obliterating;
  // close once at the very end.
  afterEach(async () => {
    const { mailSendQueue, mailDlqQueue } = await import('../../src/queue/mail.queue.js');
    await mailSendQueue.obliterate({ force: true });
    await mailDlqQueue.obliterate({ force: true });
  });

  afterAll(async () => {
    const { closeQueues } = await import('../../src/queue/mail.queue.js');
    await closeQueues();
  });

  it('enqueues with jobId = messageId', async () => {
    const { enqueueMailJob, mailSendQueue } = await import('../../src/queue/mail.queue.js');
    const job = await enqueueMailJob({ messageId: 'msg-uniq-1', to: 'a@x.test', subject: 's', body: 'b' });
    expect(job?.id).toBe('msg-uniq-1');
    expect(await mailSendQueue.getJob('msg-uniq-1')).toBeTruthy();
  });

  it('dedups identical messageId (no duplicate job created)', async () => {
    const { enqueueMailJob, mailSendQueue } = await import('../../src/queue/mail.queue.js');
    // BullMQ's add with a duplicate jobId returns the EXISTING job (not null);
    // the dedup guarantee is that only ONE job exists. Assert by queue count.
    await enqueueMailJob({ messageId: 'msg-dup-1', to: 'a@x.test', subject: 's', body: 'b' });
    await enqueueMailJob({ messageId: 'msg-dup-1', to: 'a@x.test', subject: 's', body: 'b' });
    const counts = await mailSendQueue.getJobCounts('wait', 'active', 'delayed', 'completed', 'failed');
    const total = counts.wait + counts.active + counts.delayed + counts.completed + counts.failed;
    expect(total).toBe(1);
  });

  it('mail-dlq queue exists and is independently usable', async () => {
    const { mailDlqQueue } = await import('../../src/queue/mail.queue.js');
    await mailDlqQueue.add('dlq', { messageId: 'dlq-1', to: 'a@x.test', subject: 's', body: 'b' }, { jobId: 'dlq-1' });
    expect(await mailDlqQueue.getJob('dlq-1')).toBeTruthy();
  });
});
