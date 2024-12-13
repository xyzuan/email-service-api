import { describe, it, expect, afterEach, beforeEach, afterAll } from 'vitest';
import { TransientSmtpError } from '../../src/mail/mailer.js';

const POLL = (fn: () => Promise<boolean>, ms = 50, timeout = 8000) =>
  new Promise<void>((res, rej) => {
    const t0 = Date.now();
    const i = setInterval(async () => {
      try {
        if (await fn()) {
          clearInterval(i);
          res();
        }
      } catch {
        /* ignore */
      }
      if (Date.now() - t0 > timeout) {
        clearInterval(i);
        rej(new Error('poll timeout'));
      }
    }, ms);
  });

describe('mail.worker', () => {
  let current: { close: () => Promise<void> } | undefined;

  beforeEach(async () => {
    const { mailSendQueue, mailDlqQueue } = await import('../../src/queue/mail.queue.js');
    await mailSendQueue.obliterate({ force: true });
    await mailDlqQueue.obliterate({ force: true });
    current = undefined;
  });

  afterEach(async () => {
    const { closeWorker } = await import('../../src/worker/mail.worker.js');
    if (current) await closeWorker(current);
  });

  afterAll(async () => {
    const { closeQueues } = await import('../../src/queue/mail.queue.js');
    await closeQueues();
  });

  it('retries then succeeds within attempts (retriable failure not DLQd)', async () => {
    const { enqueueMailJob, mailSendQueue, mailDlqQueue } = await import('../../src/queue/mail.queue.js');
    const { createMailWorker } = await import('../../src/worker/mail.worker.js');
    let calls = 0;
    const mailer = {
      send: async () => {
        calls++;
        if (calls < 2) throw new TransientSmtpError();
      },
    };
    current = createMailWorker({ mailer });
    await enqueueMailJob({ messageId: 'retry-ok', to: 'a@x.test', subject: 's', body: 'b' });
    await POLL(async () => (await mailSendQueue.getJobCounts('completed')).completed >= 1);
    const dlqCounts = await mailDlqQueue.getJobCounts('wait', 'delayed', 'active');
    const dlqTotal = dlqCounts.wait + dlqCounts.delayed + dlqCounts.active;
    expect(dlqTotal).toBe(0);
  });

  it('exhausted job moved to DLQ and removed from mail-send (jobId freed for replay)', async () => {
    const { enqueueMailJob, mailSendQueue, mailDlqQueue } = await import('../../src/queue/mail.queue.js');
    const { createMailWorker } = await import('../../src/worker/mail.worker.js');
    const mailer = { send: async () => { throw new TransientSmtpError(); } };
    current = createMailWorker({ mailer });
    await enqueueMailJob({ messageId: 'exhaust-1', to: 'a@x.test', subject: 's', body: 'b' });
    await POLL(async () => (await mailDlqQueue.getJobCounts('wait', 'delayed', 'active')).wait >= 1);
    // BullMQ getJob returns undefined (not null) when the job is gone — the
    // removal worked; falsy covers both.
    expect(await mailSendQueue.getJob('exhaust-1')).toBeFalsy(); // jobId freed for replay
    const dlqJob = await mailDlqQueue.getJob('exhaust-1');
    expect(dlqJob).toBeTruthy();
    expect((dlqJob!.data as any)._meta.attemptsMade).toBeGreaterThan(0);
    expect((dlqJob!.data as any)._meta.messageId).toBe('exhaust-1');
  });
});
