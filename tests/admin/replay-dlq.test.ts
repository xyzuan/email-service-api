import { describe, it, expect, beforeEach, afterAll } from 'vitest';

describe('replayDlq', () => {
  beforeEach(async () => {
    const { mailSendQueue, mailDlqQueue } = await import('../../src/queue/mail.queue.js');
    await mailSendQueue.obliterate({ force: true });
    await mailDlqQueue.obliterate({ force: true });
  });

  afterAll(async () => {
    const { closeQueues } = await import('../../src/queue/mail.queue.js');
    await closeQueues();
  });

  it('moves DLQ jobs back to mail-send with original messageId, removes DLQ copy', async () => {
    const { mailDlqQueue, mailSendQueue } = await import('../../src/queue/mail.queue.js');
    const { replayDlq } = await import('../../src/admin/replay-dlq.js');
    await mailDlqQueue.add('dlq', { messageId: 'replay-1', to: 'a@x.test', subject: 's', body: 'b' }, { jobId: 'replay-1' });
    const r = await replayDlq();
    expect(r.moved).toBe(1);
    expect(await mailDlqQueue.getJob('replay-1')).toBeFalsy(); // removed
    expect(await mailSendQueue.getJob('replay-1')).toBeTruthy(); // re-added with same jobId
  });

  it('moves zero jobs when DLQ is empty', async () => {
    const { replayDlq } = await import('../../src/admin/replay-dlq.js');
    const r = await replayDlq();
    expect(r.moved).toBe(0);
  });
});
