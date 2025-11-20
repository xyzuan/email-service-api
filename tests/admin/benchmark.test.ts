import { describe, it, expect, beforeAll, afterAll } from 'vitest';

describe('runBenchmark', () => {
  afterAll(async () => {
    const { closeQueues } = await import('../../src/queue/mail.queue.js');
    await closeQueues();
  });

  it('resets state before the run (no stale jobs/messages)', async () => {
    const { mailSendQueue } = await import('../../src/queue/mail.queue.js');
    await mailSendQueue.obliterate({ force: true });
    await mailSendQueue.add('mail', { messageId: 'stale-1', to: 'a@x.test', subject: 's', body: 'b' }, { jobId: 'stale-1' });
    const { resetState } = await import('../../src/admin/benchmark.js');
    await resetState();
    const counts = await mailSendQueue.getJobCounts('wait', 'active', 'delayed', 'completed', 'failed');
    const total = counts.wait + counts.active + counts.delayed + counts.completed + counts.failed;
    expect(total).toBe(0);
    const { getMailpitCount } = await import('../../src/admin/mailpit-count.js');
    expect(await getMailpitCount()).toBe(0);
  });

  it('passes all four checks against the live stack at 200 rps / 20% fail', async () => {
    const { runBenchmark } = await import('../../src/admin/benchmark.js');
    const r = await runBenchmark({ rps: 200, durationSec: 30, failRate: 0.2, totalExpected: 6000 });
    // eslint-disable-next-line no-console
    console.log('BENCHMARK RESULT:', JSON.stringify(r.checks));
    expect(r.checks.p95).toBeLessThan(50);
    expect(r.checks.peakDepth).toBeLessThanOrEqual(1000);
    expect(r.checks.drainMs).toBeLessThanOrEqual(15000);
    // k6 constant-arrival-rate sends ~rate*duration (sometimes +1); 100%
    // delivery means delivered == k6Iterations, and the load was the intended
    // 200 rps * 30s = 6000 (allow k6's +1 scheduling artifact).
    expect(r.checks.k6Iterations).toBeGreaterThanOrEqual(6000);
    expect(r.checks.delivered).toBe(r.checks.k6Iterations);
    expect(r.checks.pass).toBe(true);
  }, 180000);
});
