import { mailSendQueue, mailDlqQueue } from '../queue/mail.queue.js';
import { replayDlq } from './replay-dlq.js';

/**
 * "Pending" depth for the drain's done-check: wait + active + delayed + FAILED.
 * Including `failed` is critical: BullMQ moves an exhausted job to the `failed`
 * set, THEN fires the `failed` event where the worker adds it to the DLQ and
 * removes it. There is a window where the job has left `delayed` (so
 * wait+active+delayed == 0) but the DLQ add hasn't landed yet (so dlq == 0) —
 * a done-check on wait+active+delayed alone would return ok=true prematurely
 * and strand the job. The job sits in `failed` until the worker removes it
 * AFTER the DLQ add, so waiting for failed == 0 closes the window. `completed`
 * is excluded (removeOnComplete retains up to 5000, which would never drain).
 */
async function pending(queue: {
  getWaitingCount(): Promise<number>;
  getActiveCount(): Promise<number>;
  getDelayedCount(): Promise<number>;
  getFailedCount(): Promise<number>;
}): Promise<number> {
  const [w, a, d, f] = await Promise.all([
    queue.getWaitingCount(),
    queue.getActiveCount(),
    queue.getDelayedCount(),
    queue.getFailedCount(),
  ]);
  return w + a + d + f;
}

export interface DrainResult {
  drainedMs: number;
  ok: boolean;
  mailSendDepth: number;
  dlqDepth: number;
}

/**
 * Drain both queues within `deadlineMs`. Loop: if the DLQ has jobs, replay
 * them to mail-send; poll mail-send pending (wait+active+delayed+failed) until
 * 0 or the deadline; if both queues' pending is 0, return ok. Replays re-run
 * until the DLQ is empty (a job can exhaust again after a replay, so this loop
 * handles jobs that exhaust mid-drain). The +failed in the pending check
 * prevents a race where the drain returns ok while a worker's failed-handler
 * DLQ add is still in flight.
 */
export async function drainQueues(deadlineMs: number): Promise<DrainResult> {
  const start = Date.now();
  const deadline = start + deadlineMs;
  let lastMailSend = 0;
  let lastDlq = 0;

  while (Date.now() < deadline) {
    lastDlq = await pending(mailDlqQueue);
    if (lastDlq > 0) {
      await replayDlq();
    }
    // wait for mail-send to settle (pending 0, incl. failed) or deadline
    while (Date.now() < deadline) {
      lastMailSend = await pending(mailSendQueue);
      if (lastMailSend === 0) break;
      await new Promise((r) => setTimeout(r, 50));
    }
    // brief settle so any in-flight failed-handler DLQ add lands, then recheck
    await new Promise((r) => setTimeout(r, 100));
    lastDlq = await pending(mailDlqQueue);
    lastMailSend = await pending(mailSendQueue);
    if (lastDlq === 0 && lastMailSend === 0) {
      return { drainedMs: Date.now() - start, ok: true, mailSendDepth: 0, dlqDepth: 0 };
    }
  }
  return {
    drainedMs: Date.now() - start,
    ok: false,
    mailSendDepth: lastMailSend,
    dlqDepth: lastDlq,
  };
}

// CLI entrypoint (pnpm drain:check)
if (import.meta.url === `file://${process.argv[1]}`) {
  drainQueues(15000)
    .then((r) => {
      console.log(JSON.stringify(r));
      process.exit(r.ok ? 0 : 1);
    })
    .catch((e) => {
      console.error(e);
      process.exit(1);
    });
}
