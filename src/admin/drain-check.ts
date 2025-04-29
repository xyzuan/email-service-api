import { mailSendQueue, mailDlqQueue } from '../queue/mail.queue.js';
import { replayDlq } from './replay-dlq.js';

async function depth(queue: {
  getWaitingCount(): Promise<number>;
  getActiveCount(): Promise<number>;
  getDelayedCount(): Promise<number>;
}): Promise<number> {
  const [w, a, d] = await Promise.all([
    queue.getWaitingCount(),
    queue.getActiveCount(),
    queue.getDelayedCount(),
  ]);
  return w + a + d;
}

export interface DrainResult {
  drainedMs: number;
  ok: boolean;
  mailSendDepth: number;
  dlqDepth: number;
}

/**
 * Drain both queues within `deadlineMs`. Loop: if the DLQ has jobs, replay
 * them to mail-send; poll mail-send depth (wait+active+delayed) until 0 or
 * the deadline; if both queues are empty, return ok. Replays re-run until the
 * DLQ is empty (a job can exhaust again after a replay, so this loop handles
 * jobs that exhaust mid-drain).
 */
export async function drainQueues(deadlineMs: number): Promise<DrainResult> {
  const start = Date.now();
  const deadline = start + deadlineMs;
  let lastMailSend = 0;
  let lastDlq = 0;

  while (Date.now() < deadline) {
    lastDlq = await depth(mailDlqQueue);
    if (lastDlq > 0) {
      await replayDlq();
    }
    // wait for mail-send to settle (depth 0) or deadline
    while (Date.now() < deadline) {
      lastMailSend = await depth(mailSendQueue);
      if (lastMailSend === 0) break;
      await new Promise((r) => setTimeout(r, 50));
    }
    lastDlq = await depth(mailDlqQueue);
    lastMailSend = await depth(mailSendQueue);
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
