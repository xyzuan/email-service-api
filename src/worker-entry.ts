import { createMailWorker } from './worker/mail.worker.js';
import { closeQueues } from './queue/mail.queue.js';
import { closeDefaultMailer } from './mail/mailer.js';

/**
 * Standalone worker process. Runs BullMQ workers on mail-send without the
 * HTTP server, for scaling workers independently of the API.
 */
async function main() {
  const worker = createMailWorker();

  const graceful = async () => {
    try { await worker.close(); } catch { /* ignore */ }
    try { await closeDefaultMailer(); } catch { /* ignore */ }
    try { await closeQueues(); } catch { /* ignore */ }
    process.exit(0);
  };

  process.on('SIGTERM', graceful);
  process.on('SIGINT', graceful);

  // keep alive
  await new Promise(() => {});
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
