import Fastify, { type FastifyInstance } from 'fastify';
import { config } from './config/env.js';
import { enqueueMailJob, closeQueues } from './queue/mail.queue.js';
import { getDefaultMailer, closeDefaultMailer } from './mail/mailer.js';
import { createMailWorker, type MailWorker } from './worker/mail.worker.js';
import mailRoute from './routes/mail.route.js';
import adminRoute from './routes/admin.route.js';

export interface AppHandle {
  app: FastifyInstance;
  worker?: MailWorker;
}

/**
 * Build and start the Fastify server. Wires real dependencies (enqueueMailJob,
 * getDefaultMailer) as Fastify decorations, registers the mail + admin routes,
 * optionally starts an in-process worker (RUN_WORKER_IN_PROCESS), and listens.
 * `port: 0` picks an ephemeral port (for tests). Resolves once listening.
 */
export async function buildApp(opts: { port?: number } = {}): Promise<AppHandle> {
  const app = Fastify({ logger: { level: 'info' } });

  app.decorate('enqueueMailJob', enqueueMailJob);
  app.decorate('getDefaultMailer', getDefaultMailer);

  app.get('/health', async (_req, reply) => reply.send({ status: 'ok' }));
  await app.register(mailRoute);
  await app.register(adminRoute);

  let worker: MailWorker | undefined;
  if (config.runWorkerInProcess) {
    worker = createMailWorker();
  }

  await app.listen({ port: opts.port ?? config.port, host: '0.0.0.0' });
  return { app, worker };
}

export async function shutdown(handle: AppHandle): Promise<void> {
  try { if (handle.worker) await handle.worker.close(); } catch { /* ignore */ }
  try { await handle.app.close(); } catch { /* ignore */ }
  try { await closeDefaultMailer(); } catch { /* ignore */ }
  try { await closeQueues(); } catch { /* ignore */ }
}

// Production entrypoint
if (import.meta.url === `file://${process.argv[1]}`) {
  buildApp()
    .then((handle) => {
      const graceful = async () => {
        await shutdown(handle);
        process.exit(0);
      };
      process.on('SIGTERM', graceful);
      process.on('SIGINT', graceful);
    })
    .catch((e) => {
      console.error(e);
      process.exit(1);
    });
}
