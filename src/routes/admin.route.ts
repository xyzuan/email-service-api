import type { FastifyPluginAsync } from 'fastify';
import { mailSendQueue, mailDlqQueue } from '../queue/mail.queue.js';
import { replayDlq } from '../admin/replay-dlq.js';

async function statsFor(queue: { getJobCounts: (...s: string[]) => Promise<Record<string, number>> }) {
  return queue.getJobCounts('wait', 'active', 'delayed', 'failed');
}

const adminRoute: FastifyPluginAsync = async (app) => {
  app.get('/api/admin/queue-stats', async (_req, reply) => {
    const [mailSend, dlq] = await Promise.all([statsFor(mailSendQueue), statsFor(mailDlqQueue)]);
    return reply.send({ mailSend, dlq });
  });

  app.post('/api/admin/replay-dlq', async (_req, reply) => {
    const r = await replayDlq();
    return reply.send(r);
  });
};

export default adminRoute;
