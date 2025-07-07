import type { FastifyPluginAsync } from 'fastify';
import { mailSendQueue, mailDlqQueue } from '../queue/mail.queue.js';
import { replayDlq } from '../admin/replay-dlq.js';

const adminRoute: FastifyPluginAsync = async (app) => {
  app.get('/api/admin/queue-stats', async (_req, reply) => {
    const [mailSend, dlq] = await Promise.all([
      mailSendQueue.getJobCounts('wait', 'active', 'delayed', 'failed'),
      mailDlqQueue.getJobCounts('wait', 'active', 'delayed', 'failed'),
    ]);
    return reply.send({ mailSend, dlq });
  });

  app.post('/api/admin/replay-dlq', async (_req, reply) => {
    const r = await replayDlq();
    return reply.send(r);
  });
};

export default adminRoute;
