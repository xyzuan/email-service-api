import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import Fastify from 'fastify';

describe('admin.route', () => {
  let app: ReturnType<typeof Fastify>;

  beforeAll(async () => {
    const { mailSendQueue, mailDlqQueue } = await import('../../src/queue/mail.queue.js');
    await mailSendQueue.obliterate({ force: true });
    await mailDlqQueue.obliterate({ force: true });
    const { default: adminRoute } = await import('../../src/routes/admin.route.js');
    app = Fastify();
    app.register(adminRoute);
    await app.ready();
  });

  afterAll(async () => {
    await app.close();
    const { closeQueues } = await import('../../src/queue/mail.queue.js');
    await closeQueues();
  });

  it('GET /api/admin/queue-stats returns counts for both queues', async () => {
    const res = await app.inject({ method: 'GET', url: '/api/admin/queue-stats' });
    expect(res.statusCode).toBe(200);
    const body = JSON.parse(res.body);
    expect(body).toHaveProperty('mailSend');
    expect(body).toHaveProperty('dlq');
    expect(body.mailSend).toHaveProperty('wait');
    expect(body.mailSend).toHaveProperty('active');
    expect(body.mailSend).toHaveProperty('delayed');
    expect(body.dlq).toHaveProperty('wait');
  });

  it('POST /api/admin/replay-dlq returns moved count', async () => {
    const res = await app.inject({ method: 'POST', url: '/api/admin/replay-dlq' });
    expect(res.statusCode).toBe(200);
    const body = JSON.parse(res.body);
    expect(body).toHaveProperty('moved');
    expect(typeof body.moved).toBe('number');
  });
});
