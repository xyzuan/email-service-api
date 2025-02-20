import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import Fastify from 'fastify';

// Route reads `getConfig().ingestionMode` LIVE in the handler, so we set env
// per test and read mode at request time — no module cache-busting needed.
const ENV_PREFIXES = ['INGESTION'];
function clearIngestionEnv() {
  delete process.env.INGESTION_MODE;
}

describe('mail.route', () => {
  let app: ReturnType<typeof Fastify>;

  beforeEach(async () => {
    clearIngestionEnv();
    app = Fastify();
  });
  afterEach(async () => {
    await app.close();
    clearIngestionEnv();
  });

  it('async mode returns 202 and enqueues', async () => {
    const enqueueMailJob = vi.fn(async (p: any) => ({ id: p.messageId }));
    process.env.INGESTION_MODE = 'async';
    const { default: mailRoute } = await import('../../src/routes/mail.route.js');
    app.decorate('enqueueMailJob', enqueueMailJob);
    app.register(mailRoute);
    const res = await app.inject({
      method: 'POST',
      url: '/api/mail/send',
      payload: { messageId: 'm1', to: 'a@x.test', subject: 's', body: 'b' },
    });
    expect(res.statusCode).toBe(202);
    expect(JSON.parse(res.body)).toEqual({ status: 'queued', jobId: 'm1' });
    expect(enqueueMailJob).toHaveBeenCalledOnce();
  });

  it('sync mode returns 200 on send success', async () => {
    const send = vi.fn(async () => {});
    process.env.INGESTION_MODE = 'sync';
    const { default: mailRoute } = await import('../../src/routes/mail.route.js');
    app.decorate('getDefaultMailer', () => ({ send }));
    app.register(mailRoute);
    const res = await app.inject({
      method: 'POST',
      url: '/api/mail/send',
      payload: { messageId: 'm2', to: 'a@x.test', subject: 's', body: 'b' },
    });
    expect(res.statusCode).toBe(200);
    expect(JSON.parse(res.body)).toEqual({ status: 'sent' });
  });

  it('sync mode returns 500 on TransientSmtpError', async () => {
    const { TransientSmtpError } = await import('../../src/mail/mailer.js');
    const send = vi.fn(async () => { throw new TransientSmtpError(); });
    process.env.INGESTION_MODE = 'sync';
    const { default: mailRoute } = await import('../../src/routes/mail.route.js');
    app.decorate('getDefaultMailer', () => ({ send }));
    app.register(mailRoute);
    const res = await app.inject({
      method: 'POST',
      url: '/api/mail/send',
      payload: { messageId: 'm3', to: 'a@x.test', subject: 's', body: 'b' },
    });
    expect(res.statusCode).toBe(500);
    expect(JSON.parse(res.body).status).toBe('error');
  });

  it('rejects missing required fields with 400', async () => {
    process.env.INGESTION_MODE = 'async';
    const { default: mailRoute } = await import('../../src/routes/mail.route.js');
    app.decorate('enqueueMailJob', vi.fn(async () => ({ id: 'x' })));
    app.register(mailRoute);
    const res = await app.inject({
      method: 'POST',
      url: '/api/mail/send',
      payload: { messageId: 'm4', to: 'a@x.test' }, // missing subject + body
    });
    expect(res.statusCode).toBe(400);
  });
});
