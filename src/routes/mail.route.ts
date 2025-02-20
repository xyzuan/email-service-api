import type { FastifyPluginAsync } from 'fastify';
import { getConfig } from '../config/env.js';
import { TransientSmtpError, type MailPayload } from '../mail/mailer.js';

/**
 * Mail ingestion route. Behavior is set by INGESTION_MODE (read live):
 *  - 'async' (refactored): validate, enqueue to mail-send, return 202 immediately.
 *    No SMTP on the HTTP path, so p95 stays well under 50ms.
 *  - 'sync' (legacy baseline): call the mailer inline, return 200 on success
 *    or 500 on a TransientSmtpError. Kept for the refactor narrative.
 *
 * Dependencies (enqueueMailJob, getDefaultMailer) are read from the Fastify
 * instance decorations so app.ts wires the real ones and tests wire mocks —
 * this keeps the route module free of any Redis import (unit-testable).
 */

const bodySchema = {
  type: 'object',
  required: ['messageId', 'to', 'subject', 'body'],
  properties: {
    messageId: { type: 'string' },
    to: { type: 'string' },
    subject: { type: 'string' },
    body: { type: 'string' },
  },
} as const;

const mailRoute: FastifyPluginAsync = async (app) => {
  app.post('/api/mail/send', { schema: { body: bodySchema } }, async (request, reply) => {
    const body = request.body as MailPayload;

    if (getConfig().ingestionMode === 'sync') {
      try {
        await (app as any).getDefaultMailer().send(body);
        return reply.code(200).send({ status: 'sent' });
      } catch (err) {
        if (err instanceof TransientSmtpError) {
          return reply.code(500).send({ status: 'error', error: err.message });
        }
        throw err;
      }
    }

    // async
    await (app as any).enqueueMailJob(body);
    return reply.code(202).send({ status: 'queued', jobId: body.messageId });
  });
};

export default mailRoute;
