import nodemailer from 'nodemailer';
import { config } from '../config/env.js';

export interface MailPayload {
  messageId: string;
  to: string;
  subject: string;
  body: string;
}

export class TransientSmtpError extends Error {
  constructor() {
    super('421 Temporary SMTP failure');
    this.name = 'TransientSmtpError';
  }
}

export interface Mailer {
  send(payload: MailPayload): Promise<void>;
  close(): Promise<void>;
}

export interface CreateMailerOpts {
  smtpHost?: string;
  smtpPort?: number;
  failRate?: number;
  maxConnections?: number;
}

/**
 * Create a mailer pointing at Mailpit. On every send, an independent roll
 * against `failRate` decides whether to throw a TransientSmtpError BEFORE any
 * SMTP work, so retries see independent per-attempt failures (no modulo
 * pattern). When the roll passes, the message is delivered to Mailpit.
 */
export function createMailer(opts: CreateMailerOpts = {}): Mailer {
  const host = opts.smtpHost ?? config.smtpHost;
  const port = opts.smtpPort ?? config.smtpPort;
  const failRate = opts.failRate ?? config.smtpFailRate;
  const maxConnections = opts.maxConnections ?? Math.max(4, config.workerConcurrency);

  // Pooled SMTP transport (pool:true) — pipelines many concurrent SMTP
  // commands over `maxConnections` connections. Mailpit handles pooled
  // ~2.4x faster than no-pool (541 vs 227 msg/s locally), giving headroom for
  // the ~250/s needed (200/s arrival + 20% retries). Pool:true buffers
  // messages and resolves sendMail before delivery, so close() MUST drain
  // the pool (wait pendingCount()==0) before failing remaining queued
  // messages — see close() below.
  const transporter = nodemailer.createTransport({
    pool: true,
    host,
    port,
    secure: false,
    ignoreTLS: true,
    tls: { rejectUnauthorized: false },
    maxConnections,
    maxMessages: Infinity,
    connectionTimeout: 5000,
    greetingTimeout: 5000,
    socketTimeout: 10000,
  });

  return {
    async send(payload: MailPayload): Promise<void> {
      if (Math.random() < failRate) throw new TransientSmtpError();
      await transporter.sendMail({
        from: 'load-test@mail.local',
        to: payload.to,
        subject: payload.subject,
        text: payload.body,
        headers: { 'Message-ID': `<${payload.messageId}@mail.local>` },
      });
    },
    async close(): Promise<void> {
      // Drain the pool: wait for in-flight + queued messages to finish so no
      // buffered message is lost on close. Per nodemailer docs, isIdle() is
      // already true while a message is still being sent, so the correct
      // gate is pendingCount() === 0.
      const pool = transporter as any;
      const drainDeadline = Date.now() + 10000;
      while (typeof pool.pendingCount === 'function' && pool.pendingCount() > 0 && Date.now() < drainDeadline) {
        await new Promise((r) => setTimeout(r, 50));
      }
      transporter.close();
    },
  };
}

let defaultMailer: Mailer | undefined;
export function getDefaultMailer(): Mailer {
  if (!defaultMailer) defaultMailer = createMailer();
  return defaultMailer;
}
export async function closeDefaultMailer(): Promise<void> {
  if (defaultMailer) {
    await defaultMailer.close();
    defaultMailer = undefined;
  }
}
