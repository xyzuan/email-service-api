import { describe, it, expect, afterEach } from 'vitest';

describe('mailer', () => {
  let mailer: { send: (p: any) => Promise<void>; close: () => Promise<void> };

  afterEach(async () => {
    if (mailer) await mailer.close();
  });

  it('throws TransientSmtpError when failRate is 1', async () => {
    const { createMailer, TransientSmtpError } = await import('../../src/mail/mailer.js');
    mailer = createMailer({ failRate: 1 });
    await expect(
      mailer.send({ messageId: 'm1', to: 'a@x.test', subject: 's', body: 'b' }),
    ).rejects.toBeInstanceOf(TransientSmtpError);
  });

  it('never throws when failRate is 0 (delivers to Mailpit)', async () => {
    const { createMailer } = await import('../../src/mail/mailer.js');
    mailer = createMailer({ failRate: 0 });
    await expect(
      mailer.send({ messageId: 'm2', to: 'a@x.test', subject: 's', body: 'b' }),
    ).resolves.toBeUndefined();
  });
});
