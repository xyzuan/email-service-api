import { defineConfig } from 'vitest/config';

// Integration tests: need the docker-compose stack (Redis + Mailpit) up.
export default defineConfig({
  test: {
    include: [
      'tests/mail/mailer.test.ts',
      'tests/queue/mail.queue.test.ts',
      'tests/worker/mail.worker.test.ts',
      'tests/admin/*.test.ts',
      'tests/app/app.test.ts',
    ],
    environment: 'node',
    retry: 0,
    testTimeout: 60000,
    hookTimeout: 60000,
  },
});
