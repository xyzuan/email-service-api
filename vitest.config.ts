import { defineConfig } from 'vitest/config';

// Unit tests: no external services. Fast, run on every change.
export default defineConfig({
  test: {
    include: ['tests/**/*.test.ts'],
    exclude: [
      'tests/mail/mailer.test.ts',
      'tests/queue/mail.queue.test.ts',
      'tests/worker/mail.worker.test.ts',
      'tests/admin/*.test.ts',
      'tests/app/app.test.ts',
    ],
    environment: 'node',
  },
});
