import { defineConfig } from 'vitest/config';

// Integration tests: need the docker-compose stack (Redis + Mailpit) up.
export default defineConfig({
  test: {
    include: [
      'tests/mail/*.test.ts',
      'tests/queue/*.test.ts',
      'tests/worker/*.test.ts',
      'tests/admin/*.test.ts',
      'tests/app/*.test.ts',
    ],
    environment: 'node',
    // Integration tests share one Redis instance; run files sequentially so a
    // worker in one file doesn't grab jobs enqueued by another file running
    // concurrently.
    fileParallelism: false,
    retry: 0,
    testTimeout: 60000,
    hookTimeout: 60000,
  },
});
