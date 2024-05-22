import { describe, it, expect, beforeAll, beforeEach, afterEach } from 'vitest';

// Brief's test used `k.startsWith([...])` which is invalid JS (startsWith takes
// a string). Ruling: use prefixes.some(p => k.startsWith(p)) so env is actually
// cleared between tests. (Ledgered in progress.md.)
const ENV_PREFIXES = [
  'PORT', 'REDIS', 'SMTP', 'MAILPIT', 'WORKER', 'RETRY',
  'INGESTION', 'RUN_WORKER', 'DLQ', 'MAX_QUEUE',
];

function clearEnv() {
  for (const k of Object.keys(process.env)) {
    if (ENV_PREFIXES.some((p) => k.startsWith(p))) delete process.env[k];
  }
}

// getConfig() reads env live on every call, so we import once (with valid env)
// and let each test mutate env then call getConfig(). The eager `config`
// singleton is created once at import with valid defaults — it must not throw
// at import, so import happens after clearEnv().
let getConfig: () => any;

describe('config', () => {
  beforeAll(async () => {
    clearEnv();
    const mod = await import('../../src/config/env.js');
    getConfig = mod.getConfig;
  });
  beforeEach(() => clearEnv());
  afterEach(() => clearEnv());

  it('uses defaults when env unset', () => {
    const c = getConfig();
    expect(c.port).toBe(3000);
    expect(c.smtpFailRate).toBe(0.2);
    expect(c.workerConcurrency).toBe(25);
    expect(c.retryMode).toBe('fixed');
    expect(c.retryAttempts).toBe(3);
    expect(c.retryDelayMs).toBe(200);
    expect(c.ingestionMode).toBe('async');
    expect(c.runWorkerInProcess).toBe(true);
    expect(c.maxQueueDepth).toBe(1000);
  });

  it('reads overrides from env', () => {
    process.env.SMTP_FAIL_RATE = '0.5';
    process.env.WORKER_CONCURRENCY = '10';
    process.env.RETRY_MODE = 'exponential';
    process.env.INGESTION_MODE = 'sync';
    process.env.RUN_WORKER_IN_PROCESS = 'false';
    const c = getConfig();
    expect(c.smtpFailRate).toBe(0.5);
    expect(c.workerConcurrency).toBe(10);
    expect(c.retryMode).toBe('exponential');
    expect(c.ingestionMode).toBe('sync');
    expect(c.runWorkerInProcess).toBe(false);
  });

  it('throws on invalid retryMode', () => {
    process.env.RETRY_MODE = 'banana';
    expect(() => getConfig()).toThrow(/retryMode/);
  });

  it('clamps smtpFailRate to [0,1]', () => {
    process.env.SMTP_FAIL_RATE = '5';
    const c = getConfig();
    expect(c.smtpFailRate).toBe(1);
  });
});
