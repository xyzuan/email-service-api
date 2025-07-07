import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';

// vi.resetModules() in beforeEach gives each test a FRESH module graph, so
// per-test env (RUN_WORKER_IN_PROCESS, SMTP_FAIL_RATE) is read by a fresh
// config singleton at buildApp time. (Cache-busting query strings did NOT
// bust the transitively-imported config module in vitest 2.1.)
const ENV_PREFIXES = ['RUN_WORKER', 'SMTP_FAIL_RATE', 'INGESTION', 'PORT'];
function clearEnv() {
  for (const k of Object.keys(process.env)) {
    if (ENV_PREFIXES.some((p) => k.startsWith(p))) delete process.env[k];
  }
}

describe('app', () => {
  let handle: { app: any; worker?: any } | undefined;
  let shutdown: (h: any) => Promise<void>;

  beforeEach(() => {
    clearEnv();
    vi.resetModules();
  });

  afterEach(async () => {
    if (handle && shutdown) await shutdown(handle);
    handle = undefined;
    clearEnv();
    vi.resetModules();
  });

  it('GET /health returns 200', async () => {
    process.env.RUN_WORKER_IN_PROCESS = 'false';
    const { buildApp, shutdown: sh } = await import('../../src/app.js');
    shutdown = sh;
    handle = await buildApp({ port: 0 });
    const res = await handle.app.inject({ method: 'GET', url: '/health' });
    expect(res.statusCode).toBe(200);
    expect(JSON.parse(res.body)).toEqual({ status: 'ok' });
  });

  it('end-to-end: enqueue -> in-proc worker -> delivered to Mailpit', async () => {
    process.env.RUN_WORKER_IN_PROCESS = 'true';
    process.env.SMTP_FAIL_RATE = '0';
    const { buildApp, shutdown: sh } = await import('../../src/app.js');
    shutdown = sh;
    handle = await buildApp({ port: 0 });
    const { clearMailpit, getMailpitCount } = await import('../../src/admin/mailpit-count.js');
    await clearMailpit();
    const res = await handle.app.inject({
      method: 'POST',
      url: '/api/mail/send',
      payload: { messageId: 'e2e-msg-1', to: 'a@x.test', subject: 's', body: 'b' },
    });
    expect(res.statusCode).toBe(202);
    const t0 = Date.now();
    let n = -1;
    while (Date.now() - t0 < 5000) {
      n = await getMailpitCount();
      if (n > 0) break;
      await new Promise((r) => setTimeout(r, 100));
    }
    expect(n).toBeGreaterThan(0);
  }, 15000);
});
