# BullMQ Mail Service Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a TypeScript BullMQ mail-queue service (Fastify producer + BullMQ worker, two queues, DLQ replay) that passes the 30s/200 req/s/20%-failure benchmark: p95 ingestion <50ms (202), peak queue depth ≤1000, drain ≤15s, 100% delivery (6000 in Mailpit).

**Architecture:** Fastify HTTP producer enqueues to `mail-send` (BullMQ, Redis) with `jobId=messageId` for dedup; returns 202 without touching SMTP. A BullMQ worker (standalone entry, or in-process when `RUN_WORKER_IN_PROCESS=true`) calls nodemailer against Mailpit with a per-attempt 20% transient failure roll; retries with backoff; on exhaustion, copies the job to `mail-dlq` and removes the original (freeing the jobId so replay can re-add). A drain loop replays the DLQ and drains `mail-send` until both are empty (≤15s); a Mailpit API count asserts 6000 delivered. A `INGESTION_MODE=sync` toggle keeps the legacy blocking baseline for the refactor narrative.

**Tech Stack:** Node 24, TypeScript (ESM), Fastify, BullMQ + ioredis, nodemailer, Vitest, pnpm, Docker Compose (Redis 7 + Mailpit), k6 v2.4.0 (native).

**Spec:** `docs/superpowers/specs/2026-11-27-bullmq-mail-service-design.md`

## Global Constraints

- Node 24 + TypeScript ESM; `"type": "module"`, target ES2022, module NodeNext.
- pnpm as package manager. Vitest for tests.
- BullMQ queue names: `mail-send` (primary), `mail-dlq` (dead-letter).
- `mail-send` `defaultJobOptions`: `attempts: RETRY_ATTEMPTS`, `backoff: { type: RETRY_MODE, delay: RETRY_DELAY_MS }`, `removeOnComplete: { count: 5000 }`, `removeOnFail: { count: 1000 }`.
- `enqueueMailJob` adds with `jobId: payload.messageId`. Worker's `failed` handler, on exhaustion, `await`s a DLQ copy then `await job.remove()`s the original (critical: BullMQ dedup blocks re-adding an existing jobId, so the exhausted job must be removed before replay).
- Per-attempt failure: `Math.random() < config.smtpFailRate` throws `TransientSmtpError` before any SMTP work.
- Queue depth = wait+active+delayed. `getWaitingCount()` excludes delayed, so always sum `getWaitingCount()+getActiveCount()+getDelayedCount()`.
- Env defaults (from spec): PORT=3000, REDIS_HOST=127.0.0.1, REDIS_PORT=6379, SMTP_HOST=127.0.0.1, SMTP_PORT=1025, MAILPIT_API_URL=http://127.0.0.1:8025, SMTP_FAIL_RATE=0.2, WORKER_CONCURRENCY=25, RETRY_MODE=fixed, RETRY_ATTEMPTS=3, RETRY_DELAY_MS=200, INGESTION_MODE=async, RUN_WORKER_IN_PROCESS=true, DLQ_REPLAY_BATCH_SIZE=1000, MAX_QUEUE_DEPTH=1000, MAILPIT_API_URL as above.
- Tests needing Redis/Mailpit use the docker-compose stack (`pnpm docker:up`). Integration tests are gated so `pnpm test` (no stack) still passes via Vitest projects.

## Review Focus

1. **Exhaustion detection off-by-one** — the spec's load-bearing ~48 DLQ jobs. `worker.on('failed')` fires for *every* failure; only exhausted jobs go to DLQ. If the check is wrong, either retriable jobs get DLQ'd (premature, causing double delivery after replay) or exhausted jobs are missed (lost messages). → Task 4 `test_retriable_failure_not_prematurely_dlqd` and `test_exhausted_job_moved_to_dlq` pin it.
2. **Replay races with in-flight retries** — a job mid-retry (in `delayed`) isn't in the DLQ yet; replay must not strand it. The drain loop must re-run until DLQ empty AND `mail-send` drained. → Task 6 `test_drain_loop_handles_job_that_exhausts_mid_drain`.
3. **Stale state between runs** — leftover Redis jobs or Mailpit messages break the 6000 math. → Task 9 orchestrator obliterates queues + `DELETE /api/v1/messages` before the run; `test_orchestrator_resets_state_before_run`.
4. **Duplicate messageId from k6** — jobId dedup silently drops a second add; if k6 reuses IDs, Mailpit count <6000. → Task 8 k6 uses `msg-${__VU}-${__ITER}`; verified by the 6000 count in Task 9.
5. **Mailpit SMTP backpressure** — >200 attempts/s can queue in nodemailer, stall workers, grow depth past 1000. → Task 9 observes peak depth; mitigated by nodemailer `pool:true` with `maxConnections` (Task 2) and `WORKER_CONCURRENCY` tuning (Global Constraints). The acceptance run is the test.

---

## File Structure

| File | Responsibility |
|---|---|
| `package.json` | deps, scripts, ESM |
| `tsconfig.json` | TS ESM config |
| `vitest.config.ts` | Vitest projects: `unit` (no stack) + `integration` (Redis/Mailpit) |
| `vitest.integration.config.ts` | integration project settings, retry/slow thresholds |
| `.env.example` | all env vars documented |
| `docker-compose.yml` | redis:7, axllent/mailpit, redis/redisinsight (optional) |
| `src/config/env.ts` | typed `config` from env with defaults + validation |
| `src/config/redis.ts` | shared ioredis connection options |
| `src/mail/mailer.ts` | nodemailer Mailpit transport (pooled) + per-attempt failure roll |
| `src/queue/mail.queue.ts` | `mailSendQueue`, `mailDlqQueue`, `enqueueMailJob` |
| `src/worker/mail.worker.ts` | `createMailWorker` (processor + failed→DLQ+remove) |
| `src/routes/mail.route.ts` | `POST /api/mail/send` (sync|async), exported plugin |
| `src/routes/admin.route.ts` | `/api/admin/queue-stats`, `/api/admin/replay-dlq` |
| `src/admin/replay-dlq.ts` | `replayDlq()` → mail-send, removes DLQ jobs |
| `src/admin/drain-check.ts` | `drainQueues(deadlineMs)` → {drainedMs, ok} |
| `src/admin/peak-monitor.ts` | samples depth, asserts max ≤ MAX_QUEUE_DEPTH, writes result file |
| `src/admin/mailpit-count.ts` | `getMailpitCount()`, `clearMailpit()` |
| `src/app.ts` | Fastify server + routes + optional in-proc worker |
| `src/worker-entry.ts` | standalone worker process |
| `k6/loadtest.js` | 30s @ 200 rps, thresholds, unique messageIds |
| `scripts/run-benchmark.sh` | orchestrator: reset → start → k6 → drain loop → count → assert |

---

## Task 1: Project scaffold, docker-compose, and typed config

**Files:**
- Create: `package.json`, `tsconfig.json`, `vitest.config.ts`, `vitest.integration.config.ts`, `.env.example`, `docker-compose.yml`, `src/config/env.ts`, `src/config/redis.ts`, `tests/config/env.test.ts`, `.gitignore`

**Interfaces:**
- Produces: `config` object (`src/config/env.ts`) with typed fields: `port`, `redisHost`, `redisPort`, `smtpHost`, `smtpPort`, `mailpitApiUrl`, `smtpFailRate` (number 0..1), `workerConcurrency` (number), `retryMode` ('fixed'|'exponential'), `retryAttempts` (number), `retryDelayMs` (number), `ingestionMode` ('sync'|'async'), `runWorkerInProcess` (boolean), `dlqReplayBatchSize` (number), `maxQueueDepth` (number).
- Produces: `redisConnection` (`src/config/redis.ts`): `{ host: string, port: number, maxRetriesPerRequest: null }`.

- [ ] **Step 1: Write the failing test**

```typescript
// tests/config/env.test.ts
import { describe, it, expect, beforeEach, afterEach } from 'vitest';

describe('config', () => {
  beforeEach(() => { for (const k of Object.keys(process.env)) if (k.startsWith(['PORT','REDIS','SMTP','MAILPIT','WORKER','RETRY','INGESTION','RUN_WORKER','DLQ','MAX_QUEUE'])) delete process.env[k]; });
  afterEach(() => { for (const k of Object.keys(process.env)) if (k.startsWith(['PORT','REDIS','SMTP','MAILPIT','WORKER','RETRY','INGESTION','RUN_WORKER','DLQ','MAX_QUEUE'])) delete process.env[k]; });

  it('uses defaults when env unset', async () => {
    const { getConfig } = await import('../../src/config/env.js');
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

  it('reads overrides from env', async () => {
    process.env.SMTP_FAIL_RATE = '0.5';
    process.env.WORKER_CONCURRENCY = '10';
    process.env.RETRY_MODE = 'exponential';
    process.env.INGESTION_MODE = 'sync';
    process.env.RUN_WORKER_IN_PROCESS = 'false';
    const { getConfig } = await import('../../src/config/env.js?b=' + Date.now());
    const c = getConfig();
    expect(c.smtpFailRate).toBe(0.5);
    expect(c.workerConcurrency).toBe(10);
    expect(c.retryMode).toBe('exponential');
    expect(c.ingestionMode).toBe('sync');
    expect(c.runWorkerInProcess).toBe(false);
  });

  it('throws on invalid retryMode', async () => {
    process.env.RETRY_MODE = 'banana';
    const { getConfig } = await import('../../src/config/env.js?c=' + Date.now());
    expect(() => getConfig()).toThrow(/retryMode/);
  });
});
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pnpm test tests/config/env.test.ts`
Expected: FAIL (module not found).

- [ ] **Step 3: Create `package.json`, `tsconfig.json`, vitest configs, `.env.example`, `.gitignore`, `docker-compose.yml`, and implement `src/config/env.ts` + `src/config/redis.ts`**

`package.json`: `"type":"module"`, scripts: `build:"tsc"`, `test:"vitest run --project unit"`, `test:integration:"vitest run --project integration"`, `docker:up:"docker compose up -d"`, `docker:down:"docker compose down -v"`, `start:"node dist/app.js"`, `worker:"node dist/worker-entry.js"`, `dlq:replay`, `drain:check`, `peak:monitor`, `mailpit:count`, `benchmark:"bash scripts/run-benchmark.sh"`. Deps: `fastify`, `bullmq`, `ioredis`, `nodemailer`, `dotenv`. DevDeps: `typescript`, `vitest`, `@types/node`, `@types/nodemailer`. `env.ts`: read each var with default via a `num()`, `str()`, `bool()` helper; `retryMode` validated against `'fixed'|'exponential'`; `ingestionMode` against `'sync'|'async'`; `smtpFailRate` clamped to [0,1]; export singleton `config` and `getConfig()`. `redis.ts`: export `redisConnection` from `config.redisHost/redisPort` with `maxRetriesPerRequest: null` (BullMQ requirement). `docker-compose.yml`: services `redis` (image `redis:7`, port 6379), `mailpit` (image `axllent/mailpit:latest`, ports 1025, 8025), optional `redisinsight` (image `redis/redisinsight:2.68`, port 5540).

- [ ] **Step 4: Run test to verify it passes**

Run: `pnpm test tests/config/env.test.ts`
Expected: PASS.

- [ ] **Step 5: Verify stack comes up**

Run: `pnpm docker:up && sleep 2 && docker compose ps`
Expected: `redis` and `mailpit` running, ports 6379/1025/8025 bound.
Then `pnpm docker:down`.

- [ ] **Step 6: Commit**

```bash
git init -q 2>/dev/null; git add -A
git commit -m "feat: project scaffold, docker-compose, typed config"
```

---

## Task 2: Mailer with per-attempt failure injection

**Files:**
- Create: `src/mail/mailer.ts`, `tests/mail/mailer.test.ts`

**Interfaces:**
- Consumes: `config` from `src/config/env.ts`.
- Produces:
  - `class TransientSmtpError extends Error` (name `'TransientSmtpError'`, message `'421 Temporary SMTP failure'`).
  - `createMailer(opts?: { smtpHost?: string; smtpPort?: string; failRate?: number }): { send(payload: MailPayload): Promise<void>; close(): Promise<void> }` — singleton-friendly factory; default reads `config`.
  - `interface MailPayload { messageId: string; to: string; subject: string; body: string }`.

- [ ] **Step 1: Write the failing test**

```typescript
// tests/mail/mailer.test.ts
import { describe, it, expect } from 'vitest';

describe('mailer', () => {
  it('throws TransientSmtpError when failRate is 1', async () => {
    const { createMailer, TransientSmtpError } = await import('../../src/mail/mailer.js');
    const mailer = createMailer({ failRate: 1 });
    await expect(mailer.send({ messageId:'m1', to:'a@x.test', subject:'s', body:'b' }))
      .rejects.toBeInstanceOf(TransientSmtpError);
    await mailer.close();
  });

  it('never throws when failRate is 0', async () => {
    const { createMailer } = await import('../../src/mail/mailer.js');
    const mailer = createMailer({ failRate: 0 });
    await expect(mailer.send({ messageId:'m2', to:'a@x.test', subject:'s', body:'b' })).resolves.toBeUndefined();
    await mailer.close();
  });
});
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pnpm test tests/mail/mailer.test.ts`
Expected: FAIL (module not found). This test needs Mailpit running.

- [ ] **Step 3: Implement `src/mail/mailer.ts`**

`createTransport({ pool: true, host, port: Number(smtpPort), maxConnections: Math.max(4, concurrency), secure:false, ignoreTLS:true, tls:{rejectUnauthorized:false} })`. `send()`: `if (Math.random() < failRate) throw new TransientSmtpError()` before any socket work; else `await transporter.sendMail({ from:'load-test@mail.local', to, subject, text: body, headers:{ 'Message-ID': \`<${messageId}@mail.local>\` } })`. `close()`: `await transporter.close()`. Keep one shared default instance via `getDefaultMailer()`.

- [ ] **Step 4: Run test to verify it passes**

Run: `pnpm docker:up && sleep 2 && pnpm test tests/mail/mailer.test.ts && pnpm docker:down`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/mail/mailer.ts tests/mail/mailer.test.ts
git commit -m "feat: mailer with per-attempt transient failure injection"
```

---

## Task 3: Queue topology and enqueue helper

**Files:**
- Create: `src/queue/mail.queue.ts`, `tests/queue/mail.queue.test.ts`

**Interfaces:**
- Consumes: `config`, `redisConnection`.
- Produces:
  - `QUEUE_MAIL_SEND = 'mail-send'`, `QUEUE_MAIL_DLQ = 'mail-dlq'`.
  - `mailSendQueue: Queue` (defaultJobOptions from Global Constraints).
  - `mailDlqQueue: Queue` (removeOnComplete/removeOnFail count 5000, no attempts).
  - `enqueueMailJob(payload: MailPayload): Promise<Job>` — adds to `mail-send` with `{ jobId: payload.messageId }`.
  - `closeQueues(): Promise<void>`.

- [ ] **Step 1: Write the failing test**

```typescript
// tests/queue/mail.queue.test.ts
import { describe, it, expect, afterEach } from 'vitest';

describe('mail.queue', () => {
  afterEach(async () => { const { closeQueues } = await import('../../src/queue/mail.queue.js'); await closeQueues(); });

  it('enqueues with jobId = messageId', async () => {
    const { enqueueMailJob, mailSendQueue } = await import('../../src/queue/mail.queue.js');
    await mailSendQueue.obliterate({ force: true });
    const job = await enqueueMailJob({ messageId:'msg-uniq-1', to:'a@x.test', subject:'s', body:'b' });
    expect(job.id).toBe('msg-uniq-1');
    expect(await mailSendQueue.getJob('msg-uniq-1')).toBeTruthy();
  });

  it('dedups identical messageId (second add is a no-op)', async () => {
    const { enqueueMailJob, mailSendQueue } = await import('../../src/queue/mail.queue.js');
    await mailSendQueue.obliterate({ force: true });
    await enqueueMailJob({ messageId:'msg-dup-1', to:'a@x.test', subject:'s', body:'b' });
    const second = await enqueueMailJob({ messageId:'msg-dup-1', to:'a@x.test', subject:'s', body:'b' });
    expect(second).toBeNull();
  });
});
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pnpm test tests/queue/mail.queue.test.ts`
Expected: FAIL (module not found). Needs Redis.

- [ ] **Step 3: Implement `src/queue/mail.queue.ts`**

Create the two `Queue` instances with `connection: redisConnection` and the defaultJobOptions from Global Constraints. `enqueueMailJob` calls `mailSendQueue.add('mail', payload, { jobId: payload.messageId })` (returns `Job | null`).

- [ ] **Step 4: Run test to verify it passes**

Run: `pnpm docker:up && sleep 2 && pnpm test tests/queue/mail.queue.test.ts && pnpm docker:down`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/queue/mail.queue.ts tests/queue/mail.queue.test.ts
git commit -m "feat: mail-send + mail-dlq queues with dedup enqueue"
```

---

## Task 4: Worker — retry/backoff and DLQ-on-exhaustion (critical)

**Files:**
- Create: `src/worker/mail.worker.ts`, `tests/worker/mail.worker.test.ts`

**Interfaces:**
- Consumes: `config`, `redisConnection`, `mailSendQueue`, `mailDlqQueue`, `getDefaultMailer()`.
- Produces:
  - `createMailWorker(): Worker` — `new Worker('mail-send', processor, { concurrency, connection })`; attaches `failed` handler that, when the job is exhausted, `await mailDlqQueue.add('dlq', { ...job.data, _meta:{ messageId: job.data.messageId, attemptsMade: job.attemptsMade, lastError: job.failedReason } }, { jobId: job.id })` then `await job.remove()`. Non-exhausted failures are left for BullMQ backoff.
  - `closeWorker(worker): Promise<void>`.

- [ ] **Step 1: Write the failing test**

```typescript
// tests/worker/mail.worker.test.ts
import { describe, it, expect, afterEach, beforeEach } from 'vitest';

const POLL = (fn, ms=50, timeout=5000) => new Promise((res,rej) => { const t0=Date.now(); const i=setInterval(async()=>{ try{ if(await fn()){clearInterval(i);res(true);} }catch{} if(Date.now()-t0>timeout){clearInterval(i);rej(new Error('timeout'));} },ms); });

describe('mail.worker', () => {
  beforeEach(async () => { const { mailSendQueue, mailDlqQueue } = await import('../../src/queue/mail.queue.js'); await mailSendQueue.obliterate({force:true}); await mailDlqQueue.obliterate({force:true}); });
  afterEach(async () => { const { closeQueues } = await import('../../src/queue/mail.queue.js'); const { closeWorker } = await import('../../src/worker/mail.worker.js'); await closeWorker(current); await closeQueues(); });

  let current;
  it('retries then succeeds within attempts (retriable failure not DLQd)', async () => {
    const { enqueueMailJob, mailSendQueue, mailDlqQueue } = await import('../../src/queue/mail.queue.js');
    const { createMailWorker } = await import('../../src/worker/mail.worker.js');
    const { createMailer } = await import('../../src/mail/mailer.js');
    let calls = 0;
    const mailer = { send: async () => { calls++; if (calls < 2) throw new (require('../../src/mail/mailer.js').TransientSmtpError)(); } };
    current = createMailWorker({ mailer });
    await enqueueMailJob({ messageId:'retry-ok', to:'a@x.test', subject:'s', body:'b' });
    await POLL(async () => (await mailSendQueue.getJobCounts('completed')).completed >= 1);
    expect((await mailDlqQueue.getJobCounts('wait','delayed','active')).wait).toBe(0);
  });

  it('exhausted job moved to DLQ and removed from mail-send failed', async () => {
    const { enqueueMailJob, mailSendQueue, mailDlqQueue } = await import('../../src/queue/mail.queue.js');
    const { createMailWorker } = await import('../../src/worker/mail.worker.js');
    const { TransientSmtpError } = await import('../../src/mail/mailer.js');
    const mailer = { send: async () => { throw new TransientSmtpError(); } };
    current = createMailWorker({ mailer });
    await enqueueMailJob({ messageId:'exhaust-1', to:'a@x.test', subject:'s', body:'b' });
    await POLL(async () => (await mailDlqQueue.getJobCounts('wait','delayed','active')).wait >= 1);
    expect(await mailSendQueue.getJob('exhaust-1')).toBeNull();      // jobId freed for replay
    const dlqJob = await mailDlqQueue.getJob('exhaust-1');
    expect(dlqJob).toBeTruthy();
    expect(dlqJob.data._meta.attemptsMade).toBeGreaterThan(0);
  });
});
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pnpm test tests/worker/mail.worker.test.ts`
Expected: FAIL (module not found). Needs Redis.

- [ ] **Step 3: Implement `src/worker/mail.worker.ts`**

`createMailWorker({ mailer } = {})`: `new Worker('mail-send', async job => { await (mailer ?? getDefaultMailer()).send(job.data); }, { concurrency: config.workerConcurrency, connection: redisConnection })`. `worker.on('failed', async (job, err) => { if (!job) return; if (isExhausted(job)) { await mailDlqQueue.add('dlq', { ...job.data, _meta:{ messageId: job.data.messageId, attemptsMade: job.attemptsMade, lastError: job.failedReason ?? err?.message } }, { jobId: job.id }); await job.remove(); } })`. `isExhausted(job)`: `job.attemptsMade >= (job.opts?.attempts ?? config.retryAttempts)`. **If `test_retriable_failure_not_prematurely_dlqd` fails (job DLQd too early), the BullMQ version increments attemptsMade at a different boundary — switch the check to `job.attemptsMade + 1 >= attempts`; the two tests together pin the correct form.** `closeWorker`: `await worker.close()`.

- [ ] **Step 4: Run test to verify it passes**

Run: `pnpm docker:up && sleep 2 && pnpm test tests/worker/mail.worker.test.ts && pnpm docker:down`
Expected: PASS — both retriable-not-DLQd and exhausted→DLQ+removed.

- [ ] **Step 5: Commit**

```bash
git add src/worker/mail.worker.ts tests/worker/mail.worker.test.ts
git commit -m "feat: worker with retry/backoff and DLQ-on-exhaustion"
```

---

## Task 5: HTTP ingestion route (sync + async)

**Files:**
- Create: `src/routes/mail.route.ts`, `tests/routes/mail.route.test.ts`

**Interfaces:**
- Consumes: `config`, `enqueueMailJob`, `getDefaultMailer`.
- Produces: `mailRoute` Fastify plugin (default export) registering `POST /api/mail/send` with JSON schema `{ type:'object', required:['messageId','to','subject','body'], properties:{ messageId:{type:'string'}, to:{type:'string'}, subject:{type:'string'}, body:{type:'string'} } }`.
  - `async` mode: `await enqueueMailJob(body)`, `reply.code(202).send({ status:'queued', jobId: body.messageId })`.
  - `sync` mode: `await getDefaultMailer().send(body)`, `reply.code(200).send({ status:'sent' })`; on `TransientSmtpError` `reply.code(500).send({ status:'error', error: err.message })`.

- [ ] **Step 1: Write the failing test**

```typescript
// tests/routes/mail.route.test.ts
import { describe, it, expect, vi, beforeEach } from 'vitest';
import Fastify from 'fastify';

describe('mail.route', () => {
  let app;
  beforeEach(async () => { app = Fastify(); });

  it('async mode returns 202 and enqueues', async () => {
    const enqueueMailJob = vi.fn(async (p) => ({ id: p.messageId }));
    process.env.INGESTION_MODE = 'async';
    const { default: mailRoute } = await import('../../src/routes/mail.route.js?async1');
    app.decorate('enqueueMailJob', enqueueMailJob);
    app.register(mailRoute);
    const res = await app.inject({ method:'POST', url:'/api/mail/send', payload:{ messageId:'m1', to:'a@x.test', subject:'s', body:'b' } });
    expect(res.statusCode).toBe(202);
    expect(JSON.parse(res.body)).toEqual({ status:'queued', jobId:'m1' });
    expect(enqueueMailJob).toHaveBeenCalledOnce();
  });

  it('sync mode returns 200 on send success', async () => {
    const send = vi.fn(async () => {});
    process.env.INGESTION_MODE = 'sync';
    const { default: mailRoute } = await import('../../src/routes/mail.route.js?sync1');
    app.decorate('getDefaultMailer', () => ({ send }));
    app.register(mailRoute);
    const res = await app.inject({ method:'POST', url:'/api/mail/send', payload:{ messageId:'m2', to:'a@x.test', subject:'s', body:'b' } });
    expect(res.statusCode).toBe(200);
    expect(JSON.parse(res.body)).toEqual({ status:'sent' });
  });

  it('sync mode returns 500 on TransientSmtpError', async () => {
    const { TransientSmtpError } = await import('../../src/mail/mailer.js');
    const send = vi.fn(async () => { throw new TransientSmtpError(); });
    process.env.INGESTION_MODE = 'sync';
    const { default: mailRoute } = await import('../../src/routes/mail.route.js?sync2');
    app.decorate('getDefaultMailer', () => ({ send }));
    app.register(mailRoute);
    const res = await app.inject({ method:'POST', url:'/api/mail/send', payload:{ messageId:'m3', to:'a@x.test', subject:'s', body:'b' } });
    expect(res.statusCode).toBe(500);
  });
});
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pnpm test tests/routes/mail.route.test.ts`
Expected: FAIL (module not found).

- [ ] **Step 3: Implement `src/routes/mail.route.ts`**

Default-export a Fastify plugin `async (app) => app.post('/api/mail/send', { schema: {...} }, handler)`. The handler reads `config.ingestionMode`; in async mode calls `app.enqueueMailJob` (decorated by `app.ts`) — but for unit-testability, resolve the dependency via a module-level setter or read from `app` decorations. Pick: export `async function buildMailRoute(deps)` returning the plugin, and the default export wires real deps (`enqueueMailJob`, `getDefaultMailer`); tests register a plugin built with mock deps.

- [ ] **Step 4: Run test to verify it passes**

Run: `pnpm test tests/routes/mail.route.test.ts`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add src/routes/mail.route.ts tests/routes/mail.route.test.ts
git commit -m "feat: POST /api/mail/send (sync and async modes)"
```

---

## Task 6: DLQ replay, drain check, peak monitor, Mailpit count

**Files:**
- Create: `src/admin/replay-dlq.ts`, `src/admin/drain-check.ts`, `src/admin/peak-monitor.ts`, `src/admin/mailpit-count.ts`, `src/routes/admin.route.ts`, `tests/admin/replay-dlq.test.ts`, `tests/admin/drain-check.test.ts`, `tests/admin/peak-monitor.test.ts`, `tests/admin/mailpit-count.test.ts`

**Interfaces:**
- Consumes: `config`, `mailSendQueue`, `mailDlqQueue`, `redisConnection`.
- Produces:
  - `replayDlq(): Promise<{ moved: number }>` — gets DLQ jobs in wait/delayed/active (capped at `dlqReplayBatchSize`), re-adds each to `mail-send` with `jobId = originalMessageId` (from `job.data.messageId`), then `await job.remove()`.
  - `drainQueues(deadlineMs): Promise<{ drainedMs: number; ok: boolean; mailSendDepth: number; dlqDepth: number }>` — loops: if DLQ has jobs, `await replayDlq()`; poll `mailSend` depth (wait+active+delayed) until 0 or deadline; if DLQ empty and mailSend empty → ok; repeat until deadline. `ok=false` if depth>0 at deadline.
  - `runPeakMonitor({ statsUrl, outPath, intervalMs?, maxDepth? }): Promise<void>` — polls `/api/admin/queue-stats`, tracks max depth, on SIGINT writes `{ max, ok: max <= maxDepth }` to `outPath`, `process.exit(ok?0:1)`.
  - `getMailpitCount(): Promise<number>` — `GET ${mailpitApiUrl}/api/v1/messages` → `.total`.
  - `clearMailpit(): Promise<void>` — `DELETE ${mailpitApiUrl}/api/v1/messages`.
  - `adminRoute` plugin: `GET /api/admin/queue-stats` → `{ mailSend:{wait,active,delayed,failed}, dlq:{wait,active,delayed,failed} }`; `POST /api/admin/replay-dlq` → `replayDlq()`.

- [ ] **Step 1: Write the failing tests**

```typescript
// tests/admin/replay-dlq.test.ts
import { describe, it, expect, beforeEach, afterEach } from 'vitest';
const POLL = (fn,ms=50,t=5000)=>new Promise((res,rej)=>{const t0=Date.now();const i=setInterval(async()=>{try{if(await fn()){clearInterval(i);res(true);}}catch{}if(Date.now()-t0>t){clearInterval(i);rej(new Error('timeout'));}},ms);});

describe('replayDlq', () => {
  beforeEach(async()=>{const{mailSendQueue,mailDlqQueue}=await import('../../src/queue/mail.queue.js');await mailSendQueue.obliterate({force:true});await mailDlqQueue.obliterate({force:true});});
  afterEach(async()=>{const{closeQueues}=await import('../../src/queue/mail.queue.js');await closeQueues();});

  it('moves DLQ jobs back to mail-send with original messageId, removes DLQ copy', async () => {
    const { mailDlqQueue, mailSendQueue } = await import('../../src/queue/mail.queue.js');
    const { replayDlq } = await import('../../src/admin/replay-dlq.js');
    await mailDlqQueue.add('dlq', { messageId:'replay-1', to:'a@x.test', subject:'s', body:'b' }, { jobId:'replay-1' });
    const r = await replayDlq();
    expect(r.moved).toBe(1);
    expect(await mailDlqQueue.getJob('replay-1')).toBeNull();
    expect(await mailSendQueue.getJob('replay-1')).toBeTruthy();
  });
});
```
```typescript
// tests/admin/drain-check.test.ts
// test: drainQueues returns ok=true quickly when both queues empty
// test: drainQueues handles a job that exhausts mid-drain (enqueue a job that always fails with a worker running; call drainQueues with deadline 10000; assert ok=true within deadline and mailSend empty, dlq empty)
```
```typescript
// tests/admin/peak-monitor.test.ts
// test: runPeakMonitor tracks running max across polled stats (inject a fake fetch returning increasing depths, then a SIGINT-like stop), writes {max, ok} where ok = max <= maxDepth; exit code 0 when max<=limit, 1 when exceeded
```
```typescript
// tests/admin/mailpit-count.test.ts
// test: getMailpitCount returns the `total` field; clearMailpit reduces total to 0 (uses live Mailpit via pnpm docker:up)
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `pnpm test tests/admin/`
Expected: FAIL (modules not found).

- [ ] **Step 3: Implement the four admin modules and `admin.route.ts`**

For `replayDlq`, use `mailDlqQueue.getJobs(['wait','delayed','active'], 0, batchSize-1)`; for each, `await mailSendQueue.add('mail', job.data, { jobId: job.data.messageId })` then `await job.remove()`. `drainQueues` computes `mailSendDepth = getWaitingCount()+getActiveCount()+getDelayedCount()` and `dlqDepth` similarly; loop with `Date.now()` deadline. `runPeakMonitor` uses `fetch(statsUrl)`. `admin.route.ts` registers the two endpoints using `mailSendQueue`/`mailDlqQueue` getters.

- [ ] **Step 4: Run tests to verify they pass**

Run: `pnpm docker:up && sleep 2 && pnpm test tests/admin/ && pnpm docker:down`
Expected: PASS, including the mid-drain exhaustion test.

- [ ] **Step 5: Commit**

```bash
git add src/admin/ tests/admin/ src/routes/admin.route.ts
git commit -m "feat: DLQ replay, drain check, peak monitor, Mailpit count, admin routes"
```

---

## Task 7: app.ts and worker-entry.ts wiring

**Files:**
- Create: `src/app.ts`, `src/worker-entry.ts`, `tests/app/app.test.ts`

**Interfaces:**
- Consumes: all prior modules.
- Produces:
  - `buildApp(): Promise<{ app: FastifyInstance; worker?: Worker }>` — registers routes, decorates `enqueueMailJob`/`getDefaultMailer`, starts in-proc worker when `config.runWorkerInProcess`, calls `app.listen({ port: config.port, host: '0.0.0.0' })`.
  - `src/app.ts` default path: `buildApp().then(({app})=>app.ready())`, graceful shutdown on SIGTERM/SIGINT.
  - `src/worker-entry.ts`: `createMailWorker()` + keep-alive + SIGTERM `worker.close()`.

- [ ] **Step 1: Write the failing test**

```typescript
// tests/app/app.test.ts
import { describe, it, expect, afterEach } from 'vitest';

describe('app', () => {
  let handle;
  afterEach(async () => { if (handle) await (await handle).app.close(); });

  it('GET /health returns 200', async () => {
    process.env.RUN_WORKER_IN_PROCESS = 'false';
    const { buildApp } = await import('../../src/app.js?h1');
    handle = buildApp({ port: 0 });
    const { app } = await handle;
    const res = await app.inject({ method:'GET', url:'/health' });
    expect(res.statusCode).toBe(200);
    expect(JSON.parse(res.body)).toEqual({ status:'ok' });
  });

  it('end-to-end: enqueue → in-proc worker → delivered to Mailpit', async () => {
    process.env.RUN_WORKER_IN_PROCESS = 'true';
    process.env.SMTP_FAIL_RATE = '0';
    const { buildApp } = await import('../../src/app.js?e2e1');
    handle = buildApp({ port: 0 });
    const { app } = await handle;
    const res = await app.inject({ method:'POST', url:'/api/mail/send', payload:{ messageId:'e2e-msg-1', to:'a@x.test', subject:'s', body:'b' } });
    expect(res.statusCode).toBe(202);
    const { getMailpitCount } = await import('../../src/admin/mailpit-count.js');
    const t0=Date.now(); let n=-1;
    while (Date.now()-t0<5000){ n=await getMailpitCount(); if(n>0)break; await new Promise(r=>setTimeout(r,100)); }
    expect(n).toBeGreaterThan(0);
  });
});
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pnpm test tests/app/app.test.ts`
Expected: FAIL (module not found). Needs stack for e2e.

- [ ] **Step 3: Implement `src/app.ts` and `src/worker-entry.ts`**

`buildApp({ port } = {})`: `Fastify({ logger: { level: 'info' } })`; `app.decorate('enqueueMailJob', enqueueMailJob)`; register `mailRoute` and `adminRoute`; `app.get('/health', ...)`; if `config.runWorkerInProcess`, `const worker = createMailWorker()`; `await app.listen({ port: port ?? config.port, host:'0.0.0.0' })`; return `{ app, worker }`. Wire SIGTERM/SIGINT to close app+worker+queues. `worker-entry.ts` imports `createMailWorker`, closes on SIGTERM.

- [ ] **Step 4: Run test to verify it passes**

Run: `pnpm docker:up && sleep 2 && pnpm test tests/app/app.test.ts && pnpm docker:down`
Expected: PASS (both health and e2e delivery).

- [ ] **Step 5: Commit**

```bash
git add src/app.ts src/worker-entry.ts tests/app/app.test.ts
git commit -m "feat: app server with optional in-proc worker and standalone worker entry"
```

---

## Task 8: k6 load test script

**Files:**
- Create: `k6/loadtest.js`

**Interfaces:**
- Produces: a k6 script with `options` thresholds: `http_req_duration: ['p(95)<50']`, `http_req_failed: ['rate<0.01']`, and `iterations: 6000` via constant-arrival-rate executor at 200/s for 30s, `preAllocatedVUs: 250`, `maxVUs: 500`. Each iteration POSTs to `${__ENV.BASE_URL ?? 'http://127.0.0.1:3000'}/api/mail/send` with `messageId: \`msg-${__VU}-${__ITER}\``, `to:'user@example.test'`, `subject:'Load Test Notification'`, `body:'Asynchronous delivery check'`, header `Content-Type: application/json`. Expected status 202.

- [ ] **Step 1: Write the k6 script**

Implement `k6/loadtest.js` with `import http from 'k6/http'; import { check, sleep } from 'k6';` and the `options`/default function above. `check(res, { '202 accepted': r => r.status === 202 })`.

- [ ] **Step 2: Smoke-run against a running app**

Run: `pnpm docker:up && pnpm build && SMTP_FAIL_RATE=0 node dist/app.js &  sleep 3 && k6 run --vus 5 --iterations 50 k6/loadtest.js; kill %1; pnpm docker:down`
Expected: 50 iterations, all 202, p95 well under 50ms, thresholds green. (No unit test for a k6 script; this smoke run is the verification.)

- [ ] **Step 3: Commit**

```bash
git add k6/loadtest.js
git commit -m "feat: k6 load test (30s @ 200 rps, 202 + p95<50ms thresholds)"
```

---

## Task 9: Benchmark orchestrator and end-to-end verification

**Files:**
- Create: `scripts/run-benchmark.sh`, `src/admin/benchmark.ts`, `tests/admin/benchmark.test.ts`

**Interfaces:**
- Consumes: all modules, k6, docker compose.
- Produces:
  - `runBenchmark(opts): Promise<{ checks: { p95: number; peakDepth: number; drainMs: number; delivered: number; pass: boolean } }>` — orchestrates: reset state (obliterate queues + `clearMailpit`); start app (in background, `RUN_WORKER_IN_PROCESS=true`, `SMTP_FAIL_RATE=0.2`); start peak monitor (background, writes `peak.json`); run k6 30s; record `trafficEnd=Date.now()`; run drain loop `drainQueues(15000)`; `drainMs = Date.now()-trafficEnd`; read peak from `peak.json`; `delivered = getMailpitCount()`; compute `pass`.
  - `scripts/run-benchmark.sh`: thin shell wrapper calling `node dist/admin/benchmark.js`.

- [ ] **Step 1: Write the failing test**

```typescript
// tests/admin/benchmark.test.ts
import { describe, it, expect } from 'vitest';

describe('runBenchmark', () => {
  it('passes all four checks against the live stack at 200 rps / 20% fail', async () => {
    const { runBenchmark } = await import('../../src/admin/benchmark.js');
    const r = await runBenchmark({ rps: 200, durationSec: 30, failRate: 0.2, totalExpected: 6000 });
    expect(r.checks.p95).toBeLessThan(50);
    expect(r.checks.peakDepth).toBeLessThanOrEqual(1000);
    expect(r.checks.drainMs).toBeLessThanOrEqual(15000);
    expect(r.checks.delivered).toBe(6000);
    expect(r.checks.pass).toBe(true);
  }, 120000);

  it('resets state before the run (no stale jobs/messages)', async () => {
    const { mailSendQueue, mailDlqQueue } = await import('../../src/queue/mail.queue.js');
    await mailSendQueue.add('mail', { messageId:'stale-1', to:'a@x.test', subject:'s', body:'b' }, { jobId:'stale-1' });
    const { clearMailpit } = await import('../../src/admin/mailpit-count.js');
    // assume some Mailpit messages exist
    const { resetState } = await import('../../src/admin/benchmark.js');
    await resetState();
    expect((await mailSendQueue.getJobCounts('wait','active','delayed','completed','failed')).wait).toBe(0);
    expect(await (await import('../../src/admin/mailpit-count.js')).getMailpitCount()).toBe(0);
  });
});
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pnpm docker:up && sleep 2 && pnpm test tests/admin/benchmark.test.ts && pnpm docker:down`
Expected: FAIL (module not found).

- [ ] **Step 3: Implement `src/admin/benchmark.ts` and `scripts/run-benchmark.sh`**

`resetState()`: `await mailSendQueue.obliterate({force:true}); await mailDlqQueue.obliterate({force:true}); await clearMailpit()`. `runBenchmark`: start app as a child process (`RUN_WORKER_IN_PROCESS=true`, env via `dotenv`), wait for `/health` 200; start `runPeakMonitor` in a child process writing `peak.json`; spawn `k6 run k6/loadtest.js` with env `BASE_URL`, `--env` duration/rps if parameterized; on k6 exit, `trafficEnd=Date.now()`; `const { ok, drainedMs } = await drainQueues(15000)`; kill peak monitor (SIGINT), read `peak.json`; `delivered = await getMailpitCount()`; parse k6 JSON summary for p95 (k6 `--out json` to a file); compute pass; kill app; return. `scripts/run-benchmark.sh`: `node dist/admin/benchmark.js "$@"`.

- [ ] **Step 4: Run the full benchmark and verify it passes**

Run: `pnpm build && pnpm docker:up && sleep 2 && pnpm test tests/admin/benchmark.test.ts && pnpm docker:down`
Expected: PASS — p95<50, peakDepth≤1000, drainMs≤15000, delivered==6000. **If peak depth exceeds 1000, raise `WORKER_CONCURRENCY` (e.g. 40) and/or nodemailer `maxConnections`, re-run. If drain>15s, lower `RETRY_DELAY_MS` or raise `DLQ_REPLAY_BATCH_SIZE`.** Record the actual numbers in the commit message.

- [ ] **Step 5: Commit**

```bash
git add scripts/run-benchmark.sh src/admin/benchmark.ts tests/admin/benchmark.test.ts
git commit -m "feat: benchmark orchestrator passing all four checks (p95=X, peak=Y, drain=Zms, delivered=6000)"
```
