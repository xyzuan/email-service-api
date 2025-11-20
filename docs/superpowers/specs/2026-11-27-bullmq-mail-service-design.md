# BullMQ Mail Service — Design Doc

## Intent & Why

Build a TypeScript mail-queue service that accepts email submissions over HTTP and delivers them asynchronously to Mailpit via SMTP, backed by a BullMQ queue on Redis. The service must pass a recorded benchmark: 30 seconds of 200 req/s ingestion (6,000 requests) with a 20% independent per-attempt SMTP failure rate, against four checks:

1. p95 ingestion latency < 50ms (HTTP 202 Accepted)
2. Peak Redis queue depth ≤ 1,000 jobs (wait + active + delayed)
3. Full drain and delivery to Mailpit within 15s after traffic stops
4. 100% final delivery (6,000 messages in Mailpit, zero dropped)

The "why" is a demo/recording that shows a *legacy sync* endpoint being refactored *live* into an async BullMQ producer. So both behaviors must exist and be switchable, with the sync baseline kept behind a flag so the refactor is visible.

## Goals, Non-Goals, Anti-Goals

**Goals**
- Ingest at 200 req/s for 30s with p95 < 50ms, returning 202.
- Never block ingestion on SMTP.
- Survive a 20% per-attempt transient failure rate with retry + backoff + dead-letter recovery, achieving 100% delivery.
- Keep peak queue depth ≤ 1,000.
- Drain fully (queue + DLQ empty) and deliver all 6,000 to Mailpit within 15s of traffic stopping.
- Everything driven by env vars; runnable locally via `docker compose` + a process start.
- A k6 script that asserts the ingestion checks, plus a verification flow that asserts drain time and final Mailpit count.

**Non-Goals**
- Horizontal scaling across multiple worker hosts in this benchmark (single worker process is enough; the standalone worker entry exists to *enable* scaling, not to require it).
- Persistence beyond Redis in-memory (no AOF/RDB tuning required for the benchmark).
- Authentication, TLS, or production hardening of the HTTP API.
- Real outbound email — Mailpit only.

**Anti-Goals**
- Dropping any of the 6,000 messages (even via DLQ) — the DLQ is a holding area that must be drained by replay, not a sink.
- Synchronous SMTP on the ingestion path in the refactored mode.
- Retry amplification that pushes peak queue depth over 1,000.

## Constraints

- Node 24 + TypeScript + Fastify + BullMQ + nodemailer + ioredis (BullMQ's Redis driver).
- pnpm as package manager.
- Redis, Mailpit, and (optional) Redis Insight via `docker compose up -d`.
- k6 v2.4.0 is installed locally at `~/.local/bin/k6` (native Linux amd64 binary, on PATH). The benchmark runs `k6 run k6/loadtest.js` directly.
- BullMQ has no built-in dead-letter queue; DLQ is a second queue fed by the worker's `failed` event when a job exhausts its attempts. Recovery is a manual/CLI/admin replay that moves DLQ jobs back to the main queue.
- With a 20% per-attempt failure rate and 3 attempts, the probability a job exhausts all attempts is `0.2² = 0.04` → ~4% of 6,000 ≈ **~240 jobs are expected to hit the DLQ**. (BullMQ's `attempts: N` yields `N-1` actual tries for N≥2 — verified empirically: `attempts: 3` → 2 actual tries. To get 3 actual tries / `0.2³` ≈ 48 jobs, set `RETRY_ATTEMPTS=4`.) The drain/verify flow MUST replay the DLQ (possibly more than once) before the 15s budget is spent, or 100% delivery is impossible. This is the load-bearing design constraint.

## Approaches Considered

### A. Single queue, in-process worker, no DLQ
Worker runs inside the API process; failed jobs retry on the same queue; no dead-letter. Simplest. **Rejected:** ~48 jobs would exhaust retries and be marked failed with nowhere to recover → fails the "100% delivery, zero dropped" check. Also couples worker lifecycle to the API, making the live refactor less clear.

### B. Two queues (mail-send + mail-dlq) with replay recovery, worker as a standalone process (chosen)
Primary queue retries with backoff; exhausted jobs are copied to a DLQ by the worker's `failed` event; a replay routine moves DLQ jobs back to the primary queue. Worker runs in a standalone process (`worker-entry.ts`) so the API process stays a pure producer (keeps the refactor story clean and lets you scale workers independently). For local benchmark convenience, the API process *optionally* runs an in-process worker when `RUN_WORKER_IN_PROCESS=true` (default `true`), so a single `pnpm start` is self-contained; the standalone entry exists to run workers separately.

### C. Same as B but worker always separate (no in-process option)
Cleaner separation, but the local benchmark then needs to start two processes and the demo's "one command" simplicity is lost. Rejected for friction; B keeps both.

**Decision: B.** The DLQ + replay is required by the failure math; the standalone worker keeps the refactor visible; the optional in-process worker keeps local runs to one command.

## Architecture

### Process model
- **API process** (`src/app.ts` → `server-entry`): Fastify HTTP server. Validates payload, enqueues to `mail-send`, returns 202. In `INGESTION_MODE=sync` it calls `mailer.send` inline and returns 200/500. Optionally runs an in-process BullMQ worker when `RUN_WORKER_IN_PROCESS=true`.
- **Worker process** (`src/worker-entry.ts`): standalone BullMQ worker(s) on `mail-send`. For scaling out.
- **Admin/verify scripts** (`src/admin/*`): DLQ replay, drain check, Mailpit count check — runnable via `pnpm` scripts.

### HTTP
- `POST /api/mail/send` — main ingestion. Behavior set by `INGESTION_MODE`.
- `POST /api/admin/replay-dlq` — triggers a DLQ replay round (also a CLI script).
- `GET /api/admin/queue-stats` — returns wait/active/delayed/failed counts for both queues (for live observation + the drain check).

### Mail transport & failure injection (`src/mail/mailer.ts`)
- Pooled nodemailer SMTP transport (`pool: true`, `maxConnections: WORKER_CONCURRENCY`) pointed at Mailpit (`SMTP_HOST:SMTP_PORT`). Pooled throughput (~540 msg/s locally) gives 2.4× headroom over the ~250/s needed (200/s arrival + 20% retries); no-pool (~227 msg/s) was too close and grew a DLQ backlog that blew the 15s drain budget. The pool buffers messages, so the mailer's `close()` drains the pool (poll `pendingCount() === 0` up to 10s) before `close()` fails remaining queued messages — otherwise shutdown loses buffered messages.
- `send(payload)`: on **each** call, roll `Math.random() < config.smtpFailRate`. If triggered, throw `TransientSmtpError` ("421 Temporary SMTP failure") **before** any socket work, so retries see independent failures (no modulo pattern). Otherwise send to Mailpit.
- The roll is per-attempt, so a job that retries gets independent 20% shots across attempts — that's what makes ~240 jobs exhaust (BullMQ `attempts: 3` → 2 actual tries, 0.2² = 4%).

### Queue topology (`src/queue/mail.queue.ts`)
Two BullMQ queues on the same Redis connection:
- **`mail-send`** (primary): `defaultJobOptions = { attempts: RETRY_ATTEMPTS, backoff: { type: RETRY_MODE, delay: RETRY_DELAY_MS }, removeOnComplete: { count: 5000 }, removeOnFail: { count: 1000 } }`. `removeOnFail` is only a bounded fallback; the worker **explicitly removes** exhausted jobs in the `failed` handler (see Worker) after their DLQ copy lands. This is critical: BullMQ's `add` ignores a `jobId` that already exists in the queue in *any* state, including `failed`. If exhausted jobs were left in `mail-send:failed`, replay's `mail-send.add({ jobId: originalMessageId })` would no-op for all ~48 of them, stranding the messages and failing 100% delivery. Removing the exhausted job frees the jobId so replay can re-add it.
- **`mail-dlq`**: `defaultJobOptions = { removeOnComplete: { count: 5000 }, removeOnFail: { count: 5000 } }`. No worker consumes it by default; replay drains it. The DLQ is the **single inspectable holding area** for exhausted jobs — it already preserves payload, messageId, attemptsMade, and last error, so removing the original from `mail-send:failed` loses no information.
- **Producer** (`enqueueMailJob`): adds to `mail-send` with `jobId: payload.messageId` for idempotent dedup (replays of the same messageId don't duplicate).

### Worker (`src/worker/mail.worker.ts`)
- `new Worker('mail-send', async job => { await mailer.send(job.data); }, { concurrency: config.workerConcurrency, connection })`.
- Throwing inside the processor lets BullMQ schedule the next attempt per backoff.
- On `worker.on('failed', ...)`: when `job.attemptsMade >= job.opts.attempts`, the job is exhausted → `await` enqueue a copy to `mail-dlq` carrying `{ ...job.data, _meta: { messageId, attemptsMade, lastError: job.failedReason } }`, **then `await job.remove()`** to delete the exhausted job from `mail-send` (freeing its jobId for replay, as noted in Queue topology). The DLQ copy is awaited *before* the remove so the message is never momentarily nowhere. Non-exhausted failures (will retry) are left untouched for BullMQ's backoff.
- The worker is created by both `worker-entry.ts` and (when enabled) `app.ts`.

### DLQ replay & drain
- **Replay** (`src/admin/replay-dlq.ts`, exposed via CLI `pnpm dlq:replay` and `POST /api/admin/replay-dlq`): `mail-dlq.getJobs(['wait','delayed','active'])`, for each, `mail-send.add(payload, { jobId: originalMessageId })`, then `job.remove()`. Runs one round; returns counts moved.
- **Drain check** (`src/admin/drain-check.ts`, CLI `pnpm drain:check`): polls `queue.getWaitingCount/getActiveCount/getDelayedCount` for `mail-send` + `mail-dlq` until all are 0, printing elapsed ms; fails if it exceeds 15s. This is the "drain ≤ 15s" assertion.
- **Peak-depth monitor** (`src/admin/peak-monitor.ts`, CLI `pnpm peak:monitor`): a background process started by `run-benchmark.sh` alongside the k6 run. Polls `/api/admin/queue-stats` every ~200ms for `mail-send` (wait+active+delayed), tracks the running max, and on shutdown asserts max ≤ `MAX_QUEUE_DEPTH` (default 1000), exiting non-zero on violation. This makes "peak depth ≤ 1,000" one of the four enforced checks rather than eyeballed; it writes the sampled max to a file the orchestrator reads.

### Verification flow (the crux of 100% delivery)
Because ~240 jobs land in the DLQ (see Constraints), the post-traffic flow must replay the DLQ and re-drain, possibly more than once, within the 15s budget. A single orchestrator (`scripts/run-benchmark.sh` or `pnpm verify`) does, after k6 traffic ends:

1. Loop up to N rounds (budget-aware):
   - `pnpm dlq:replay` (move DLQ → mail-send)
   - `pnpm drain:check` (poll until mail-send wait+active+delayed == 0, within remaining budget)
   - If `mail-dlq` count == 0 → break
2. Assert total elapsed since traffic stopped ≤ 15s.
3. Query Mailpit `GET /api/v1/messages` (count) → assert == 6000.

Worst-case timing with `RETRY_MODE=fixed`, `RETRY_DELAY_MS=200`, 3 attempts (2 actual tries): a replayed job's 2 attempts span ~200ms (attempt + 200ms backoff + attempt). ~240 jobs processed concurrently (concurrency 25) → ~10 waves × ~400ms ≈ 4s for the first replay round; the ~10 stragglers (4% of 240) drain in the next round (<1s). Total well within 15s. **`RETRY_MODE=fixed` is the recommended default**; `exponential` is the alternative to test (delays 200/400 = 600ms for 2 tries — still fits, but fixed is the safer default for the budget).

### Concurrency / queue depth reasoning
- Arrival 200/s. Per-attempt success 80%, so expected attempts per delivered job ≈ 1.25, capped at 3 → ~7,500 total SMTP attempts for 6,000 jobs.
- Mailpit local SMTP is fast (~ms). With `WORKER_CONCURRENCY=25` and even a pessimistic 20ms per SMTP attempt, processing capacity ≈ 25 × 50 = 1,250/s > 200/s arrival. Steady-state queue depth stays near 0; the only depth spike is the brief moment traffic stops before the last batch drains, still well under 1,000.
- `WORKER_CONCURRENCY=25` (from spec) is the default; tunable. Too low → depth grows past 1,000; too high → Redis/event-loop pressure with no benefit. 25 is the sweet spot for this load.

## Environment Variables

| Variable | Purpose | Default |
|---|---|---|
| PORT | HTTP ingestion port | 3000 |
| REDIS_HOST | Redis hostname | 127.0.0.1 |
| REDIS_PORT | Redis port | 6379 |
| SMTP_HOST | Mailpit SMTP host | 127.0.0.1 |
| SMTP_PORT | Mailpit SMTP port | 1025 |
| MAILPIT_API_URL | Mailpit REST API base | http://127.0.0.1:8025 |
| SMTP_FAIL_RATE | Per-attempt transient failure probability | 0.2 |
| WORKER_CONCURRENCY | Concurrent jobs per worker instance | 25 |
| RETRY_MODE | `fixed` or `exponential` | fixed |
| RETRY_ATTEMPTS | Max attempts per job on mail-send | 3 |
| RETRY_DELAY_MS | Base backoff delay (ms) | 200 |
| INGESTION_MODE | `sync` (legacy baseline) or `async` (refactored) | async |
| RUN_WORKER_IN_PROCESS | API process also runs a worker | true |
| DLQ_REPLAY_BATCH_SIZE | Max jobs moved per replay round | 1000 |
| MAX_QUEUE_DEPTH | Enforced peak (wait+active+delayed) for the monitor | 1000 |

`.env.example` documents all of these.

## Project Layout

```
mail-queue-service/
├── docker-compose.yml          # Redis + Mailpit + optional Redis Insight
├── k6/
│   └── loadtest.js             # 30s @ 200 req/s; asserts 202 + p95<50ms
├── scripts/
│   └── run-benchmark.sh        # starts stack, runs k6, runs verify
├── src/
│   ├── config/env.ts           # Typed env vars + defaults + validation
│   ├── mail/mailer.ts          # Mailpit SMTP transport + per-attempt fail
│   ├── routes/mail.route.ts    # POST /api/mail/send (sync|async by flag)
│   ├── routes/admin.route.ts   # /api/admin/replay-dlq, /queue-stats
│   ├── queue/mail.queue.ts     # BullMQ queues (mail-send + mail-dlq) + enqueue
│   ├── worker/mail.worker.ts   # BullMQ worker, retry/backoff, DLQ on exhaust
│   ├── admin/replay-dlq.ts     # DLQ → mail-send replay
│   ├── admin/drain-check.ts    # poll queue depth until empty (≤15s)
│   ├── admin/peak-monitor.ts   # samples queue depth during run, asserts max ≤ MAX_QUEUE_DEPTH
│   ├── admin/mailpit-count.ts  # GET /api/v1/messages count
│   ├── app.ts                  # Fastify server setup + optional in-proc worker
│   └── worker-entry.ts         # Standalone worker process entrypoint
├── package.json
├── tsconfig.json
└── .env.example
```

## What's Left to the Builder

- Exact BullMQ/ioredis connection option tweaks (maxRetries, reconnect strategy) — pick sane defaults.
- Fastify schema for the request body (use a JSON schema for validation).
- Logging: a small pino logger; keep it off the hot path.
- k6 `preAllocatedVUs` / `maxVUs` sizing — start at 250 VUs, tune if arrival rate can't keep up.
- The exact orchestrator script (`run-benchmark.sh`) shell details for starting/stopping the stack and running k6 natively.
- Tests: a minimal smoke test (enqueue → worker delivers to Mailpit with fail rate 0) and a DLQ round-trip test (fail rate 1 → all go to DLQ → replay → deliver). TDD per the project's testing skill.

## Verification (how we'll know it passes)

Run `scripts/run-benchmark.sh` (or the pnpm scripts it wraps) and observe:
- k6: `http_req_duration{ expected_response:true } p(95) < 50ms`, 100% of responses 202, 6,000 iterations.
- Peak-depth monitor (background, enforced): running max of `mail-send` (wait+active+delayed) ≤ 1,000, sampled every ~200ms during the run; non-zero exit on violation.
- Post-traffic drain loop: total elapsed ≤ 15s, both queues empty.
- `GET /api/v1/messages` count == 6,000.

**Sync mode** (`INGESTION_MODE=sync`) is a demo/contrast toggle, not a pass/fail gate. A convenience `pnpm benchmark:sync` runs the same k6 script against the sync endpoint to show the legacy baseline (200/500 responses, ~20% drops, blown p95) for the refactor narrative; the enforced benchmark above is async-only.
