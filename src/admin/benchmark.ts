import { spawn, type ChildProcess } from 'node:child_process';
import { readFileSync, writeFileSync, mkdirSync } from 'node:fs';
import { mailSendQueue, mailDlqQueue } from '../queue/mail.queue.js';
import { runPeakMonitor } from './peak-monitor.js';
import { drainQueues } from './drain-check.js';
import { getMailpitCount, clearMailpit } from './mailpit-count.js';
import { config } from '../config/env.js';

const TMP = '/tmp/opencode';

export interface BenchmarkOpts {
  rps: number;
  durationSec: number;
  failRate: number;
  totalExpected: number;
  port?: number;
}

export interface BenchmarkResult {
  checks: {
    p95: number;
    peakDepth: number;
    drainMs: number;
    delivered: number;
    k6Iterations: number;
    pass: boolean;
  };
}

/** Obliterate both queues and clear Mailpit — start from a clean slate. */
export async function resetState(): Promise<void> {
  await mailSendQueue.obliterate({ force: true });
  await mailDlqQueue.obliterate({ force: true });
  await clearMailpit();
}

function waitForExit(child: ChildProcess): Promise<number> {
  return new Promise((resolve) => {
    child.on('exit', (code) => resolve(code ?? 0));
  });
}

async function waitForHealth(url: string, timeoutMs: number): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const res = await fetch(url);
      if (res.ok) return;
    } catch { /* not up yet */ }
    await new Promise((r) => setTimeout(r, 100));
  }
  throw new Error(`app did not become healthy within ${timeoutMs}ms`);
}

async function fetchDepth(statsUrl: string): Promise<number> {
  const res = await fetch(statsUrl);
  const body = (await res.json()) as any;
  const m = body.mailSend;
  return (m.wait ?? 0) + (m.active ?? 0) + (m.delayed ?? 0);
}

/**
 * Run the full benchmark: start the app (in-proc worker, given fail rate),
 * start a peak-depth monitor, run k6 at `rps` for `durationSec`, then drain
 * both queues within 15s, and verify Mailpit delivery. Returns the four
 * checks. Assumes Redis + Mailpit are already up (docker compose up -d).
 */
export async function runBenchmark(opts: BenchmarkOpts): Promise<BenchmarkResult> {
  mkdirSync(TMP, { recursive: true });
  const port = opts.port ?? 3030;
  const baseUrl = `http://127.0.0.1:${port}`;
  const statsUrl = `${baseUrl}/api/admin/queue-stats`;
  const peakPath = `${TMP}/peak.json`;
  const summaryPath = `${TMP}/k6-summary.json`;

  await resetState();

  // 1. Start the app (in-process worker, configured fail rate).
  const app = spawn('node', ['dist/app.js'], {
    env: {
      ...process.env,
      RUN_WORKER_IN_PROCESS: 'true',
      SMTP_FAIL_RATE: String(opts.failRate),
      INGESTION_MODE: 'async',
      PORT: String(port),
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  const appLog = `${TMP}/benchmark-app.log`;
  let logBuf = '';
  app.stdout?.on('data', (d) => { logBuf += d; });
  app.stderr?.on('data', (d) => { logBuf += d; });
  app.on('exit', () => { try { writeFileSync(appLog, logBuf); } catch { /* ignore */ } });

  try {
    await waitForHealth(`${baseUrl}/health`, 15000);

    // 2. Start the peak monitor concurrently (stops when stopPeak flips).
    let stopPeak = false;
    const peakPromise = runPeakMonitor({
      fetchStats: () => fetchDepth(statsUrl),
      shouldStop: () => stopPeak,
      outPath: peakPath,
      intervalMs: 200,
    });

    // 3. Run k6 (benchmark scenario).
    const k6 = spawn('k6', [
      'run',
      `--summary-export=${summaryPath}`,
      'k6/loadtest.js',
    ], {
      env: {
        ...process.env,
        BASE_URL: baseUrl,
        RATE: String(opts.rps),
        DURATION: `${opts.durationSec}s`,
      },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let k6Out = '';
    k6.stdout?.on('data', (d) => { k6Out += d; });
    k6.stderr?.on('data', (d) => { k6Out += d; });
    await waitForExit(k6);
    const trafficEnd = Date.now();

    // 4. Stop the peak monitor and read its result.
    stopPeak = true;
    const peak = await peakPromise;

    // 5. Parse k6 p95 and iteration count from the summary export.
    let p95 = NaN;
    let k6Iterations = NaN;
    try {
      const summary = JSON.parse(readFileSync(summaryPath, 'utf8'));
      p95 = Number(summary?.metrics?.http_req_duration?.['p(95)'] ?? NaN);
      k6Iterations = Number(summary?.metrics?.iterations?.count ?? summary?.metrics?.http_reqs?.count ?? NaN);
    } catch { /* leave NaN */ }

    // 6. Drain both queues, then wait for Mailpit to report full delivery — all
    // within the 15s budget measured from trafficEnd. Mailpit's count API lags
    // behind actual SMTP receipt by ~1-2s (async indexing), so we poll the
    // count until it reaches k6Iterations (100%) or the deadline. drainMs is
    // the total drain+delivery time, matching the spec's "drain and delivery
    // within 15s".
    const trafficDeadline = trafficEnd + 15000;
    const drainBudget = Math.max(1000, trafficDeadline - Date.now());
    await drainQueues(drainBudget);

    let delivered = await getMailpitCount();
    while (Number.isFinite(k6Iterations) && delivered < k6Iterations && Date.now() < trafficDeadline) {
      await new Promise((r) => setTimeout(r, 200));
      delivered = await getMailpitCount();
    }
    const drainMs = Date.now() - trafficEnd;

    // pass = p95<50, peak<=MAX_QUEUE_DEPTH, full delivery of what k6 sent
    // (delivered == k6Iterations, 100%), the load was the intended 200*30
    // (k6Iterations >= totalExpected), and the whole drain+delivery fit in 15s.
    const pass =
      Number.isFinite(p95) && p95 < 50 &&
      peak.max <= config.maxQueueDepth &&
      Number.isFinite(k6Iterations) && delivered === k6Iterations &&
      k6Iterations >= opts.totalExpected &&
      drainMs <= 15000;

    return {
      checks: { p95, peakDepth: peak.max, drainMs, delivered, k6Iterations, pass },
    };
  } finally {
    app.kill('SIGTERM');
    await waitForExit(app);
  }
}

// CLI entrypoint (pnpm benchmark -> scripts/run-benchmark.sh -> node dist/admin/benchmark.js)
if (import.meta.url === `file://${process.argv[1]}`) {
  const rps = Number(process.env.BENCH_RPS ?? 200);
  const durationSec = Number(process.env.BENCH_DURATION ?? 30);
  const failRate = Number(process.env.SMTP_FAIL_RATE ?? 0.2);
  const totalExpected = rps * durationSec;
  runBenchmark({ rps, durationSec, failRate, totalExpected })
    .then((r) => {
      console.log(JSON.stringify(r.checks, null, 2));
      process.exit(r.checks.pass ? 0 : 1);
    })
    .catch((e) => { console.error(e); process.exit(1); });
}
