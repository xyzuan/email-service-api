import { writeFileSync } from 'node:fs';
import { config } from '../config/env.js';

export interface PeakMonitorOpts {
  /** Returns the current mail-send depth (wait+active+delayed). */
  fetchStats: () => Promise<number>;
  /** Returns true when the monitor should stop sampling. */
  shouldStop: () => boolean;
  intervalMs?: number;
  maxDepth?: number;
  outPath?: string;
}

export interface PeakResult {
  max: number;
  ok: boolean;
}

/**
 * Sample mail-send queue depth periodically, track the running max, and stop
 * when `shouldStop()` returns true. Writes { max, ok } to `outPath` and
 * returns it. `ok = max <= maxDepth`. The sampling core is testable (inject
 * fetchStats + shouldStop); the CLI wrapper wires the real admin-endpoint
 * poller + SIGINT.
 */
export async function runPeakMonitor(opts: PeakMonitorOpts): Promise<PeakResult> {
  const intervalMs = opts.intervalMs ?? 200;
  const maxDepth = opts.maxDepth ?? config.maxQueueDepth;
  let max = 0;

  // One shouldStop check per iteration (at the top), so a stateful shouldStop
  // is consumed once per sample, not multiple times.
  while (true) {
    if (opts.shouldStop()) break;
    try {
      const d = await opts.fetchStats();
      if (d > max) max = d;
    } catch {
      // transient fetch errors don't reset the max
    }
    await new Promise((r) => setTimeout(r, intervalMs));
  }

  const ok = max <= maxDepth;
  if (opts.outPath) {
    writeFileSync(opts.outPath, JSON.stringify({ max, ok }));
  }
  return { max, ok };
}

// CLI entrypoint (pnpm peak:monitor): polls /api/admin/queue-stats, stops on
// SIGINT, writes result to peak.json, exits 0/1.
if (import.meta.url === `file://${process.argv[1]}`) {
  const statsUrl = process.env.STATS_URL ?? `http://127.0.0.1:${config.port}/api/admin/queue-stats`;
  const outPath = process.env.PEAK_OUT ?? '/tmp/opencode/peak.json';
  let stopped = false;
  process.on('SIGINT', () => { stopped = true; });
  process.on('SIGTERM', () => { stopped = true; });

  const fetchStats = async () => {
    const res = await fetch(statsUrl);
    const body = (await res.json()) as any;
    const m = body.mailSend;
    return (m.wait ?? 0) + (m.active ?? 0) + (m.delayed ?? 0);
  };

  runPeakMonitor({ fetchStats, shouldStop: () => stopped, outPath })
    .then((r) => process.exit(r.ok ? 0 : 1))
    .catch((e) => { console.error(e); process.exit(1); });
}
