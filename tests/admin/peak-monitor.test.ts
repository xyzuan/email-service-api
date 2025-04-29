import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import { writeFileSync, unlinkSync, existsSync, readFileSync } from 'node:fs';
import { join } from 'node:path';

const TMP = '/tmp/opencode';

describe('runPeakMonitor', () => {
  let outPath: string;

  beforeEach(() => {
    outPath = join(TMP, `peak-${Date.now()}-${Math.random().toString(36).slice(2)}.json`);
  });
  afterEach(() => {
    if (existsSync(outPath)) unlinkSync(outPath);
  });

  it('tracks running max and reports ok=true when max <= maxDepth', async () => {
    const { runPeakMonitor } = await import('../../src/admin/peak-monitor.js');
    const samples = [100, 500, 800, 300];
    let i = 0;
    const fetchStats = async () => samples[i++];
    let stopAfter = 4;
    const shouldStop = () => --stopAfter <= 0;
    const r = await runPeakMonitor({ fetchStats, shouldStop, intervalMs: 1, maxDepth: 1000, outPath });
    expect(r.max).toBe(800);
    expect(r.ok).toBe(true);
    const file = JSON.parse(readFileSync(outPath, 'utf8'));
    expect(file).toEqual({ max: 800, ok: true });
  });

  it('reports ok=false when max exceeds maxDepth', async () => {
    const { runPeakMonitor } = await import('../../src/admin/peak-monitor.js');
    const samples = [100, 1200, 500];
    let i = 0;
    const fetchStats = async () => samples[i++];
    let stopAfter = 3;
    const shouldStop = () => --stopAfter <= 0;
    const r = await runPeakMonitor({ fetchStats, shouldStop, intervalMs: 1, maxDepth: 1000, outPath });
    expect(r.max).toBe(1200);
    expect(r.ok).toBe(false);
    const file = JSON.parse(readFileSync(outPath, 'utf8'));
    expect(file).toEqual({ max: 1200, ok: false });
  });
});
