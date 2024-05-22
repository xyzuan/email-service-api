import 'dotenv/config';

/**
 * Typed configuration read live from process.env on every getConfig() call.
 * A singleton `config` is also exported for production use (read once at load).
 */

export type RetryMode = 'fixed' | 'exponential';
export type IngestionMode = 'sync' | 'async';

export interface AppConfig {
  port: number;
  redisHost: string;
  redisPort: number;
  smtpHost: string;
  smtpPort: number;
  mailpitApiUrl: string;
  smtpFailRate: number; // 0..1
  workerConcurrency: number;
  retryMode: RetryMode;
  retryAttempts: number;
  retryDelayMs: number;
  ingestionMode: IngestionMode;
  runWorkerInProcess: boolean;
  dlqReplayBatchSize: number;
  maxQueueDepth: number;
}

function str(name: string, def: string): string {
  const v = process.env[name];
  return v === undefined || v === '' ? def : v;
}

function num(name: string, def: number): number {
  const v = process.env[name];
  if (v === undefined || v === '') return def;
  const n = Number(v);
  return Number.isFinite(n) ? n : def;
}

function bool(name: string, def: boolean): boolean {
  const v = process.env[name];
  if (v === undefined || v === '') return def;
  return v === 'true' || v === '1';
}

export function getConfig(): AppConfig {
  const retryMode = str('RETRY_MODE', 'fixed') as RetryMode;
  if (retryMode !== 'fixed' && retryMode !== 'exponential') {
    throw new Error(
      `Invalid retryMode: ${retryMode}. Must be 'fixed' or 'exponential'.`,
    );
  }
  const ingestionMode = str('INGESTION_MODE', 'async') as IngestionMode;
  if (ingestionMode !== 'sync' && ingestionMode !== 'async') {
    throw new Error(
      `Invalid ingestionMode: ${ingestionMode}. Must be 'sync' or 'async'.`,
    );
  }
  let smtpFailRate = num('SMTP_FAIL_RATE', 0.2);
  if (smtpFailRate < 0) smtpFailRate = 0;
  if (smtpFailRate > 1) smtpFailRate = 1;

  return {
    port: num('PORT', 3000),
    redisHost: str('REDIS_HOST', '127.0.0.1'),
    redisPort: num('REDIS_PORT', 6379),
    smtpHost: str('SMTP_HOST', '127.0.0.1'),
    smtpPort: num('SMTP_PORT', 1025),
    mailpitApiUrl: str('MAILPIT_API_URL', 'http://127.0.0.1:8025'),
    smtpFailRate,
    workerConcurrency: num('WORKER_CONCURRENCY', 25),
    retryMode,
    retryAttempts: num('RETRY_ATTEMPTS', 3),
    retryDelayMs: num('RETRY_DELAY_MS', 200),
    ingestionMode,
    runWorkerInProcess: bool('RUN_WORKER_IN_PROCESS', true),
    dlqReplayBatchSize: num('DLQ_REPLAY_BATCH_SIZE', 1000),
    maxQueueDepth: num('MAX_QUEUE_DEPTH', 1000),
  };
}

// Singleton for production (read once at module load). Tests use getConfig()
// to re-read after mutating process.env.
export const config: AppConfig = getConfig();
