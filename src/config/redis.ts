import type { ConnectionOptions } from 'bullmq';
import { config } from './env.js';

/**
 * Shared ioredis connection options for all BullMQ queues/workers.
 * maxRetriesPerRequest: null is REQUIRED by BullMQ (it blocks otherwise).
 */
export const redisConnection: ConnectionOptions = {
  host: config.redisHost,
  port: config.redisPort,
  maxRetriesPerRequest: null,
};
