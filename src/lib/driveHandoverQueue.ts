import { Queue, Worker, type Job } from 'bullmq';
import type Redis from 'ioredis';
import { createBullMqRedisConnection } from './aiQueue.ts';
import type { DriveHandoverMigration, DriveHandoverService } from './driveHandoverService.ts';
import { redactSecretsForLog } from './sanitization.ts';

export const DRIVE_HANDOVER_QUEUE_NAME = 'veylo-drive-handover';
export const DRIVE_HANDOVER_MAX_ATTEMPTS = 4;
export const DRIVE_HANDOVER_LOCK_DURATION_MS = 120_000;
export const DRIVE_HANDOVER_STALLED_INTERVAL_MS = 300_000;
export const DRIVE_HANDOVER_DRAIN_DELAY_SEC = 300;
export const DRIVE_HANDOVER_RECOVERY_INTERVAL_MS = 60_000;

export type DriveHandoverJobPhase = 'inventory' | 'execute' | 'verify' | 'retry';

/**
 * Minimal durable job pointer stored in Redis/BullMQ.
 * NEVER store OAuth tokens, files, secrets, or customer data in Redis.
 */
export interface DriveHandoverQueueJobData {
  workspaceId: string;
  migrationId: string;
  phase: DriveHandoverJobPhase;
  requestedByUid: string;
  concurrency?: number;
  requireOAuthBinding?: boolean;
  enqueuedAtMs: number;
}

export interface DriveHandoverQueueDiagnostics {
  configured: boolean;
  mode: 'redis_bullmq' | 'in_process_fallback';
  redisConnected: boolean;
  workerRunning: boolean;
  activeLocalJobs: number;
  lastError: string | null;
}

export type DriveHandoverPhaseProcessor = (
  data: DriveHandoverQueueJobData
) => Promise<DriveHandoverMigration | void>;

export interface DriveHandoverQueueOptions {
  handoverService: DriveHandoverService;
  processPhase: DriveHandoverPhaseProcessor;
  redisUrl?: string;
  concurrency?: number;
  recoveryIntervalMs?: number;
  enableBullMq?: boolean;
  nowMs?: () => number;
}

export function buildDriveHandoverJobId(
  migrationId: string,
  phase: DriveHandoverJobPhase
): string {
  const safeMig = migrationId.replace(/[^a-zA-Z0-9_-]/g, '_');
  return `dh__${safeMig}__${phase}`;
}

export function resolveRecoveryPhaseFromStatus(
  status: DriveHandoverMigration['status']
): DriveHandoverJobPhase | null {
  switch (status) {
    case 'inventory_in_progress':
      return 'inventory';
    case 'ownership_transfer_in_progress':
    case 'copy_in_progress':
      return 'execute';
    case 'verification_in_progress':
      return 'verify';
    default:
      return null;
  }
}

export function createDriveHandoverQueue(options: DriveHandoverQueueOptions) {
  const nowMs = options.nowMs ?? (() => Date.now());
  const concurrency = Math.max(1, Math.min(4, Math.floor(options.concurrency ?? 2)));
  const recoveryIntervalMs = Math.max(
    10_000,
    options.recoveryIntervalMs ?? DRIVE_HANDOVER_RECOVERY_INTERVAL_MS
  );

  let producerRedis: Redis | null = null;
  let workerRedis: Redis | null = null;
  let queue: Queue<DriveHandoverQueueJobData> | null = null;
  let worker: Worker<DriveHandoverQueueJobData> | null = null;
  let recoveryTimer: ReturnType<typeof setInterval> | null = null;
  let redisConnected = false;
  let workerRunning = false;
  let closed = false;
  let lastError: string | null = null;

  const activeLocalKeys = new Set<string>();

  const shouldTryRedis = options.enableBullMq !== false;
  if (shouldTryRedis) {
    producerRedis = createBullMqRedisConnection('producer', options.redisUrl);
    if (producerRedis) {
      producerRedis.on('ready', () => {
        redisConnected = true;
      });
      producerRedis.on('error', (err) => {
        redisConnected = false;
        lastError = redactSecretsForLog(err instanceof Error ? err.message : String(err)).slice(0, 200);
      });
      producerRedis.on('close', () => {
        redisConnected = false;
      });
      queue = new Queue<DriveHandoverQueueJobData>(DRIVE_HANDOVER_QUEUE_NAME, {
        connection: producerRedis,
        defaultJobOptions: {
          attempts: DRIVE_HANDOVER_MAX_ATTEMPTS,
          backoff: { type: 'exponential', delay: 2_000 },
          removeOnComplete: { age: 3_600, count: 500 },
          removeOnFail: { age: 86_400, count: 500 },
        },
      });
    }
  }

  async function runLocalFallback(data: DriveHandoverQueueJobData): Promise<{
    enqueued: boolean;
    deduplicated: boolean;
    mode: 'in_process_fallback';
    jobId: string;
  }> {
    const jobId = buildDriveHandoverJobId(data.migrationId, data.phase);
    if (activeLocalKeys.has(jobId)) {
      return { enqueued: false, deduplicated: true, mode: 'in_process_fallback', jobId };
    }
    activeLocalKeys.add(jobId);
    queueMicrotask(() => {
      void Promise.resolve()
        .then(() => options.processPhase(data))
        .catch((err) => {
          lastError = redactSecretsForLog(err instanceof Error ? err.message : String(err)).slice(0, 200);
        })
        .finally(() => {
          activeLocalKeys.delete(jobId);
        });
    });
    return { enqueued: true, deduplicated: false, mode: 'in_process_fallback', jobId };
  }

  return {
    async enqueuePhase(input: {
      workspaceId: string;
      migrationId: string;
      phase: DriveHandoverJobPhase;
      requestedByUid: string;
      concurrency?: number;
      requireOAuthBinding?: boolean;
    }): Promise<{
      enqueued: boolean;
      deduplicated: boolean;
      mode: 'redis_bullmq' | 'in_process_fallback';
      jobId: string;
      degradedFallback?: boolean;
    }> {
      const payload: DriveHandoverQueueJobData = {
        workspaceId: input.workspaceId,
        migrationId: input.migrationId,
        phase: input.phase,
        requestedByUid: input.requestedByUid,
        concurrency: input.concurrency,
        requireOAuthBinding: input.requireOAuthBinding,
        enqueuedAtMs: nowMs(),
      };
      const jobId = buildDriveHandoverJobId(input.migrationId, input.phase);

      if (queue && !closed) {
        try {
          const existing = await queue.getJob(jobId);
          if (existing) {
            const state = await existing.getState().catch(() => 'unknown');
            if (state === 'waiting' || state === 'active' || state === 'delayed') {
              return { enqueued: false, deduplicated: true, mode: 'redis_bullmq', jobId };
            }
            // Previous completed/failed job with same ID: remove cleanly so a fresh retry can run
            await existing.remove().catch(() => undefined);
          }
          await queue.add(`handover_${input.phase}`, payload, { jobId });
          redisConnected = true;
          return { enqueued: true, deduplicated: false, mode: 'redis_bullmq', jobId };
        } catch (err) {
          redisConnected = false;
          lastError = redactSecretsForLog(err instanceof Error ? err.message : String(err)).slice(0, 200);
          const fallback = await runLocalFallback(payload);
          return { ...fallback, degradedFallback: true };
        }
      }

      return runLocalFallback(payload);
    },

    startWorker(): void {
      if (closed || workerRunning) return;
      workerRunning = true;

      if (shouldTryRedis && producerRedis) {
        workerRedis = createBullMqRedisConnection('worker', options.redisUrl);
        if (workerRedis) {
          workerRedis.on('error', (err) => {
            redisConnected = false;
            lastError = redactSecretsForLog(err instanceof Error ? err.message : String(err)).slice(0, 200);
          });
          worker = new Worker<DriveHandoverQueueJobData>(
            DRIVE_HANDOVER_QUEUE_NAME,
            async (job: Job<DriveHandoverQueueJobData>) => {
              await options.processPhase(job.data);
            },
            {
              connection: workerRedis,
              concurrency,
              lockDuration: DRIVE_HANDOVER_LOCK_DURATION_MS,
              stalledInterval: DRIVE_HANDOVER_STALLED_INTERVAL_MS,
              drainDelay: DRIVE_HANDOVER_DRAIN_DELAY_SEC,
            }
          );
          worker.on('failed', (_job, err) => {
            lastError = redactSecretsForLog(err instanceof Error ? err.message : String(err)).slice(0, 200);
          });
        }
      }

      if (!recoveryTimer) {
        recoveryTimer = setInterval(() => {
          void this.recoverPendingMigrations().catch(() => undefined);
        }, recoveryIntervalMs);
        recoveryTimer.unref?.();
      }
    },

    async recoverPendingMigrations(limit = 25): Promise<Array<{ migrationId: string; phase: DriveHandoverJobPhase }>> {
      if (closed) return [];
      const recoverable = await options.handoverService.listRecoverableMigrations(limit);
      const scheduled: Array<{ migrationId: string; phase: DriveHandoverJobPhase }> = [];
      for (const migration of recoverable) {
        const phase = resolveRecoveryPhaseFromStatus(migration.status);
        if (!phase) continue;
        const result = await this.enqueuePhase({
          workspaceId: migration.workspaceId,
          migrationId: migration.id,
          phase,
          requestedByUid: migration.startedByUid,
        });
        if (result.enqueued) {
          scheduled.push({ migrationId: migration.id, phase });
        }
      }
      return scheduled;
    },

    getDiagnostics(): DriveHandoverQueueDiagnostics {
      return {
        configured: Boolean(queue),
        mode: queue && redisConnected ? 'redis_bullmq' : 'in_process_fallback',
        redisConnected,
        workerRunning,
        activeLocalJobs: activeLocalKeys.size,
        lastError,
      };
    },

    async close(): Promise<void> {
      closed = true;
      workerRunning = false;
      if (recoveryTimer) {
        clearInterval(recoveryTimer);
        recoveryTimer = null;
      }
      if (worker) {
        await worker.close().catch(() => undefined);
        worker = null;
      }
      if (queue) {
        await queue.close().catch(() => undefined);
        queue = null;
      }
      if (workerRedis) {
        await workerRedis.quit().catch(() => workerRedis?.disconnect());
        workerRedis = null;
      }
      if (producerRedis) {
        await producerRedis.quit().catch(() => producerRedis?.disconnect());
        producerRedis = null;
      }
    },
  };
}

export type DriveHandoverQueue = ReturnType<typeof createDriveHandoverQueue>;
