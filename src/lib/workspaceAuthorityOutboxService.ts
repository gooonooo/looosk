import crypto from 'node:crypto';
import type { PostgresExecutor, PostgresQueryable } from './postgresPool.ts';
import { redactSecretsForLog } from './sanitization.ts';
import { recordOwnershipAuditEvent } from './workspaceLifecycleService.ts';
import { ExternalAuthoritySyncError } from './dodoBilling.ts';

export type AuthorityOutboxOperationType = 'admin_transfer_sync' | 'staff_departure_revoke';
export type AuthorityOutboxStatus = 'pending' | 'processing' | 'completed' | 'failed_permanent';

export interface AuthorityOutboxRecord {
  id: string;
  operationType: AuthorityOutboxOperationType;
  workspaceId: string;
  entityId: string;
  actorUid: string;
  targetUid: string;
  payload: Record<string, unknown>;
  status: AuthorityOutboxStatus;
  attempts: number;
  maxAttempts: number;
  nextRetryAt: string;
  lastAttemptAt: string | null;
  leaseOwner: string | null;
  leaseExpiresAt: string | null;
  firestoreSynced: boolean;
  claimsUpdated: boolean;
  tokensRevoked: boolean;
  lastErrorCode: string | null;
  lastErrorMessage: string | null;
  createdAt: string;
  updatedAt: string;
  completedAt: string | null;
}

export interface AuthoritySyncStepOutcome {
  firestoreSynced: boolean;
  claimsUpdated: boolean;
  tokensRevoked: boolean;
  oldAdminClaimsUpdated?: boolean;
  newAdminClaimsUpdated?: boolean;
  oldAdminTokensRevoked?: boolean;
  newAdminTokensRevoked?: boolean;
  notConfigured?: boolean;
}

export interface WorkspaceAuthorityOutboxHandlers {
  syncAdminTransfer?: (params: {
    transferId: string;
    workspaceId: string;
    previousAdminUid: string;
    newAdminUid: string;
    actorUid: string;
  }) => Promise<AuthoritySyncStepOutcome>;
  revokeStaffExternal?: (params: {
    departureId: string;
    workspaceId: string;
    departingStaffUid: string;
    actorUid: string;
    reason?: string;
  }) => Promise<AuthoritySyncStepOutcome>;
  onWorkspaceAuthorityUpdated?: (workspaceId: string) => void;
}

export interface WorkspaceAuthorityOutboxOptions {
  pollIntervalMs?: number;
  leaseDurationMs?: number;
  baseBackoffMs?: number;
  maxBackoffMs?: number;
  maxAttempts?: number;
  workerId?: string;
  handlers?: WorkspaceAuthorityOutboxHandlers;
  nowMs?: () => number;
}

function mapOutboxRow(row: Record<string, unknown>): AuthorityOutboxRecord {
  let payload: Record<string, unknown> = {};
  if (row.payload_json && typeof row.payload_json === 'object') {
    payload = row.payload_json as Record<string, unknown>;
  } else if (typeof row.payload_json === 'string') {
    try {
      payload = JSON.parse(row.payload_json) as Record<string, unknown>;
    } catch {
      payload = {};
    }
  }
  return {
    id: String(row.id),
    operationType: String(row.operation_type) as AuthorityOutboxOperationType,
    workspaceId: String(row.workspace_id),
    entityId: String(row.entity_id),
    actorUid: String(row.actor_uid),
    targetUid: String(row.target_uid),
    payload,
    status: String(row.status) as AuthorityOutboxStatus,
    attempts: Number(row.attempts || 0),
    maxAttempts: Number(row.max_attempts || 8),
    nextRetryAt: new Date(String(row.next_retry_at)).toISOString(),
    lastAttemptAt: row.last_attempt_at ? new Date(String(row.last_attempt_at)).toISOString() : null,
    leaseOwner: row.lease_owner ? String(row.lease_owner) : null,
    leaseExpiresAt: row.lease_expires_at ? new Date(String(row.lease_expires_at)).toISOString() : null,
    firestoreSynced: Boolean(row.firestore_synced),
    claimsUpdated: Boolean(row.claims_updated),
    tokensRevoked: Boolean(row.tokens_revoked),
    lastErrorCode: row.last_error_code ? String(row.last_error_code) : null,
    lastErrorMessage: row.last_error_message ? String(row.last_error_message) : null,
    createdAt: new Date(String(row.created_at)).toISOString(),
    updatedAt: new Date(String(row.updated_at)).toISOString(),
    completedAt: row.completed_at ? new Date(String(row.completed_at)).toISOString() : null,
  };
}

export function sanitizeOutboxErrorMessage(err: unknown): { code: string; message: string } {
  const code =
    err && typeof err === 'object' && 'code' in err && typeof (err as { code?: unknown }).code === 'string'
      ? String((err as { code: string }).code).slice(0, 80)
      : 'EXTERNAL_SYNC_FAILED';
  const raw = err instanceof Error ? err.message : String(err || 'External synchronization failed.');
  const safe = redactSecretsForLog(raw)
    .replace(/Bearer\s+\S+/gi, 'Bearer [REDACTED]')
    .replace(/AIza[0-9A-Za-z_-]{20,}/g, '[REDACTED_API_KEY]')
    .replace(/ya29\.[0-9A-Za-z._-]+/g, '[REDACTED_OAUTH_TOKEN]')
    .slice(0, 280);
  return { code, message: safe || 'External synchronization failed.' };
}

export function computeBoundedBackoffMs(
  attemptsAfterIncrement: number,
  baseBackoffMs = 15_000,
  maxBackoffMs = 600_000
): number {
  const exponent = Math.max(0, attemptsAfterIncrement - 1);
  return Math.min(maxBackoffMs, baseBackoffMs * Math.pow(2, Math.min(exponent, 10)));
}

export async function enqueueAuthorityOutboxInTx(
  tx: PostgresQueryable,
  input: {
    id?: string;
    operationType: AuthorityOutboxOperationType;
    workspaceId: string;
    entityId: string;
    actorUid: string;
    targetUid: string;
    payload: Record<string, unknown>;
    maxAttempts?: number;
  }
): Promise<AuthorityOutboxRecord> {
  const id = input.id || `outbox_${Date.now()}_${crypto.randomBytes(6).toString('hex')}`;
  const maxAttempts = Math.max(1, Math.min(20, input.maxAttempts ?? 8));
  const res = await tx.query<Record<string, unknown>>(
    `INSERT INTO workspace_authority_outbox (
       id, operation_type, workspace_id, entity_id, actor_uid, target_uid,
       payload_json, status, attempts, max_attempts, next_retry_at
     ) VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, 'pending', 0, $8, NOW())
     ON CONFLICT (operation_type, workspace_id, entity_id)
     DO UPDATE SET
       payload_json = EXCLUDED.payload_json,
       status = CASE
         WHEN workspace_authority_outbox.status = 'completed' THEN 'completed'
         ELSE 'pending'
       END,
       next_retry_at = CASE
         WHEN workspace_authority_outbox.status = 'completed' THEN workspace_authority_outbox.next_retry_at
         ELSE NOW()
       END,
       updated_at = NOW()
     RETURNING *`,
    [
      id,
      input.operationType,
      input.workspaceId,
      input.entityId,
      input.actorUid,
      input.targetUid,
      JSON.stringify(input.payload),
      maxAttempts,
    ]
  );
  return mapOutboxRow(res.rows[0]);
}

export function createWorkspaceAuthorityOutboxService(
  executor: PostgresExecutor,
  options: WorkspaceAuthorityOutboxOptions = {}
) {
  const pollIntervalMs = Math.max(500, options.pollIntervalMs ?? 15_000);
  const leaseDurationMs = Math.max(5_000, options.leaseDurationMs ?? 60_000);
  const baseBackoffMs = Math.max(50, options.baseBackoffMs ?? 15_000);
  const maxBackoffMs = Math.max(baseBackoffMs, options.maxBackoffMs ?? 600_000);
  const defaultMaxAttempts = Math.max(1, options.maxAttempts ?? 8);
  const workerId =
    options.workerId || `worker_${process.pid}_${crypto.randomBytes(4).toString('hex')}`;
  const nowMs = options.nowMs ?? (() => Date.now());
  const handlers: WorkspaceAuthorityOutboxHandlers = { ...(options.handlers || {}) };

  let schedulerTimer: ReturnType<typeof setInterval> | null = null;
  let cycleRunning = false;

  async function processSingleOutboxItem(
    outboxId: string,
    overrideHandlers?: WorkspaceAuthorityOutboxHandlers,
    opts?: { forceIgnoreNextRetryAt?: boolean }
  ): Promise<{
    acquired: boolean;
    outcome: 'completed' | 'retry_scheduled' | 'failed_permanent' | 'already_completed' | 'busy';
    record: AuthorityOutboxRecord | null;
  }> {
    const activeHandlers = overrideHandlers ? { ...handlers, ...overrideHandlers } : handlers;
    const lockResult = await executor.withAdvisoryLock(
      `authority_outbox:${outboxId}`,
      async () => {
        const now = new Date(nowMs());
        const nowIso = now.toISOString();
        const leaseUntilIso = new Date(nowMs() + leaseDurationMs).toISOString();

        const claimRes = await executor.query<Record<string, unknown>>(
          `UPDATE workspace_authority_outbox
           SET status = 'processing',
               lease_owner = $2,
               lease_expires_at = $3::timestamptz,
               last_attempt_at = $4::timestamptz,
               updated_at = NOW()
           WHERE id = $1
             AND (
               (status = 'pending' AND ($5::boolean = TRUE OR next_retry_at <= $4::timestamptz))
               OR (status = 'processing' AND (lease_expires_at IS NULL OR lease_expires_at < $4::timestamptz))
             )
           RETURNING *`,
          [outboxId, workerId, leaseUntilIso, nowIso, Boolean(opts?.forceIgnoreNextRetryAt)]
        );

        const claimedRow = claimRes.rows[0];
        if (!claimedRow) {
          const existingRes = await executor.query<Record<string, unknown>>(
            `SELECT * FROM workspace_authority_outbox WHERE id = $1`,
            [outboxId]
          );
          const existing = existingRes.rows[0] ? mapOutboxRow(existingRes.rows[0]) : null;
          return {
            acquired: false as const,
            outcome:
              existing?.status === 'completed' ? ('already_completed' as const) : ('busy' as const),
            record: existing,
          };
        }

        const item = mapOutboxRow(claimedRow);
        let stepResult: AuthoritySyncStepOutcome;
        try {
          if (item.operationType === 'admin_transfer_sync') {
            if (!activeHandlers.syncAdminTransfer) {
              stepResult = {
                firestoreSynced: false,
                claimsUpdated: false,
                tokensRevoked: false,
                notConfigured: true,
              };
            } else {
              stepResult = await activeHandlers.syncAdminTransfer({
                transferId: item.entityId,
                workspaceId: item.workspaceId,
                previousAdminUid: String(item.payload.previousAdminUid || item.actorUid),
                newAdminUid: String(item.payload.newAdminUid || item.targetUid),
                actorUid: item.actorUid,
              });
            }
          } else {
            if (!activeHandlers.revokeStaffExternal) {
              stepResult = {
                firestoreSynced: false,
                claimsUpdated: false,
                tokensRevoked: false,
                notConfigured: true,
              };
            } else {
              stepResult = await activeHandlers.revokeStaffExternal({
                departureId: item.entityId,
                workspaceId: item.workspaceId,
                departingStaffUid: item.targetUid,
                actorUid: item.actorUid,
                reason:
                  typeof item.payload.reason === 'string' ? item.payload.reason : undefined,
              });
            }
          }
        } catch (err) {
          const { code, message } = sanitizeOutboxErrorMessage(err);
          const errDetails =
            err instanceof ExternalAuthoritySyncError ? err.details : undefined;
          const firestoreOk = Boolean(errDetails?.firestoreSynced ?? item.firestoreSynced);
          const claimsOk = Boolean(errDetails?.claimsUpdated ?? item.claimsUpdated);
          const tokensOk = Boolean(errDetails?.tokensRevoked ?? item.tokensRevoked);
          const oldClaimsOk = Boolean(errDetails?.oldAdminClaimsUpdated ?? claimsOk);
          const newClaimsOk = Boolean(errDetails?.newAdminClaimsUpdated ?? claimsOk);
          const oldTokensOk = Boolean(errDetails?.oldAdminTokensRevoked ?? tokensOk);
          const newTokensOk = Boolean(errDetails?.newAdminTokensRevoked ?? tokensOk);

          const NON_RETRYABLE_CODES = new Set([
            'WORKSPACE_NOT_FOUND',
            'FIREBASE_NEW_ADMIN_NOT_FOUND',
            'FIREBASE_OLD_ADMIN_NOT_FOUND',
            'INVALID_ARGUMENT',
            'PERMANENT_FAILURE',
            'NOT_FOUND',
          ]);
          const explicitRetryable =
            err && typeof err === 'object' && 'retryable' in err
              ? (err as { retryable?: unknown }).retryable
              : undefined;
          const rawStatus =
            err && typeof err === 'object' && 'status' in err
              ? Number((err as { status?: unknown }).status)
              : NaN;
          const isPermanentFailure =
            explicitRetryable === false ||
            NON_RETRYABLE_CODES.has(code) ||
            (Number.isFinite(rawStatus) && (rawStatus === 400 || rawStatus === 404) && explicitRetryable !== true);

          const nextAttempts = item.attempts + 1;
          const exhausted = isPermanentFailure || nextAttempts >= (item.maxAttempts || defaultMaxAttempts);
          const nextStatus: AuthorityOutboxStatus = exhausted ? 'failed_permanent' : 'pending';
          const backoffMs = computeBoundedBackoffMs(nextAttempts, baseBackoffMs, maxBackoffMs);
          const nextRetryIso = new Date(nowMs() + backoffMs).toISOString();

          const updatedOutboxRes = await executor.query<Record<string, unknown>>(
            `UPDATE workspace_authority_outbox
             SET status = $2,
                 attempts = $3,
                 next_retry_at = $4::timestamptz,
                 lease_owner = NULL,
                 lease_expires_at = NULL,
                 firestore_synced = $5,
                 claims_updated = $6,
                 tokens_revoked = $7,
                 last_error_code = $8,
                 last_error_message = $9,
                 updated_at = NOW()
             WHERE id = $1
             RETURNING *`,
            [
              item.id,
              nextStatus,
              nextAttempts,
              nextRetryIso,
              firestoreOk,
              claimsOk,
              tokensOk,
              code,
              message,
            ]
          );

          if (item.operationType === 'admin_transfer_sync') {
            await executor.query(
              `UPDATE workspace_admin_transfers
               SET status = 'failed_recoverable',
                   firestore_sync_status = 'failed_retryable',
                   firestore_synced = $2,
                   old_admin_claims_updated = $3,
                   new_admin_claims_updated = $4,
                   old_admin_tokens_revoked = $5,
                   new_admin_tokens_revoked = $6,
                   failure_code = $7,
                   failure_detail = $8,
                   retry_count = retry_count + 1,
                   next_retry_at = $9::timestamptz,
                   last_attempt_at = NOW(),
                   lease_owner = NULL,
                   lease_expires_at = NULL,
                   updated_at = NOW()
               WHERE id = $1 AND status IN ('pg_transferred', 'firestore_sync_pending', 'failed_recoverable')`,
              [
                item.entityId,
                firestoreOk,
                oldClaimsOk,
                newClaimsOk,
                oldTokensOk,
                newTokensOk,
                code,
                message,
                nextRetryIso,
              ]
            );
            await recordOwnershipAuditEvent(executor, {
              workspaceId: item.workspaceId,
              transferId: item.entityId,
              actorUid: item.actorUid,
              previousAdminUid: String(item.payload.previousAdminUid || item.actorUid),
              newAdminUid: String(item.payload.newAdminUid || item.targetUid),
              operation: 'admin_transfer_firestore_sync_failed',
              result: 'failed',
              failureCode: code,
              details: {
                retryable: !exhausted,
                attempts: nextAttempts,
                firestoreOk,
                claimsOk,
                tokensOk,
              },
            });
          } else {
            await executor.query(
              `UPDATE workspace_staff_departures
               SET sync_status = 'failed_recoverable',
                   firestore_revoked = $2,
                   tokens_revoked = $3,
                   failure_code = $4,
                   failure_detail = $5,
                   updated_at = NOW()
               WHERE id = $1`,
              [item.entityId, firestoreOk, tokensOk, code, message]
            );
            await recordOwnershipAuditEvent(executor, {
              workspaceId: item.workspaceId,
              actorUid: item.actorUid,
              operation: 'staff_departure_external_sync_failed',
              result: 'failed',
              failureCode: code,
              details: {
                departingStaffUid: item.targetUid,
                retryable: !exhausted,
                attempts: nextAttempts,
                firestoreOk,
                claimsOk,
                tokensOk,
              },
            });
          }

          return {
            acquired: true as const,
            outcome: exhausted ? ('failed_permanent' as const) : ('retry_scheduled' as const),
            record: mapOutboxRow(updatedOutboxRes.rows[0]),
          };
        }

        // All external steps succeeded (or external integration is explicitly not configured in local PGlite mode)
        const firestoreOk = Boolean(stepResult.firestoreSynced);
        const claimsOk = Boolean(stepResult.claimsUpdated);
        const tokensOk = Boolean(stepResult.tokensRevoked);
        const completedRes = await executor.query<Record<string, unknown>>(
          `UPDATE workspace_authority_outbox
           SET status = 'completed',
               attempts = attempts + 1,
               lease_owner = NULL,
               lease_expires_at = NULL,
               firestore_synced = $2,
               claims_updated = $3,
               tokens_revoked = $4,
               last_error_code = NULL,
               last_error_message = NULL,
               completed_at = NOW(),
               updated_at = NOW()
           WHERE id = $1
           RETURNING *`,
          [item.id, firestoreOk, claimsOk, tokensOk]
        );

        if (item.operationType === 'admin_transfer_sync') {
          const fsStatus = stepResult.notConfigured ? 'not_configured' : 'synced';
          await executor.query(
            `UPDATE workspace_admin_transfers
             SET status = 'completed',
                 firestore_sync_status = $2,
                 firestore_synced = $3,
                 old_admin_claims_updated = $4,
                 new_admin_claims_updated = $5,
                 old_admin_tokens_revoked = $6,
                 new_admin_tokens_revoked = $7,
                 completed_at = NOW(),
                 failure_code = NULL,
                 failure_detail = NULL,
                 next_retry_at = NULL,
                 last_attempt_at = NOW(),
                 lease_owner = NULL,
                 lease_expires_at = NULL,
                 updated_at = NOW()
             WHERE id = $1`,
            [
              item.entityId,
              fsStatus,
              firestoreOk,
              Boolean(stepResult.oldAdminClaimsUpdated ?? claimsOk),
              Boolean(stepResult.newAdminClaimsUpdated ?? claimsOk),
              Boolean(stepResult.oldAdminTokensRevoked ?? tokensOk),
              Boolean(stepResult.newAdminTokensRevoked ?? tokensOk),
            ]
          );
          await recordOwnershipAuditEvent(executor, {
            workspaceId: item.workspaceId,
            transferId: item.entityId,
            actorUid: item.actorUid,
            previousAdminUid: String(item.payload.previousAdminUid || item.actorUid),
            newAdminUid: String(item.payload.newAdminUid || item.targetUid),
            operation: 'admin_transfer_completed',
            result: 'succeeded',
            details: {
              firestoreSyncStatus: fsStatus,
              claimsUpdated: claimsOk,
              tokensRevoked: tokensOk,
            },
          });
        } else {
          await executor.query(
            `UPDATE workspace_staff_departures
             SET sync_status = 'completed',
                 firestore_revoked = $2,
                 tokens_revoked = $3,
                 failure_code = NULL,
                 failure_detail = NULL,
                 completed_at = NOW(),
                 updated_at = NOW()
             WHERE id = $1`,
            [item.entityId, firestoreOk, tokensOk]
          );
          await recordOwnershipAuditEvent(executor, {
            workspaceId: item.workspaceId,
            actorUid: item.actorUid,
            operation: 'staff_departure_external_sync_completed',
            result: 'succeeded',
            details: {
              departingStaffUid: item.targetUid,
              firestoreRevoked: firestoreOk,
              tokensRevoked: tokensOk,
            },
          });
        }

        activeHandlers.onWorkspaceAuthorityUpdated?.(item.workspaceId);

        return {
          acquired: true as const,
          outcome: 'completed' as const,
          record: mapOutboxRow(completedRes.rows[0]),
        };
      }
    );

    if (!lockResult.acquired || !lockResult.result) {
      return {
        acquired: false,
        outcome: 'busy' as const,
        record: null,
      };
    }
    return lockResult.result;
  }

  return {
    registerHandlers(next: WorkspaceAuthorityOutboxHandlers): void {
      Object.assign(handlers, next);
    },

    processOutboxItem: processSingleOutboxItem,

    async getOutboxItem(id: string): Promise<AuthorityOutboxRecord | null> {
      const res = await executor.query<Record<string, unknown>>(
        `SELECT * FROM workspace_authority_outbox WHERE id = $1`,
        [id]
      );
      return res.rows[0] ? mapOutboxRow(res.rows[0]) : null;
    },

    async getOutboxItemByEntity(
      operationType: AuthorityOutboxOperationType,
      workspaceId: string,
      entityId: string
    ): Promise<AuthorityOutboxRecord | null> {
      const res = await executor.query<Record<string, unknown>>(
        `SELECT * FROM workspace_authority_outbox
         WHERE operation_type = $1 AND workspace_id = $2 AND entity_id = $3`,
        [operationType, workspaceId, entityId]
      );
      return res.rows[0] ? mapOutboxRow(res.rows[0]) : null;
    },

    async listDueItems(limit = 25): Promise<AuthorityOutboxRecord[]> {
      const nowIso = new Date(nowMs()).toISOString();
      const res = await executor.query<Record<string, unknown>>(
        `SELECT * FROM workspace_authority_outbox
         WHERE (status = 'pending' AND next_retry_at <= $1::timestamptz)
            OR (status = 'processing' AND (lease_expires_at IS NULL OR lease_expires_at < $1::timestamptz))
         ORDER BY next_retry_at ASC, created_at ASC
         LIMIT $2`,
        [nowIso, Math.max(1, Math.min(100, limit))]
      );
      return res.rows.map(mapOutboxRow);
    },

    async runDueRetriesOnce(
      limit = 25,
      overrideHandlers?: WorkspaceAuthorityOutboxHandlers
    ): Promise<Array<{ id: string; outcome: string }>> {
      if (cycleRunning) return [];
      cycleRunning = true;
      try {
        const due = await this.listDueItems(limit);
        const results: Array<{ id: string; outcome: string }> = [];
        for (const item of due) {
          const processed = await processSingleOutboxItem(item.id, overrideHandlers);
          results.push({ id: item.id, outcome: processed.outcome });
        }
        return results;
      } finally {
        cycleRunning = false;
      }
    },

    startBackgroundScheduler(): void {
      if (schedulerTimer) return;
      schedulerTimer = setInterval(() => {
        void this.runDueRetriesOnce().catch(() => undefined);
      }, pollIntervalMs);
      schedulerTimer.unref?.();
    },

    stopBackgroundScheduler(): void {
      if (schedulerTimer) {
        clearInterval(schedulerTimer);
        schedulerTimer = null;
      }
    },
  };
}

export type WorkspaceAuthorityOutboxService = ReturnType<
  typeof createWorkspaceAuthorityOutboxService
>;
