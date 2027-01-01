import crypto from 'node:crypto';
import { runAdvisoryLockTransaction, type PostgresExecutor } from './postgresPool.ts';
import {
  createWorkspaceLifecycleService,
  recordOwnershipAuditEvent,
  WorkspaceLifecycleError,
} from './workspaceLifecycleService.ts';
import {
  createWorkspaceAuthorityOutboxService,
  enqueueAuthorityOutboxInTx,
  type AuthoritySyncStepOutcome,
  type WorkspaceAuthorityOutboxService,
} from './workspaceAuthorityOutboxService.ts';
import { ExternalAuthoritySyncError } from './dodoBilling.ts';

export type TransferDriveType = 'my_drive' | 'shared_drive' | 'disconnected' | 'unknown';
export type TransferDriveReadinessStatus =
  | 'pending'
  | 'ready'
  | 'requires_oauth'
  | 'requires_manual_sharing'
  | 'blocked';
export type AdminTransferStatus =
  | 'initiated'
  | 'drive_readiness_checked'
  | 'pg_transferred'
  | 'firestore_sync_pending'
  | 'completed'
  | 'failed_recoverable'
  | 'cancelled'
  | 'expired';

export interface DriveReadinessReport {
  driveType: TransferDriveType;
  readinessStatus: TransferDriveReadinessStatus;
  oauthReauthorizationRequired: boolean;
  warnings: string[];
  canProceedWithRoleTransfer: boolean;
}

export interface AdminTransferRecord {
  id: string;
  workspaceId: string;
  previousAdminUid: string;
  proposedAdminUid: string;
  status: AdminTransferStatus;
  idempotencyKey: string | null;
  driveType: TransferDriveType;
  driveReadinessStatus: TransferDriveReadinessStatus;
  oauthReauthorizationRequired: boolean;
  firestoreSyncStatus: 'pending' | 'synced' | 'failed_retryable' | 'not_configured';
  firestoreSynced: boolean;
  oldAdminClaimsUpdated: boolean;
  newAdminClaimsUpdated: boolean;
  oldAdminTokensRevoked: boolean;
  newAdminTokensRevoked: boolean;
  nextRetryAt: string | null;
  lastAttemptAt: string | null;
  initiatedByUid: string;
  confirmTokenExpiresAt: string | null;
  confirmedAt: string | null;
  completedAt: string | null;
  failureCode: string | null;
  failureDetail: string | null;
  retryCount: number;
  createdAt: string;
  updatedAt: string;
}

export interface AdminTransferReadinessResult {
  workspaceId: string;
  callerUid: string;
  proposedAdminUid: string;
  proposedAdminEmail: string;
  proposedAdminName: string;
  eligible: boolean;
  blockers: string[];
  drive: DriveReadinessReport;
  activeTransferId: string | null;
}

export type DriveReadinessInspector = (params: {
  workspaceId: string;
  currentAdminUid: string;
  proposedAdminUid: string;
}) => Promise<DriveReadinessReport>;

export type FirestoreTransferSyncAdapter = (params: {
  transferId: string;
  workspaceId: string;
  previousAdminUid: string;
  newAdminUid: string;
}) => Promise<Partial<AuthoritySyncStepOutcome> | void>;

export class AdminTransferError extends WorkspaceLifecycleError {
  constructor(status: number, code: string, message: string) {
    super(status, code, message);
    this.name = 'AdminTransferError';
  }
}

const RECENT_AUTH_MAX_AGE_MS = 15 * 60 * 1000;
const CONFIRM_TOKEN_TTL_MS = 15 * 60 * 1000;

export function hashConfirmToken(token: string): string {
  return crypto.createHash('sha256').update(`veylo_admin_tx_v1:${token.trim()}`).digest('hex');
}

function timingSafeHexEqual(a: string, b: string): boolean {
  const bufA = Buffer.from(a, 'utf8');
  const bufB = Buffer.from(b, 'utf8');
  if (bufA.length !== bufB.length) return false;
  return crypto.timingSafeEqual(bufA, bufB);
}

function mapTransferRow(row: Record<string, unknown>): AdminTransferRecord {
  return {
    id: String(row.id),
    workspaceId: String(row.workspace_id),
    previousAdminUid: String(row.previous_admin_uid),
    proposedAdminUid: String(row.proposed_admin_uid),
    status: String(row.status) as AdminTransferStatus,
    idempotencyKey: row.idempotency_key ? String(row.idempotency_key) : null,
    driveType: String(row.drive_type || 'unknown') as TransferDriveType,
    driveReadinessStatus: String(row.drive_readiness_status || 'pending') as TransferDriveReadinessStatus,
    oauthReauthorizationRequired: Boolean(row.oauth_reauthorization_required),
    firestoreSyncStatus: String(row.firestore_sync_status || 'pending') as AdminTransferRecord['firestoreSyncStatus'],
    firestoreSynced: Boolean(row.firestore_synced),
    oldAdminClaimsUpdated: Boolean(row.old_admin_claims_updated),
    newAdminClaimsUpdated: Boolean(row.new_admin_claims_updated),
    oldAdminTokensRevoked: Boolean(row.old_admin_tokens_revoked),
    newAdminTokensRevoked: Boolean(row.new_admin_tokens_revoked),
    nextRetryAt: row.next_retry_at ? new Date(String(row.next_retry_at)).toISOString() : null,
    lastAttemptAt: row.last_attempt_at ? new Date(String(row.last_attempt_at)).toISOString() : null,
    initiatedByUid: String(row.initiated_by_uid),
    confirmTokenExpiresAt: row.confirm_token_expires_at
      ? new Date(String(row.confirm_token_expires_at)).toISOString()
      : null,
    confirmedAt: row.confirmed_at ? new Date(String(row.confirmed_at)).toISOString() : null,
    completedAt: row.completed_at ? new Date(String(row.completed_at)).toISOString() : null,
    failureCode: row.failure_code ? String(row.failure_code) : null,
    failureDetail: row.failure_detail ? String(row.failure_detail) : null,
    retryCount: Number(row.retry_count || 0),
    createdAt: new Date(String(row.created_at)).toISOString(),
    updatedAt: new Date(String(row.updated_at)).toISOString(),
  };
}

export function validateVerifiedAuthTime(
  verifiedAuthTimeSec: number | null | undefined,
  nowMs: number = Date.now()
): { valid: boolean; reason?: 'MISSING_AUTH_TIME' | 'INVALID_AUTH_TIME' | 'FUTURE_AUTH_TIME' | 'STALE_AUTH_TIME' } {
  if (verifiedAuthTimeSec === null || verifiedAuthTimeSec === undefined) {
    return { valid: false, reason: 'MISSING_AUTH_TIME' };
  }
  if (
    typeof verifiedAuthTimeSec !== 'number' ||
    !Number.isFinite(verifiedAuthTimeSec) ||
    verifiedAuthTimeSec <= 0
  ) {
    return { valid: false, reason: 'INVALID_AUTH_TIME' };
  }
  const authMs = verifiedAuthTimeSec * 1000;
  if (authMs > nowMs + 60_000) {
    return { valid: false, reason: 'FUTURE_AUTH_TIME' };
  }
  if (nowMs - authMs > RECENT_AUTH_MAX_AGE_MS) {
    return { valid: false, reason: 'STALE_AUTH_TIME' };
  }
  return { valid: true };
}

export async function defaultDriveReadinessInspector(
  executor: PostgresExecutor,
  params: { workspaceId: string; currentAdminUid: string; proposedAdminUid: string }
): Promise<DriveReadinessReport> {
  let conn: Record<string, unknown> | undefined;
  try {
    // Uses ONLY verified Migration 004 columns on workspace_drive_connections.
    const connRes = await executor.query<Record<string, unknown>>(
      `SELECT connection_status, google_account_id, root_folder_id,
              workspace_root_folder_id, members_folder_id,
              connected_by_user_id, verified_at, last_error
       FROM workspace_drive_connections
       WHERE workspace_id = $1`,
      [params.workspaceId]
    );
    conn = connRes.rows[0];
  } catch (err) {
    const errCode =
      err && typeof err === 'object' && 'code' in err ? String((err as { code?: unknown }).code || '') : 'DB_ERROR';
    const rawMsg = err instanceof Error ? err.message : String(err);
    console.error('[admin-transfer] Drive readiness DB query failed:', {
      workspaceId: params.workspaceId,
      code: errCode,
      message: rawMsg.replace(/Bearer\s+\S+/gi, 'Bearer [REDACTED]').slice(0, 200),
    });
    throw new AdminTransferError(
      503,
      'DRIVE_READINESS_DB_ERROR',
      'Unable to verify Google Drive connection readiness from PostgreSQL right now. Please retry.'
    );
  }

  const status = conn ? String(conn.connection_status || '').trim().toLowerCase() : '';
  if (!conn || !status || status === 'disconnected') {
    return {
      driveType: 'disconnected',
      readinessStatus: 'ready',
      oauthReauthorizationRequired: false,
      warnings: ['No Google Drive is currently connected. The new Admin can connect Google Drive after transfer.'],
      canProceedWithRoleTransfer: true,
    };
  }

  const hasRootFolder = Boolean(
    (conn.root_folder_id && String(conn.root_folder_id).trim()) ||
      (conn.workspace_root_folder_id && String(conn.workspace_root_folder_id).trim())
  );
  const warnings: string[] = [
    'Migration 004 connection metadata does not distinguish Google Shared Drives from My Drive. Confirm Drive type via Google OAuth before removing the previous Admin\'s Drive access.',
  ];
  if (status !== 'connected' && status !== 'ready') {
    warnings.push(
      `Current Google Drive connection status is "${status}". Reconnect and verify Drive health after transfer.`
    );
  }
  if (!hasRootFolder) {
    warnings.push('No canonical workspace root folder ID is currently recorded in PostgreSQL.');
  }

  return {
    driveType: hasRootFolder ? 'my_drive' : 'unknown',
    readinessStatus: hasRootFolder ? 'requires_manual_sharing' : 'requires_oauth',
    oauthReauthorizationRequired: true,
    warnings,
    canProceedWithRoleTransfer: true,
  };
}

function normalizeSyncAdapterOutcome(
  raw: Partial<AuthoritySyncStepOutcome> | void
): AuthoritySyncStepOutcome {
  if (!raw) {
    return {
      firestoreSynced: true,
      claimsUpdated: true,
      tokensRevoked: true,
      oldAdminClaimsUpdated: true,
      newAdminClaimsUpdated: true,
      oldAdminTokensRevoked: true,
      newAdminTokensRevoked: true,
    };
  }
  const firestoreSynced = raw.firestoreSynced ?? true;
  const oldClaims = raw.oldAdminClaimsUpdated ?? raw.claimsUpdated ?? true;
  const newClaims = raw.newAdminClaimsUpdated ?? raw.claimsUpdated ?? true;
  const oldTokens = raw.oldAdminTokensRevoked ?? raw.tokensRevoked ?? true;
  const newTokens = raw.newAdminTokensRevoked ?? raw.tokensRevoked ?? true;
  const claimsUpdated = oldClaims && newClaims;
  const tokensRevoked = oldTokens && newTokens;
  if (!raw.notConfigured && (!firestoreSynced || !claimsUpdated || !tokensRevoked)) {
    throw new ExternalAuthoritySyncError(
      !firestoreSynced
        ? 'FIRESTORE_SYNC_INCOMPLETE'
        : !claimsUpdated
          ? 'FIREBASE_CLAIMS_UPDATE_FAILED'
          : 'FIREBASE_TOKEN_REVOCATION_FAILED',
      'External Firestore/Firebase authority synchronization did not complete all required steps.',
      {
        firestoreSynced,
        oldAdminClaimsUpdated: oldClaims,
        newAdminClaimsUpdated: newClaims,
        oldAdminTokensRevoked: oldTokens,
        newAdminTokensRevoked: newTokens,
        claimsUpdated,
        tokensRevoked,
        failedStep: !firestoreSynced
          ? 'firestore_sync'
          : !claimsUpdated
            ? 'custom_claims'
            : 'revoke_refresh_tokens',
      }
    );
  }
  return {
    firestoreSynced,
    claimsUpdated,
    tokensRevoked,
    oldAdminClaimsUpdated: oldClaims,
    newAdminClaimsUpdated: newClaims,
    oldAdminTokensRevoked: oldTokens,
    newAdminTokensRevoked: newTokens,
    ...(raw.notConfigured ? { notConfigured: true } : {}),
  };
}

export function createAdminTransferService(
  executor: PostgresExecutor,
  deps?: { outboxService?: WorkspaceAuthorityOutboxService }
) {
  const lifecycle = createWorkspaceLifecycleService(executor);
  const outbox = deps?.outboxService ?? createWorkspaceAuthorityOutboxService(executor);

  async function runFirestoreSyncStep(params: {
    transferId: string;
    workspaceId: string;
    previousAdminUid: string;
    newAdminUid: string;
    outboxId: string;
    syncFirestoreFn?: FirestoreTransferSyncAdapter;
    useRegisteredOutboxHandler?: boolean;
  }): Promise<AdminTransferRecord> {
    if (params.syncFirestoreFn) {
      const adapterFn = params.syncFirestoreFn;
      await outbox.processOutboxItem(
        params.outboxId,
        {
          syncAdminTransfer: async ({ transferId, workspaceId, previousAdminUid, newAdminUid }) => {
            const res = await adapterFn({
              transferId,
              workspaceId,
              previousAdminUid,
              newAdminUid,
            });
            return normalizeSyncAdapterOutcome(res);
          },
        },
        { forceIgnoreNextRetryAt: true }
      );
    } else if (params.useRegisteredOutboxHandler) {
      await outbox.processOutboxItem(params.outboxId, undefined, {
        forceIgnoreNextRetryAt: true,
      });
    } else {
      // No external Firestore handler configured (local PGlite unit test without Firestore)
      await outbox.processOutboxItem(
        params.outboxId,
        {
          syncAdminTransfer: async () => ({
            firestoreSynced: false,
            claimsUpdated: false,
            tokensRevoked: false,
            notConfigured: true,
          }),
        },
        { forceIgnoreNextRetryAt: true }
      );
    }

    const latestRes = await executor.query<Record<string, unknown>>(
      `SELECT * FROM workspace_admin_transfers WHERE id = $1 AND workspace_id = $2`,
      [params.transferId, params.workspaceId]
    );
    return mapTransferRow(latestRes.rows[0]);
  }

  return {
    /**
     * Authoritative dual-state check used by API middleware to fail closed whenever a confirmed
     * admin transfer has not finished synchronizing Firestore/Firebase claims.
     */
    async getWorkspaceTransferAuthorityState(workspaceId: string): Promise<{
      hasPendingSyncTransfer: boolean;
      pendingTransfer: AdminTransferRecord | null;
    }> {
      const res = await executor.query<Record<string, unknown>>(
        `SELECT * FROM workspace_admin_transfers
         WHERE workspace_id = $1
           AND status IN ('pg_transferred', 'firestore_sync_pending', 'failed_recoverable')
         ORDER BY created_at DESC
         LIMIT 1`,
        [workspaceId]
      );
      if (!res.rows[0]) {
        return { hasPendingSyncTransfer: false, pendingTransfer: null };
      }
      return {
        hasPendingSyncTransfer: true,
        pendingTransfer: mapTransferRow(res.rows[0]),
      };
    },

    async checkReadiness(input: {
      workspaceId: string;
      callerUid: string;
      proposedAdminUid: string;
      driveInspector?: DriveReadinessInspector;
    }): Promise<AdminTransferReadinessResult> {
      const { workspaceId, callerUid, proposedAdminUid } = input;
      await lifecycle.assertActiveMember(workspaceId, callerUid, { requireAdmin: true });

      const blockers: string[] = [];
      if (!proposedAdminUid || proposedAdminUid === callerUid) {
        blockers.push('Select a different active Company Staff member as the new Company Admin.');
      }

      const targetMem = proposedAdminUid
        ? await lifecycle.getMembership(workspaceId, proposedAdminUid)
        : null;
      if (!targetMem || targetMem.status !== 'active' || targetMem.role !== 'company_staff') {
        blockers.push('The target user must be an active Company Staff member of this exact workspace.');
      }

      const targetAccount = proposedAdminUid ? await lifecycle.getAccount(proposedAdminUid) : null;
      if (targetAccount && !targetAccount.emailVerified) {
        blockers.push('The target Staff member must verify their email address before becoming Company Admin.');
      }

      const activeTxRes = await executor.query<{ id: string }>(
        `SELECT id FROM workspace_admin_transfers
         WHERE workspace_id = $1
           AND status IN ('initiated', 'drive_readiness_checked', 'pg_transferred', 'firestore_sync_pending', 'failed_recoverable')
         LIMIT 1`,
        [workspaceId]
      );
      const activeTransferId = activeTxRes.rows[0]?.id ?? null;
      if (activeTransferId) {
        blockers.push('Another Company Admin transfer is currently active for this workspace.');
      }

      const inspector =
        input.driveInspector ??
        ((params) => defaultDriveReadinessInspector(executor, params));
      const drive = await inspector({ workspaceId, currentAdminUid: callerUid, proposedAdminUid });
      if (!drive.canProceedWithRoleTransfer) {
        blockers.push('Google Drive readiness checks must pass before transferring Company Admin ownership.');
      }

      return {
        workspaceId,
        callerUid,
        proposedAdminUid,
        proposedAdminEmail: targetMem?.email ?? '',
        proposedAdminName: targetMem?.displayName ?? '',
        eligible: blockers.length === 0,
        blockers,
        drive,
        activeTransferId,
      };
    },

    async initiateTransfer(input: {
      workspaceId: string;
      callerUid: string;
      proposedAdminUid: string;
      /** Cryptographically verified Firebase ID token auth_time claim (Unix epoch seconds). */
      verifiedAuthTimeSec: number | null | undefined;
      idempotencyKey?: string | null;
      driveInspector?: DriveReadinessInspector;
      nowMs?: number;
    }): Promise<{ transfer: AdminTransferRecord; confirmToken: string; readiness: AdminTransferReadinessResult }> {
      const { workspaceId, callerUid, proposedAdminUid } = input;
      await lifecycle.assertActiveMember(workspaceId, callerUid, { requireAdmin: true });

      const authCheck = validateVerifiedAuthTime(input.verifiedAuthTimeSec, input.nowMs);
      if (!authCheck.valid) {
        await recordOwnershipAuditEvent(executor, {
          workspaceId,
          actorUid: callerUid,
          previousAdminUid: callerUid,
          newAdminUid: proposedAdminUid,
          operation: 'admin_transfer_initiate_blocked',
          result: 'blocked',
          failureCode: 'STEP_UP_AUTH_REQUIRED',
          details: { reason: authCheck.reason || 'INVALID_AUTH_TIME' },
        });
        throw new AdminTransferError(
          403,
          'STEP_UP_AUTH_REQUIRED',
          'Please re-authenticate within the last 15 minutes before transferring Company Admin ownership.'
        );
      }

      const idempotencyKey = input.idempotencyKey ? String(input.idempotencyKey).trim().slice(0, 120) : null;

      if (idempotencyKey) {
        const existingIdem = await executor.query<Record<string, unknown>>(
          `SELECT * FROM workspace_admin_transfers
           WHERE workspace_id = $1 AND idempotency_key = $2`,
          [workspaceId, idempotencyKey]
        );
        if (existingIdem.rows[0]) {
          const readiness = await this.checkReadiness({
            workspaceId,
            callerUid,
            proposedAdminUid,
            driveInspector: input.driveInspector,
          });
          // Never re-expose plaintext confirm token on idempotent replay; caller uses original token
          return { transfer: mapTransferRow(existingIdem.rows[0]), confirmToken: '', readiness };
        }
      }

      const readiness = await this.checkReadiness({
        workspaceId,
        callerUid,
        proposedAdminUid,
        driveInspector: input.driveInspector,
      });
      if (!readiness.eligible) {
        throw new AdminTransferError(
          409,
          'TRANSFER_NOT_READY',
          readiness.blockers[0] || 'Transfer readiness checks failed.'
        );
      }

      const transferId = `tx_${Date.now()}_${crypto.randomBytes(6).toString('hex')}`;
      const confirmToken = crypto.randomBytes(24).toString('base64url');
      const tokenHash = hashConfirmToken(confirmToken);
      const tokenExpiresAt = new Date(Date.now() + CONFIRM_TOKEN_TTL_MS).toISOString();

      const inserted = await executor.query<Record<string, unknown>>(
        `INSERT INTO workspace_admin_transfers (
           id, workspace_id, previous_admin_uid, proposed_admin_uid, status,
           confirm_token_hash, confirm_token_expires_at, idempotency_key,
           drive_type, drive_readiness_status, oauth_reauthorization_required,
           firestore_sync_status, initiated_by_uid
         ) VALUES (
           $1, $2, $3, $4, 'drive_readiness_checked',
           $5, $6::timestamptz, $7,
           $8, $9, $10,
           'pending', $3
         )
         RETURNING *`,
        [
          transferId,
          workspaceId,
          callerUid,
          proposedAdminUid,
          tokenHash,
          tokenExpiresAt,
          idempotencyKey,
          readiness.drive.driveType,
          readiness.drive.readinessStatus,
          readiness.drive.oauthReauthorizationRequired,
        ]
      );

      await recordOwnershipAuditEvent(executor, {
        workspaceId,
        transferId,
        actorUid: callerUid,
        previousAdminUid: callerUid,
        newAdminUid: proposedAdminUid,
        operation: 'admin_transfer_initiated',
        result: 'pending',
        details: {
          driveType: readiness.drive.driveType,
          driveReadinessStatus: readiness.drive.readinessStatus,
          oauthReauthorizationRequired: readiness.drive.oauthReauthorizationRequired,
        },
      });

      return {
        transfer: mapTransferRow(inserted.rows[0]),
        confirmToken,
        readiness,
      };
    },

    async confirmTransfer(input: {
      workspaceId: string;
      callerUid: string;
      transferId: string;
      confirmToken: string;
      syncFirestoreFn?: FirestoreTransferSyncAdapter;
      useRegisteredOutboxHandler?: boolean;
    }): Promise<AdminTransferRecord> {
      const { workspaceId, callerUid, transferId, confirmToken } = input;
      if (!confirmToken || !confirmToken.trim()) {
        throw new AdminTransferError(400, 'CONFIRM_TOKEN_REQUIRED', 'Confirmation token is required.');
      }

      const lockOutcome = await runAdvisoryLockTransaction(
        executor,
        `ws_admin_transfer:${workspaceId}`,
        async (tx) => {
          const txRes = await tx.query<Record<string, unknown>>(
            `SELECT * FROM workspace_admin_transfers WHERE id = $1 AND workspace_id = $2`,
            [transferId, workspaceId]
          );
          const row = txRes.rows[0];
          if (!row) {
            throw new AdminTransferError(404, 'TRANSFER_NOT_FOUND', 'Ownership transfer request not found.');
          }
          const previousAdminUid = String(row.previous_admin_uid);
          const proposedAdminUid = String(row.proposed_admin_uid);
          if (callerUid !== previousAdminUid) {
            throw new AdminTransferError(
              403,
              'TRANSFER_CALLER_MISMATCH',
              'Forbidden: only the initiating Company Admin may confirm this transfer.'
            );
          }
          if (row.confirm_token_used_at) {
            throw new AdminTransferError(409, 'TOKEN_ALREADY_USED', 'This confirmation token has already been used.');
          }
          const status = String(row.status) as AdminTransferStatus;
          if (status !== 'initiated' && status !== 'drive_readiness_checked') {
            throw new AdminTransferError(
              409,
              'TRANSFER_INVALID_STATE',
              `Transfer cannot be confirmed in state "${status}".`
            );
          }
          const expiresMs = row.confirm_token_expires_at
            ? new Date(String(row.confirm_token_expires_at)).getTime()
            : 0;
          if (!expiresMs || expiresMs <= Date.now()) {
            await tx.query(
              `UPDATE workspace_admin_transfers SET status = 'expired', updated_at = NOW() WHERE id = $1`,
              [transferId]
            );
            throw new AdminTransferError(410, 'TOKEN_EXPIRED', 'Confirmation token has expired. Initiate a new transfer.');
          }

          const expectedHash = String(row.confirm_token_hash || '');
          const providedHash = hashConfirmToken(confirmToken);
          if (!expectedHash || !timingSafeHexEqual(expectedHash, providedHash)) {
            await recordOwnershipAuditEvent(tx, {
              workspaceId,
              transferId,
              actorUid: callerUid,
              previousAdminUid,
              newAdminUid: proposedAdminUid,
              operation: 'admin_transfer_confirm_blocked',
              result: 'blocked',
              failureCode: 'INVALID_CONFIRM_TOKEN',
            });
            throw new AdminTransferError(403, 'INVALID_CONFIRM_TOKEN', 'Invalid confirmation token.');
          }

          // Re-validate BOTH members inside the atomic PG transaction
          const oldAdminMem = await tx.query<Record<string, unknown>>(
            `SELECT role, status FROM workspace_memberships WHERE workspace_id = $1 AND user_id = $2`,
            [workspaceId, previousAdminUid]
          );
          if (
            !oldAdminMem.rows[0] ||
            String(oldAdminMem.rows[0].role) !== 'company_admin' ||
            String(oldAdminMem.rows[0].status) !== 'active'
          ) {
            throw new AdminTransferError(
              403,
              'COMPANY_ADMIN_REQUIRED',
              'Caller is no longer the active Company Admin for this workspace.'
            );
          }

          const newAdminMem = await tx.query<Record<string, unknown>>(
            `SELECT role, status FROM workspace_memberships WHERE workspace_id = $1 AND user_id = $2`,
            [workspaceId, proposedAdminUid]
          );
          if (
            !newAdminMem.rows[0] ||
            String(newAdminMem.rows[0].role) !== 'company_staff' ||
            String(newAdminMem.rows[0].status) !== 'active'
          ) {
            throw new AdminTransferError(
              409,
              'TARGET_NOT_ACTIVE_STAFF',
              'The target user is no longer an active Company Staff member of this workspace.'
            );
          }

          // Step 1: Demote old Admin FIRST to satisfy idx_ws_memberships_single_active_admin
          await tx.query(
            `UPDATE workspace_memberships
             SET role = 'company_staff', updated_at = NOW()
             WHERE workspace_id = $1 AND user_id = $2`,
            [workspaceId, previousAdminUid]
          );

          // Step 2: Promote new Admin
          await tx.query(
            `UPDATE workspace_memberships
             SET role = 'company_admin', updated_at = NOW()
             WHERE workspace_id = $1 AND user_id = $2`,
            [workspaceId, proposedAdminUid]
          );

          // Step 3: Update canonical workspace record admin pointer
          await tx.query(
            `UPDATE workspace_records
             SET company_admin_uid = $2, updated_at = NOW()
             WHERE workspace_id = $1`,
            [workspaceId, proposedAdminUid]
          );

          // Step 4: Update account_type WITHOUT EVER touching is_platform_super_admin
          await tx.query(
            `UPDATE workspace_accounts
             SET account_type = 'company_admin', updated_at = NOW()
             WHERE uid = $1`,
            [proposedAdminUid]
          );
          const otherAdminCount = await tx.query<{ c: string }>(
            `SELECT COUNT(*)::text AS c FROM workspace_memberships
             WHERE user_id = $1 AND role = 'company_admin' AND status = 'active'`,
            [previousAdminUid]
          );
          if (Number(otherAdminCount.rows[0]?.c || 0) === 0) {
            await tx.query(
              `UPDATE workspace_accounts
               SET account_type = 'company_member', updated_at = NOW()
               WHERE uid = $1`,
              [previousAdminUid]
            );
          }

          // Step 5: Consume token & durably enqueue external sync in the SAME PG transaction
          await tx.query(
            `UPDATE workspace_admin_transfers
             SET status = 'firestore_sync_pending',
                 confirm_token_used_at = NOW(),
                 confirmed_at = NOW(),
                 updated_at = NOW()
             WHERE id = $1`,
            [transferId]
          );

          const outboxItem = await enqueueAuthorityOutboxInTx(tx, {
            operationType: 'admin_transfer_sync',
            workspaceId,
            entityId: transferId,
            actorUid: callerUid,
            targetUid: proposedAdminUid,
            payload: {
              transferId,
              workspaceId,
              previousAdminUid,
              newAdminUid: proposedAdminUid,
            },
          });

          await recordOwnershipAuditEvent(tx, {
            workspaceId,
            transferId,
            actorUid: callerUid,
            previousAdminUid,
            newAdminUid: proposedAdminUid,
            operation: 'admin_transfer_pg_committed',
            result: 'succeeded',
          });

          return { previousAdminUid, proposedAdminUid, outboxId: outboxItem.id };
        }
      );

      if (!lockOutcome.acquired || !lockOutcome.result) {
        throw new AdminTransferError(
          409,
          'TRANSFER_BUSY',
          'Another ownership transfer operation is currently in progress. Please retry.'
        );
      }

      // Run external Firestore + Firebase Auth sync through the durable outbox item
      return runFirestoreSyncStep({
        transferId,
        workspaceId,
        previousAdminUid: lockOutcome.result.previousAdminUid,
        newAdminUid: lockOutcome.result.proposedAdminUid,
        outboxId: lockOutcome.result.outboxId,
        syncFirestoreFn: input.syncFirestoreFn,
        useRegisteredOutboxHandler: input.useRegisteredOutboxHandler ?? Boolean(deps?.outboxService),
      });
    },

    async retryFirestoreSync(input: {
      workspaceId: string;
      callerUid: string;
      transferId: string;
      syncFirestoreFn?: FirestoreTransferSyncAdapter;
      useRegisteredOutboxHandler?: boolean;
    }): Promise<AdminTransferRecord> {
      const txRes = await executor.query<Record<string, unknown>>(
        `SELECT * FROM workspace_admin_transfers WHERE id = $1 AND workspace_id = $2`,
        [input.transferId, input.workspaceId]
      );
      const row = txRes.rows[0];
      if (!row) {
        throw new AdminTransferError(404, 'TRANSFER_NOT_FOUND', 'Transfer record not found.');
      }
      const previousAdminUid = String(row.previous_admin_uid);
      const newAdminUid = String(row.proposed_admin_uid);
      if (input.callerUid !== newAdminUid && input.callerUid !== previousAdminUid) {
        throw new AdminTransferError(403, 'FORBIDDEN', 'Only transfer participants may retry Firestore sync.');
      }
      const status = String(row.status) as AdminTransferStatus;
      if (
        status !== 'failed_recoverable' &&
        status !== 'firestore_sync_pending' &&
        status !== 'pg_transferred'
      ) {
        return mapTransferRow(row);
      }

      let outboxItem = await outbox.getOutboxItemByEntity(
        'admin_transfer_sync',
        input.workspaceId,
        input.transferId
      );
      if (!outboxItem) {
        outboxItem = await enqueueAuthorityOutboxInTx(executor, {
          operationType: 'admin_transfer_sync',
          workspaceId: input.workspaceId,
          entityId: input.transferId,
          actorUid: previousAdminUid,
          targetUid: newAdminUid,
          payload: {
            transferId: input.transferId,
            workspaceId: input.workspaceId,
            previousAdminUid,
            newAdminUid,
          },
        });
      }

      return runFirestoreSyncStep({
        transferId: input.transferId,
        workspaceId: input.workspaceId,
        previousAdminUid,
        newAdminUid,
        outboxId: outboxItem.id,
        syncFirestoreFn: input.syncFirestoreFn,
        useRegisteredOutboxHandler:
          input.useRegisteredOutboxHandler ?? (Boolean(deps?.outboxService) && !input.syncFirestoreFn),
      });
    },

    async cancelTransfer(input: {
      workspaceId: string;
      callerUid: string;
      transferId: string;
    }): Promise<AdminTransferRecord> {
      await lifecycle.assertActiveMember(input.workspaceId, input.callerUid, { requireAdmin: true });
      const updated = await executor.query<Record<string, unknown>>(
        `UPDATE workspace_admin_transfers
         SET status = 'cancelled',
             confirm_token_expires_at = NULL,
             updated_at = NOW()
         WHERE id = $1
           AND workspace_id = $2
           AND status IN ('initiated', 'drive_readiness_checked')
         RETURNING *`,
        [input.transferId, input.workspaceId]
      );
      if (!updated.rows[0]) {
        throw new AdminTransferError(409, 'CANNOT_CANCEL_TRANSFER', 'Transfer cannot be cancelled in its current state.');
      }
      await recordOwnershipAuditEvent(executor, {
        workspaceId: input.workspaceId,
        transferId: input.transferId,
        actorUid: input.callerUid,
        operation: 'admin_transfer_cancelled',
        result: 'succeeded',
      });
      return mapTransferRow(updated.rows[0]);
    },

    async getTransferStatus(input: {
      workspaceId: string;
      callerUid: string;
      transferId: string;
    }): Promise<AdminTransferRecord> {
      const txRes = await executor.query<Record<string, unknown>>(
        `SELECT * FROM workspace_admin_transfers WHERE id = $1 AND workspace_id = $2`,
        [input.transferId, input.workspaceId]
      );
      const row = txRes.rows[0];
      if (!row) {
        throw new AdminTransferError(404, 'TRANSFER_NOT_FOUND', 'Transfer record not found.');
      }
      const prev = String(row.previous_admin_uid);
      const next = String(row.proposed_admin_uid);
      if (input.callerUid !== prev && input.callerUid !== next) {
        await lifecycle.assertActiveMember(input.workspaceId, input.callerUid, { requireAdmin: true });
      }
      return mapTransferRow(row);
    },
  };
}

export type AdminTransferService = ReturnType<typeof createAdminTransferService>;
