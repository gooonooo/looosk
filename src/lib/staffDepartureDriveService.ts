import crypto from 'node:crypto';
import { runAdvisoryLockTransaction, type PostgresExecutor } from './postgresPool.ts';
import {
  createDriveHandoverService,
  type DriveHandoverDriveType,
  type DriveHandoverMigration,
} from './driveHandoverService.ts';
import {
  createWorkspaceLifecycleService,
  recordOwnershipAuditEvent,
  WorkspaceLifecycleError,
  type WorkspaceMembershipRecord,
} from './workspaceLifecycleService.ts';
import {
  createWorkspaceAuthorityOutboxService,
  enqueueAuthorityOutboxInTx,
  type AuthoritySyncStepOutcome,
  type WorkspaceAuthorityOutboxService,
} from './workspaceAuthorityOutboxService.ts';
import { ExternalAuthoritySyncError } from './dodoBilling.ts';

export interface MemberDriveFileClassification {
  driveId: string;
  name: string;
  ownerCategory: 'company_or_shared' | 'employee_owned';
  requiresHandover: boolean;
}

export interface MemberDriveInspectionResult {
  memberFolderId: string | null;
  driveType: DriveHandoverDriveType;
  totalFiles: number;
  employeeOwnedFiles: number;
  companyOrSharedFiles: number;
  handoverRequired: boolean;
  files: MemberDriveFileClassification[];
}

export type MemberDriveInspector = (params: {
  workspaceId: string;
  departingStaffUid: string;
}) => Promise<MemberDriveInspectionResult>;

export type StaffExternalRevokeAdapter = (params: {
  departureId: string;
  workspaceId: string;
  departingStaffUid: string;
  actorUid: string;
  reason?: string;
}) => Promise<Partial<AuthoritySyncStepOutcome> | void>;

export class StaffDepartureError extends WorkspaceLifecycleError {
  constructor(status: number, code: string, message: string) {
    super(status, code, message);
    this.name = 'StaffDepartureError';
  }
}

export async function defaultMemberDriveInspector(
  executor: PostgresExecutor,
  params: { workspaceId: string; departingStaffUid: string }
): Promise<MemberDriveInspectionResult> {
  let connRow: Record<string, unknown> | undefined;
  let folderRow: Record<string, unknown> | undefined;
  let fileRows: Record<string, unknown>[] = [];
  try {
    // Uses ONLY verified Migration 004/007 columns.
    const [connRes, folderRes, filesRes] = await Promise.all([
      executor.query<Record<string, unknown>>(
        `SELECT connection_status, google_account_id, root_folder_id
         FROM workspace_drive_connections
         WHERE workspace_id = $1
         LIMIT 1`,
        [params.workspaceId]
      ),
      executor.query<Record<string, unknown>>(
        `SELECT member_root_folder_id, crm_folder_id, imports_folder_id,
                attachments_folder_id, exports_folder_id, documents_folder_id,
                other_collections_folder_id, provision_status, access_status
         FROM workspace_member_drive_folders
         WHERE workspace_id = $1 AND user_id = $2
         LIMIT 1`,
        [params.workspaceId, params.departingStaffUid]
      ),
      executor.query<Record<string, unknown>>(
        `SELECT drive_file_id, original_filename, is_shared
         FROM workspace_drive_files
         WHERE workspace_id = $1 AND owner_uid = $2
         ORDER BY created_at ASC`,
        [params.workspaceId, params.departingStaffUid]
      ),
    ]);
    connRow = connRes.rows[0];
    folderRow = folderRes.rows[0];
    fileRows = filesRes.rows;
  } catch (err) {
    const errCode =
      err && typeof err === 'object' && 'code' in err ? String((err as { code?: unknown }).code || '') : 'DB_ERROR';
    const rawMsg = err instanceof Error ? err.message : String(err);
    console.error('[staff-departure] Member Drive inspection DB query failed:', {
      workspaceId: params.workspaceId,
      departingStaffUid: params.departingStaffUid,
      code: errCode,
      message: rawMsg.replace(/Bearer\s+\S+/gi, 'Bearer [REDACTED]').slice(0, 200),
    });
    throw new StaffDepartureError(
      503,
      'MEMBER_DRIVE_INSPECTION_FAILED',
      'Unable to inspect the departing member\'s Google Drive folder metadata in PostgreSQL. Aborting instead of assuming no handover is required.'
    );
  }

  const connStatus = connRow ? String(connRow.connection_status || '').trim().toLowerCase() : '';
  const memberFolderId = folderRow?.member_root_folder_id
    ? String(folderRow.member_root_folder_id)
    : null;

  const files: MemberDriveFileClassification[] = fileRows.map((row) => {
    const isShared = Boolean(row.is_shared);
    return {
      driveId: String(row.drive_file_id || ''),
      name: String(row.original_filename || ''),
      ownerCategory: isShared ? 'company_or_shared' : 'employee_owned',
      requiresHandover: !isShared,
    };
  });
  const employeeOwnedFiles = files.filter((f) => f.ownerCategory === 'employee_owned').length;
  const companyOrSharedFiles = files.length - employeeOwnedFiles;

  // Never assume no handover is needed if an active Drive connection and member folder exist
  // unless Drive contents are confirmed empty via live inspection; mark required conservatively.
  const hasActiveDrive = Boolean(connRow && connStatus && connStatus !== 'disconnected');
  const handoverRequired = employeeOwnedFiles > 0 || (hasActiveDrive && Boolean(memberFolderId));

  return {
    memberFolderId,
    driveType: hasActiveDrive ? 'unknown' : 'unknown',
    totalFiles: files.length,
    employeeOwnedFiles,
    companyOrSharedFiles,
    handoverRequired,
    files,
  };
}

function normalizeRevokeOutcome(
  raw: Partial<AuthoritySyncStepOutcome> | void
): AuthoritySyncStepOutcome {
  if (!raw) {
    return {
      firestoreSynced: true,
      claimsUpdated: true,
      tokensRevoked: true,
    };
  }
  const firestoreSynced = raw.firestoreSynced ?? true;
  const claimsUpdated = raw.claimsUpdated ?? true;
  const tokensRevoked = raw.tokensRevoked ?? true;
  if (!raw.notConfigured && (!firestoreSynced || !tokensRevoked)) {
    throw new ExternalAuthoritySyncError(
      !firestoreSynced ? 'FIRESTORE_REVOCATION_FAILED' : 'FIREBASE_TOKEN_REVOCATION_FAILED',
      'External Firestore/Firebase revocation did not complete cleanly.',
      {
        firestoreSynced,
        claimsUpdated,
        tokensRevoked,
        failedStep: !firestoreSynced ? 'firestore_sync' : 'revoke_refresh_tokens',
      }
    );
  }
  return {
    firestoreSynced,
    claimsUpdated,
    tokensRevoked,
    ...(raw.notConfigured ? { notConfigured: true } : {}),
  };
}

export function createStaffDepartureDriveService(
  executor: PostgresExecutor,
  deps?: { outboxService?: WorkspaceAuthorityOutboxService }
) {
  const lifecycle = createWorkspaceLifecycleService(executor);
  const driveHandover = createDriveHandoverService(executor);
  const outbox = deps?.outboxService ?? createWorkspaceAuthorityOutboxService(executor);

  return {
    /**
     * Revokes a departing Company Staff member's workspace access cleanly across PostgreSQL,
     * durable retry outbox, Firestore, and Firebase Auth refresh tokens while preserving:
     * - Company Admin ownership
     * - Workspace ID, subscription, seat limit & billing history
     * - All other Staff members' access
     * - All company CRM records & historical audit events
     * - The departing user's personal account UID & personal data
     * Strictly idempotent: repeated or concurrent calls never double-release seats or duplicate migrations.
     */
    async processStaffDeparture(input: {
      workspaceId: string;
      callerUid: string;
      departingStaffUid: string;
      destinationOwnerUid?: string;
      reason?: string;
      memberDriveInspector?: MemberDriveInspector;
      externalRevokeFn?: StaffExternalRevokeAdapter;
      useRegisteredOutboxHandler?: boolean;
      startDriveHandover?: boolean;
    }): Promise<{
      departedMembership: WorkspaceMembershipRecord;
      seatReleased: boolean;
      idempotentReplay: boolean;
      departureId: string;
      departureSyncStatus: 'completed' | 'sync_pending' | 'failed_recoverable';
      driveInspection: MemberDriveInspectionResult;
      handoverMigration: DriveHandoverMigration | null;
    }> {
      const { workspaceId, callerUid, departingStaffUid } = input;
      await lifecycle.assertActiveMember(workspaceId, callerUid, { requireAdmin: true });

      const ws = await lifecycle.getWorkspace(workspaceId);
      if (!ws) {
        throw new StaffDepartureError(404, 'WORKSPACE_NOT_FOUND', 'Workspace not found.');
      }
      if (departingStaffUid === ws.companyAdminUid || departingStaffUid === callerUid) {
        throw new StaffDepartureError(
          409,
          'CANNOT_REVOKE_COMPANY_ADMIN',
          'Transfer Company Admin ownership before removing the Company Admin.'
        );
      }

      const targetMem = await lifecycle.getMembership(workspaceId, departingStaffUid);
      if (!targetMem) {
        throw new StaffDepartureError(
          404,
          'MEMBER_NOT_FOUND',
          'Staff member does not belong to this workspace.'
        );
      }
      if (targetMem.role === 'company_admin') {
        throw new StaffDepartureError(
          409,
          'CANNOT_REVOKE_COMPANY_ADMIN',
          'Transfer Company Admin ownership before removing the Company Admin.'
        );
      }

      const inspector =
        input.memberDriveInspector ??
        ((params) => defaultMemberDriveInspector(executor, params));
      const driveInspection = await inspector({ workspaceId, departingStaffUid });

      const lockOutcome = await runAdvisoryLockTransaction(
        executor,
        `ws_staff_depart:${workspaceId}:${departingStaffUid}`,
        async (tx) => {
          const currentMemRes = await tx.query<Record<string, unknown>>(
            `SELECT * FROM workspace_memberships WHERE workspace_id = $1 AND user_id = $2`,
            [workspaceId, departingStaffUid]
          );
          const currentMem = currentMemRes.rows[0];
          if (!currentMem) {
            throw new StaffDepartureError(
              404,
              'MEMBER_NOT_FOUND',
              'Staff member does not belong to this workspace.'
            );
          }
          if (String(currentMem.role) === 'company_admin') {
            throw new StaffDepartureError(
              409,
              'CANNOT_REVOKE_COMPANY_ADMIN',
              'Transfer Company Admin ownership before removing the Company Admin.'
            );
          }

          const currentStatus = String(currentMem.status);
          const wasActive = currentStatus === 'active';
          const alreadyRevoked = currentStatus === 'revoked';

          // Check latest departure record for idempotency when already revoked
          const existingDepRes = await tx.query<Record<string, unknown>>(
            `SELECT * FROM workspace_staff_departures
             WHERE workspace_id = $1 AND departing_staff_uid = $2
             ORDER BY created_at DESC
             LIMIT 1`,
            [workspaceId, departingStaffUid]
          );
          const existingDep = existingDepRes.rows[0];

          const updatedMemRes = await tx.query<Record<string, unknown>>(
            `UPDATE workspace_memberships
             SET status = 'revoked',
                 revoked_at = COALESCE(revoked_at, NOW()),
                 revoked_by_uid = COALESCE(revoked_by_uid, $3),
                 updated_at = NOW()
             WHERE workspace_id = $1 AND user_id = $2
             RETURNING *`,
            [workspaceId, departingStaffUid, callerUid]
          );

          // Clear departing user's active_workspace_id ONLY if it points to this workspace;
          // never delete personal account UID or other workspace memberships.
          await tx.query(
            `UPDATE workspace_accounts
             SET active_workspace_id = CASE WHEN active_workspace_id = $2 THEN NULL ELSE active_workspace_id END,
                 updated_at = NOW()
             WHERE uid = $1`,
            [departingStaffUid, workspaceId]
          );

          // Reuse existing active/pending departure ID on idempotent replay so seat_released is NEVER counted twice
          if (alreadyRevoked && existingDep) {
            const existingDepId = String(existingDep.id);
            const existingSyncStatus = String(existingDep.sync_status) as
              | 'completed'
              | 'sync_pending'
              | 'failed_recoverable';
            let outboxId: string | null = existingDep.outbox_id ? String(existingDep.outbox_id) : null;
            if (existingSyncStatus !== 'completed') {
              const outboxItem = await enqueueAuthorityOutboxInTx(tx, {
                operationType: 'staff_departure_revoke',
                workspaceId,
                entityId: existingDepId,
                actorUid: callerUid,
                targetUid: departingStaffUid,
                payload: {
                  departureId: existingDepId,
                  workspaceId,
                  departingStaffUid,
                  reason: (input.reason || '').slice(0, 120),
                },
              });
              outboxId = outboxItem.id;
            }
            return {
              revokedRow: updatedMemRes.rows[0],
              seatReleased: false,
              idempotentReplay: true,
              departureId: existingDepId,
              outboxId,
              existingHandoverMigrationId: existingDep.handover_migration_id
                ? String(existingDep.handover_migration_id)
                : null,
              needsExternalSync: existingSyncStatus !== 'completed',
              syncStatus: existingSyncStatus,
            };
          }

          const departureId = `dep_${Date.now()}_${crypto.randomBytes(6).toString('hex')}`;
          const outboxItem = await enqueueAuthorityOutboxInTx(tx, {
            operationType: 'staff_departure_revoke',
            workspaceId,
            entityId: departureId,
            actorUid: callerUid,
            targetUid: departingStaffUid,
            payload: {
              departureId,
              workspaceId,
              departingStaffUid,
              reason: (input.reason || '').slice(0, 120),
            },
          });

          const seatReleased = wasActive;
          await tx.query(
            `INSERT INTO workspace_staff_departures (
               id, workspace_id, departing_staff_uid, actor_uid, reason,
               seat_released, pg_revoked, sync_status, outbox_id
             ) VALUES ($1, $2, $3, $4, $5, $6, TRUE, 'sync_pending', $7)`,
            [
              departureId,
              workspaceId,
              departingStaffUid,
              callerUid,
              (input.reason || '').slice(0, 120) || null,
              seatReleased,
              outboxItem.id,
            ]
          );

          await recordOwnershipAuditEvent(tx, {
            workspaceId,
            actorUid: callerUid,
            previousAdminUid: ws.companyAdminUid,
            newAdminUid: ws.companyAdminUid,
            operation: 'staff_departed_revoked',
            result: 'succeeded',
            details: {
              departureId,
              departingStaffUid,
              seatReleased,
              employeeOwnedFiles: driveInspection.employeeOwnedFiles,
              companyOrSharedFiles: driveInspection.companyOrSharedFiles,
              handoverRequired: driveInspection.handoverRequired,
              reason: (input.reason || '').slice(0, 120),
            },
          });

          return {
            revokedRow: updatedMemRes.rows[0],
            seatReleased,
            idempotentReplay: false,
            departureId,
            outboxId: outboxItem.id,
            existingHandoverMigrationId: null,
            needsExternalSync: true,
            syncStatus: 'sync_pending' as const,
          };
        }
      );

      if (!lockOutcome.acquired || !lockOutcome.result) {
        throw new StaffDepartureError(
          409,
          'DEPARTURE_IN_PROGRESS',
          'Staff departure revocation is already in progress. Please retry.'
        );
      }

      const txRes = lockOutcome.result;

      // Run external Firestore + Firebase Auth revocation via durable outbox
      let departureSyncStatus: 'completed' | 'sync_pending' | 'failed_recoverable' = txRes.syncStatus;
      if (txRes.needsExternalSync && txRes.outboxId) {
        if (input.externalRevokeFn) {
          const revokeAdapter = input.externalRevokeFn;
          await outbox.processOutboxItem(
            txRes.outboxId,
            {
              revokeStaffExternal: async (p) => normalizeRevokeOutcome(await revokeAdapter(p)),
            },
            { forceIgnoreNextRetryAt: true }
          );
        } else if (input.useRegisteredOutboxHandler ?? Boolean(deps?.outboxService)) {
          await outbox.processOutboxItem(txRes.outboxId, undefined, {
            forceIgnoreNextRetryAt: true,
          });
        } else {
          await outbox.processOutboxItem(
            txRes.outboxId,
            {
              revokeStaffExternal: async () => ({
                firestoreSynced: false,
                claimsUpdated: false,
                tokensRevoked: false,
                notConfigured: true,
              }),
            },
            { forceIgnoreNextRetryAt: true }
          );
        }
        const refreshedDep = await executor.query<{ sync_status: string }>(
          `SELECT sync_status FROM workspace_staff_departures WHERE id = $1`,
          [txRes.departureId]
        );
        if (refreshedDep.rows[0]?.sync_status) {
          departureSyncStatus = String(refreshedDep.rows[0].sync_status) as
            | 'completed'
            | 'sync_pending'
            | 'failed_recoverable';
        }
      }

      let handoverMigration: DriveHandoverMigration | null = null;
      if (txRes.existingHandoverMigrationId) {
        const existingMig = await driveHandover
          .getMigration({
            workspaceId,
            callerUid,
            migrationId: txRes.existingHandoverMigrationId,
          })
          .catch(() => null);
        handoverMigration = existingMig?.migration ?? null;
      } else if (input.startDriveHandover !== false && driveInspection.handoverRequired) {
        const existingActive = await executor.query<{ id: string }>(
          `SELECT id FROM workspace_drive_handover_migrations
           WHERE workspace_id = $1 AND handover_kind = 'staff_departure'
             AND source_owner_uid = $2
           ORDER BY created_at DESC LIMIT 1`,
          [workspaceId, departingStaffUid]
        );
        if (existingActive.rows[0]?.id) {
          const loaded = await driveHandover.getMigration({
            workspaceId,
            callerUid,
            migrationId: String(existingActive.rows[0].id),
          });
          handoverMigration = loaded.migration;
        } else {
          const destinationOwnerUid = input.destinationOwnerUid || ws.companyAdminUid;
          handoverMigration = await driveHandover.startMigration({
            workspaceId,
            callerUid,
            handoverKind: 'staff_departure',
            sourceOwnerUid: departingStaffUid,
            destinationOwnerUid,
            driveType: driveInspection.driveType,
            sourceRootFolderId: driveInspection.memberFolderId,
            idempotencyKey: `dep:${txRes.departureId}`,
          });
        }
        if (handoverMigration) {
          await executor.query(
            `UPDATE workspace_staff_departures
             SET handover_migration_id = $2, updated_at = NOW()
             WHERE id = $1`,
            [txRes.departureId, handoverMigration.id]
          );
        }
      }

      const revokedRow = txRes.revokedRow;
      return {
        departedMembership: {
          workspaceId: String(revokedRow.workspace_id),
          userId: String(revokedRow.user_id),
          role: 'company_staff',
          status: 'revoked',
          email: String(revokedRow.email || ''),
          displayName: String(revokedRow.display_name || ''),
          invitedByUid: revokedRow.invited_by_uid ? String(revokedRow.invited_by_uid) : null,
          inviteId: revokedRow.invite_id ? String(revokedRow.invite_id) : null,
          joinedAt: new Date(String(revokedRow.joined_at)).toISOString(),
          revokedAt: revokedRow.revoked_at ? new Date(String(revokedRow.revoked_at)).toISOString() : null,
          revokedByUid: revokedRow.revoked_by_uid ? String(revokedRow.revoked_by_uid) : null,
          updatedAt: new Date(String(revokedRow.updated_at)).toISOString(),
        },
        seatReleased: txRes.seatReleased,
        idempotentReplay: txRes.idempotentReplay,
        departureId: txRes.departureId,
        departureSyncStatus,
        driveInspection,
        handoverMigration,
      };
    },

    async getDepartureRecord(workspaceId: string, departingStaffUid: string) {
      const res = await executor.query<Record<string, unknown>>(
        `SELECT * FROM workspace_staff_departures
         WHERE workspace_id = $1 AND departing_staff_uid = $2
         ORDER BY created_at DESC LIMIT 1`,
        [workspaceId, departingStaffUid]
      );
      return res.rows[0] ?? null;
    },
  };
}

export type StaffDepartureDriveService = ReturnType<typeof createStaffDepartureDriveService>;
