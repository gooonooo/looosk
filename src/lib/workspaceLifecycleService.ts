import crypto from 'node:crypto';
import {
  runAdvisoryLockTransaction,
  type PostgresExecutor,
  type PostgresQueryable,
} from './postgresPool.ts';

export type AccountType = 'personal' | 'company_member' | 'company_admin';
export type WorkspaceRole = 'company_admin' | 'company_staff';
export type MembershipStatus = 'active' | 'suspended' | 'revoked';

export interface WorkspaceAccountRecord {
  uid: string;
  email: string;
  displayName: string;
  accountType: AccountType;
  activeWorkspaceId: string | null;
  emailVerified: boolean;
  isPlatformSuperAdmin: boolean;
  createdAt: string;
  updatedAt: string;
}

export interface WorkspaceRecord {
  workspaceId: string;
  name: string;
  companyAdminUid: string;
  planKey: string;
  subscriptionStatus: 'unactivated' | 'active' | 'past_due' | 'suspended' | 'expired';
  seatLimit: number;
  originPaymentId: string | null;
  createdFromPurchase: boolean;
  createdAt: string;
  updatedAt: string;
}

export interface WorkspaceMembershipRecord {
  workspaceId: string;
  userId: string;
  role: WorkspaceRole;
  status: MembershipStatus;
  email: string;
  displayName: string;
  invitedByUid: string | null;
  inviteId: string | null;
  joinedAt: string;
  revokedAt: string | null;
  revokedByUid: string | null;
  updatedAt: string;
}

export interface OwnershipAuditEventInput {
  workspaceId: string;
  transferId?: string | null;
  actorUid: string;
  previousAdminUid?: string | null;
  newAdminUid?: string | null;
  operation: string;
  result: 'allowed' | 'succeeded' | 'blocked' | 'failed' | 'pending';
  failureCode?: string | null;
  details?: Record<string, unknown>;
}

export class WorkspaceLifecycleError extends Error {
  readonly status: number;
  readonly code: string;

  constructor(status: number, code: string, message: string) {
    super(message);
    this.name = 'WorkspaceLifecycleError';
    this.status = status;
    this.code = code;
    Object.setPrototypeOf(this, new.target.prototype);
  }
}

const SENSITIVE_KEY_PATTERN =
  /token|secret|password|authorization|cookie|totp|refresh|credential|apiKey/i;

export function sanitizeAuditDetails(details?: Record<string, unknown>): Record<string, unknown> {
  if (!details) return {};
  const out: Record<string, unknown> = {};
  for (const [k, v] of Object.entries(details)) {
    if (SENSITIVE_KEY_PATTERN.test(k)) continue;
    if (v === null || typeof v === 'boolean' || typeof v === 'number') {
      out[k] = v;
    } else if (typeof v === 'string') {
      out[k] = v.slice(0, 300);
    }
  }
  return out;
}

export async function recordOwnershipAuditEvent(
  executor: PostgresQueryable,
  event: OwnershipAuditEventInput
): Promise<string> {
  const id = `aud_${Date.now()}_${crypto.randomBytes(6).toString('hex')}`;
  await executor.query(
    `INSERT INTO workspace_ownership_audit_events (
       id, workspace_id, transfer_id, actor_uid, previous_admin_uid,
       new_admin_uid, operation, result, failure_code, details_json
     ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10::jsonb)`,
    [
      id,
      event.workspaceId,
      event.transferId ?? null,
      event.actorUid,
      event.previousAdminUid ?? null,
      event.newAdminUid ?? null,
      event.operation.slice(0, 120),
      event.result,
      event.failureCode ? event.failureCode.slice(0, 80) : null,
      JSON.stringify(sanitizeAuditDetails(event.details)),
    ]
  );
  return id;
}

function mapAccountRow(row: Record<string, unknown>): WorkspaceAccountRecord {
  return {
    uid: String(row.uid),
    email: String(row.email || ''),
    displayName: String(row.display_name || ''),
    accountType: String(row.account_type || 'personal') as AccountType,
    activeWorkspaceId: row.active_workspace_id ? String(row.active_workspace_id) : null,
    emailVerified: Boolean(row.email_verified),
    isPlatformSuperAdmin: Boolean(row.is_platform_super_admin),
    createdAt: new Date(String(row.created_at)).toISOString(),
    updatedAt: new Date(String(row.updated_at)).toISOString(),
  };
}

function mapWorkspaceRow(row: Record<string, unknown>): WorkspaceRecord {
  return {
    workspaceId: String(row.workspace_id),
    name: String(row.name || ''),
    companyAdminUid: String(row.company_admin_uid || ''),
    planKey: String(row.plan_key || 'unactivated'),
    subscriptionStatus: String(row.subscription_status || 'unactivated') as WorkspaceRecord['subscriptionStatus'],
    seatLimit: Number(row.seat_limit || 0),
    originPaymentId: row.origin_payment_id ? String(row.origin_payment_id) : null,
    createdFromPurchase: Boolean(row.created_from_purchase),
    createdAt: new Date(String(row.created_at)).toISOString(),
    updatedAt: new Date(String(row.updated_at)).toISOString(),
  };
}

function mapMembershipRow(row: Record<string, unknown>): WorkspaceMembershipRecord {
  return {
    workspaceId: String(row.workspace_id),
    userId: String(row.user_id),
    role: String(row.role) as WorkspaceRole,
    status: String(row.status) as MembershipStatus,
    email: String(row.email || ''),
    displayName: String(row.display_name || ''),
    invitedByUid: row.invited_by_uid ? String(row.invited_by_uid) : null,
    inviteId: row.invite_id ? String(row.invite_id) : null,
    joinedAt: new Date(String(row.joined_at)).toISOString(),
    revokedAt: row.revoked_at ? new Date(String(row.revoked_at)).toISOString() : null,
    revokedByUid: row.revoked_by_uid ? String(row.revoked_by_uid) : null,
    updatedAt: new Date(String(row.updated_at)).toISOString(),
  };
}

export function createWorkspaceLifecycleService(executor: PostgresExecutor) {
  return {
    /**
     * Phase 1A: Registers a personal account ONLY.
     * NEVER creates a company workspace and NEVER assigns company_admin privileges.
     */
    async registerPersonalAccount(input: {
      uid: string;
      email: string;
      displayName?: string;
      emailVerified?: boolean;
    }): Promise<{ account: WorkspaceAccountRecord; created: boolean }> {
      const uid = String(input.uid || '').trim();
      const email = String(input.email || '').trim().toLowerCase().slice(0, 200);
      if (!uid || !email) {
        throw new WorkspaceLifecycleError(400, 'INVALID_ACCOUNT_INPUT', 'uid and email are required.');
      }
      const displayName = String(input.displayName || email.split('@')[0] || 'Veylo User')
        .trim()
        .slice(0, 120);

      const existing = await executor.query<Record<string, unknown>>(
        `SELECT * FROM workspace_accounts WHERE uid = $1`,
        [uid]
      );
      if (existing.rows[0]) {
        const updated = await executor.query<Record<string, unknown>>(
          `UPDATE workspace_accounts
           SET email = $2,
               display_name = CASE WHEN $3 <> '' THEN $3 ELSE display_name END,
               email_verified = email_verified OR $4,
               updated_at = NOW()
           WHERE uid = $1
           RETURNING *`,
          [uid, email, displayName, Boolean(input.emailVerified)]
        );
        return { account: mapAccountRow(updated.rows[0]), created: false };
      }

      const inserted = await executor.query<Record<string, unknown>>(
        `INSERT INTO workspace_accounts (
           uid, email, display_name, account_type, active_workspace_id, email_verified, is_platform_super_admin
         ) VALUES ($1, $2, $3, 'personal', NULL, $4, FALSE)
         ON CONFLICT (uid) DO UPDATE SET updated_at = NOW()
         RETURNING *`,
        [uid, email, displayName, Boolean(input.emailVerified)]
      );

      await recordOwnershipAuditEvent(executor, {
        workspaceId: `_personal:${uid}`,
        actorUid: uid,
        operation: 'personal_account_registered',
        result: 'succeeded',
        details: { emailVerified: Boolean(input.emailVerified) },
      });

      return { account: mapAccountRow(inserted.rows[0]), created: true };
    },

    /**
     * Phase 1B: Creates EXACTLY ONE company workspace when a verified payment succeeds.
     * - Pending or failed payments NEVER create a workspace.
     * - Duplicate payment webhooks are strictly idempotent (return existing workspace).
     * - Assigns the purchaser's existing UID as initial company_admin.
     */
    async createCompanyWorkspaceFromVerifiedPayment(input: {
      paymentId: string;
      paymentStatus: 'succeeded' | 'pending' | 'failed';
      purchaserUid: string;
      purchaserEmail: string;
      purchaserDisplayName?: string;
      workspaceName: string;
      planKey: string;
      seatLimit: number;
      preferredWorkspaceId?: string;
    }): Promise<{
      created: boolean;
      duplicate: boolean;
      workspace: WorkspaceRecord | null;
      membership: WorkspaceMembershipRecord | null;
    }> {
      const paymentId = String(input.paymentId || '').trim();
      const purchaserUid = String(input.purchaserUid || '').trim();
      if (!paymentId || !purchaserUid) {
        throw new WorkspaceLifecycleError(
          400,
          'INVALID_PAYMENT_INPUT',
          'paymentId and purchaserUid are required.'
        );
      }

      if (input.paymentStatus !== 'succeeded') {
        await recordOwnershipAuditEvent(executor, {
          workspaceId: `_personal:${purchaserUid}`,
          actorUid: purchaserUid,
          operation: 'workspace_creation_skipped_unpaid',
          result: 'blocked',
          failureCode: input.paymentStatus === 'pending' ? 'PAYMENT_PENDING' : 'PAYMENT_FAILED',
          details: { paymentId, planKey: input.planKey },
        });
        return { created: false, duplicate: false, workspace: null, membership: null };
      }

      const seatLimit = Math.max(0, Math.floor(Number(input.seatLimit) || 0));
      const cleanEmail = String(input.purchaserEmail || '').trim().toLowerCase().slice(0, 200);
      const cleanName = String(
        input.purchaserDisplayName || cleanEmail.split('@')[0] || 'Company Admin'
      )
        .trim()
        .slice(0, 120);
      const wsName = String(input.workspaceName || `${cleanName}'s Company`)
        .trim()
        .slice(0, 120);

      const lockOutcome = await runAdvisoryLockTransaction(
        executor,
        `ws_payment:${paymentId}`,
        async (tx) => {
          // Idempotency check: already processed payment returns existing workspace without creating a duplicate
          const existingPay = await tx.query<Record<string, unknown>>(
            `SELECT * FROM workspace_processed_payments WHERE payment_id = $1`,
            [paymentId]
          );
          if (existingPay.rows[0]) {
            const existingWsId = String(existingPay.rows[0].workspace_id);
            const wsRes = await tx.query<Record<string, unknown>>(
              `SELECT * FROM workspace_records WHERE workspace_id = $1`,
              [existingWsId]
            );
            const memRes = await tx.query<Record<string, unknown>>(
              `SELECT * FROM workspace_memberships WHERE workspace_id = $1 AND user_id = $2`,
              [existingWsId, purchaserUid]
            );
            return {
              created: false,
              duplicate: true,
              workspace: wsRes.rows[0] ? mapWorkspaceRow(wsRes.rows[0]) : null,
              membership: memRes.rows[0] ? mapMembershipRow(memRes.rows[0]) : null,
            };
          }

          // Ensure personal account exists inside the SAME transaction (preserving existing UID)
          const existingAcct = await tx.query<Record<string, unknown>>(
            `SELECT uid FROM workspace_accounts WHERE uid = $1`,
            [purchaserUid]
          );
          if (existingAcct.rows[0]) {
            await tx.query(
              `UPDATE workspace_accounts
               SET email = $2,
                   display_name = CASE WHEN $3 <> '' THEN $3 ELSE display_name END,
                   email_verified = TRUE,
                   updated_at = NOW()
               WHERE uid = $1`,
              [purchaserUid, cleanEmail, cleanName]
            );
          } else {
            await tx.query(
              `INSERT INTO workspace_accounts (
                 uid, email, display_name, account_type, active_workspace_id, email_verified, is_platform_super_admin
               ) VALUES ($1, $2, $3, 'personal', NULL, TRUE, FALSE)
               ON CONFLICT (uid) DO UPDATE SET updated_at = NOW()`,
              [purchaserUid, cleanEmail, cleanName]
            );
            await recordOwnershipAuditEvent(tx, {
              workspaceId: `_personal:${purchaserUid}`,
              actorUid: purchaserUid,
              operation: 'personal_account_registered',
              result: 'succeeded',
              details: { emailVerified: true, source: 'verified_payment' },
            });
          }

          const wsId =
            input.preferredWorkspaceId && /^[A-Za-z0-9_-]{3,128}$/.test(input.preferredWorkspaceId)
              ? input.preferredWorkspaceId
              : `ws_${crypto.createHash('sha256').update(`${purchaserUid}:${paymentId}`).digest('hex').slice(0, 20)}`;

          const existingWs = await tx.query<Record<string, unknown>>(
            `SELECT * FROM workspace_records WHERE workspace_id = $1`,
            [wsId]
          );
          if (existingWs.rows[0]) {
            const currentAdminUid = String(existingWs.rows[0].company_admin_uid);
            if (currentAdminUid !== purchaserUid) {
              throw new WorkspaceLifecycleError(
                409,
                'WORKSPACE_OWNERSHIP_CONFLICT',
                'Workspace already exists under a different Company Admin.'
              );
            }
            await tx.query(
              `INSERT INTO workspace_processed_payments (
                 payment_id, workspace_id, purchaser_uid, plan_key, seat_limit, status
               ) VALUES ($1,$2,$3,$4,$5,'succeeded')
               ON CONFLICT (payment_id) DO NOTHING`,
              [paymentId, wsId, purchaserUid, input.planKey, seatLimit]
            );
            const memRes = await tx.query<Record<string, unknown>>(
              `SELECT * FROM workspace_memberships WHERE workspace_id = $1 AND user_id = $2`,
              [wsId, purchaserUid]
            );
            return {
              created: false,
              duplicate: true,
              workspace: mapWorkspaceRow(existingWs.rows[0]),
              membership: memRes.rows[0] ? mapMembershipRow(memRes.rows[0]) : null,
            };
          }

          const wsInsert = await tx.query<Record<string, unknown>>(
            `INSERT INTO workspace_records (
               workspace_id, name, company_admin_uid, plan_key, subscription_status,
               seat_limit, origin_payment_id, created_from_purchase
             ) VALUES ($1,$2,$3,$4,'active',$5,$6,TRUE)
             RETURNING *`,
            [wsId, wsName, purchaserUid, input.planKey, seatLimit, paymentId]
          );

          const memInsert = await tx.query<Record<string, unknown>>(
            `INSERT INTO workspace_memberships (
               workspace_id, user_id, role, status, email, display_name
             ) VALUES ($1,$2,'company_admin','active',$3,$4)
             RETURNING *`,
            [wsId, purchaserUid, cleanEmail, cleanName]
          );

          await tx.query(
            `INSERT INTO workspace_processed_payments (
               payment_id, workspace_id, purchaser_uid, plan_key, seat_limit, status
             ) VALUES ($1,$2,$3,$4,$5,'succeeded')`,
            [paymentId, wsId, purchaserUid, input.planKey, seatLimit]
          );

          await tx.query(
            `UPDATE workspace_accounts
             SET account_type = 'company_admin',
                 active_workspace_id = $2,
                 updated_at = NOW()
             WHERE uid = $1`,
            [purchaserUid, wsId]
          );

          await recordOwnershipAuditEvent(tx, {
            workspaceId: wsId,
            actorUid: purchaserUid,
            newAdminUid: purchaserUid,
            operation: 'workspace_created_from_payment',
            result: 'succeeded',
            details: { paymentId, planKey: input.planKey, seatLimit },
          });

          return {
            created: true,
            duplicate: false,
            workspace: mapWorkspaceRow(wsInsert.rows[0]),
            membership: mapMembershipRow(memInsert.rows[0]),
          };
        }
      );

      if (!lockOutcome.acquired || !lockOutcome.result) {
        throw new WorkspaceLifecycleError(
          409,
          'WORKSPACE_PAYMENT_IN_PROGRESS',
          'Workspace activation for this payment is already in progress. Please retry.'
        );
      }
      return lockOutcome.result;
    },

    async getAccount(uid: string): Promise<WorkspaceAccountRecord | null> {
      const res = await executor.query<Record<string, unknown>>(
        `SELECT * FROM workspace_accounts WHERE uid = $1`,
        [uid]
      );
      return res.rows[0] ? mapAccountRow(res.rows[0]) : null;
    },

    async getWorkspace(workspaceId: string): Promise<WorkspaceRecord | null> {
      const res = await executor.query<Record<string, unknown>>(
        `SELECT * FROM workspace_records WHERE workspace_id = $1`,
        [workspaceId]
      );
      return res.rows[0] ? mapWorkspaceRow(res.rows[0]) : null;
    },

    async getMembership(
      workspaceId: string,
      userId: string
    ): Promise<WorkspaceMembershipRecord | null> {
      const res = await executor.query<Record<string, unknown>>(
        `SELECT * FROM workspace_memberships WHERE workspace_id = $1 AND user_id = $2`,
        [workspaceId, userId]
      );
      return res.rows[0] ? mapMembershipRow(res.rows[0]) : null;
    },

    async listUserWorkspaces(uid: string): Promise<Array<{
      workspace: WorkspaceRecord;
      membership: WorkspaceMembershipRecord;
    }>> {
      const res = await executor.query<Record<string, unknown>>(
        `SELECT w.*, m.user_id, m.role, m.status, m.email AS mem_email,
                m.display_name AS mem_display_name, m.invited_by_uid, m.invite_id,
                m.joined_at, m.revoked_at, m.revoked_by_uid, m.updated_at AS mem_updated_at
         FROM workspace_memberships m
         JOIN workspace_records w ON w.workspace_id = m.workspace_id
         WHERE m.user_id = $1 AND m.status = 'active'
         ORDER BY m.joined_at ASC`,
        [uid]
      );
      return res.rows.map((r) => ({
        workspace: mapWorkspaceRow(r),
        membership: {
          workspaceId: String(r.workspace_id),
          userId: String(r.user_id),
          role: String(r.role) as WorkspaceRole,
          status: String(r.status) as MembershipStatus,
          email: String(r.mem_email || ''),
          displayName: String(r.mem_display_name || ''),
          invitedByUid: r.invited_by_uid ? String(r.invited_by_uid) : null,
          inviteId: r.invite_id ? String(r.invite_id) : null,
          joinedAt: new Date(String(r.joined_at)).toISOString(),
          revokedAt: r.revoked_at ? new Date(String(r.revoked_at)).toISOString() : null,
          revokedByUid: r.revoked_by_uid ? String(r.revoked_by_uid) : null,
          updatedAt: new Date(String(r.mem_updated_at)).toISOString(),
        },
      }));
    },

    /**
     * Phase 1I: Server-side validated workspace switching.
     * Supports switching back to personal scope (targetWorkspaceId = null)
     * or to an active company workspace the user actually belongs to.
     */
    async switchActiveWorkspace(input: {
      uid: string;
      targetWorkspaceId: string | null;
    }): Promise<{
      activeWorkspaceId: string | null;
      scope: 'personal' | 'company';
      role: WorkspaceRole | 'personal';
    }> {
      if (!input.targetWorkspaceId) {
        await executor.query(
          `UPDATE workspace_accounts SET active_workspace_id = NULL, updated_at = NOW() WHERE uid = $1`,
          [input.uid]
        );
        return { activeWorkspaceId: null, scope: 'personal', role: 'personal' };
      }
      const mem = await this.getMembership(input.targetWorkspaceId, input.uid);
      if (!mem || mem.status !== 'active') {
        throw new WorkspaceLifecycleError(
          403,
          'WORKSPACE_ACCESS_DENIED',
          'Forbidden: you are not an active member of the requested workspace.'
        );
      }
      await executor.query(
        `UPDATE workspace_accounts SET active_workspace_id = $2, updated_at = NOW() WHERE uid = $1`,
        [input.uid, input.targetWorkspaceId]
      );
      return {
        activeWorkspaceId: input.targetWorkspaceId,
        scope: 'company',
        role: mem.role,
      };
    },

    async assertActiveMember(
      workspaceId: string,
      userId: string,
      opts?: { requireAdmin?: boolean }
    ): Promise<WorkspaceMembershipRecord> {
      const mem = await this.getMembership(workspaceId, userId);
      if (!mem || mem.status !== 'active') {
        throw new WorkspaceLifecycleError(
          403,
          'WORKSPACE_ACCESS_DENIED',
          'Forbidden: active workspace membership is required.'
        );
      }
      if (opts?.requireAdmin && mem.role !== 'company_admin') {
        throw new WorkspaceLifecycleError(
          403,
          'COMPANY_ADMIN_REQUIRED',
          'Forbidden: only the active Company Admin may perform this action.'
        );
      }
      return mem;
    },
  };
}

export type WorkspaceLifecycleService = ReturnType<typeof createWorkspaceLifecycleService>;
