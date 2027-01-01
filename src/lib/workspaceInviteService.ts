import crypto from 'node:crypto';
import { runAdvisoryLockTransaction, type PostgresExecutor } from './postgresPool.ts';
import {
  createWorkspaceLifecycleService,
  recordOwnershipAuditEvent,
  WorkspaceLifecycleError,
  type WorkspaceMembershipRecord,
  type WorkspaceRecord,
} from './workspaceLifecycleService.ts';

const CODE_ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';

export type InviteCodeStatus = 'active' | 'exhausted' | 'revoked' | 'expired';

export interface WorkspaceInviteSummary {
  id: string;
  workspaceId: string;
  codePrefix: string;
  boundEmail: string | null;
  assignedRole: 'company_staff';
  maxUses: number;
  usedCount: number;
  status: InviteCodeStatus;
  createdByUid: string;
  expiresAt: string;
  revokedAt: string | null;
  revokedByUid: string | null;
  createdAt: string;
}

export interface InvitePreviewResult {
  valid: boolean;
  canJoin: boolean;
  reasonCode:
    | 'OK'
    | 'ALREADY_MEMBER'
    | 'INVITE_NOT_FOUND'
    | 'INVITE_REVOKED'
    | 'INVITE_EXPIRED'
    | 'INVITE_EXHAUSTED'
    | 'EMAIL_MISMATCH'
    | 'WORKSPACE_INACTIVE'
    | 'SEAT_LIMIT_REACHED';
  reasonMessage: string;
  workspaceId?: string;
  workspaceName?: string;
  assignedRole?: 'company_staff';
  seatLimit?: number;
  activeStaffCount?: number;
  expiresAt?: string;
  boundEmail?: string | null;
}

export class WorkspaceInviteError extends WorkspaceLifecycleError {
  constructor(status: number, code: string, message: string) {
    super(status, code, message);
    this.name = 'WorkspaceInviteError';
  }
}

export function normalizeInviteCode(raw: string): string {
  return String(raw || '')
    .trim()
    .toUpperCase()
    .replace(/\s+/g, '');
}

export function hashInviteCode(raw: string): string {
  const normalized = normalizeInviteCode(raw);
  return crypto.createHash('sha256').update(`veylo_invite_v1:${normalized}`).digest('hex');
}

export function generateInviteCode(): string {
  const bytes = crypto.randomBytes(12);
  let chars = '';
  for (let i = 0; i < 12; i += 1) {
    chars += CODE_ALPHABET[bytes[i] % CODE_ALPHABET.length];
  }
  return `VYL-${chars.slice(0, 4)}-${chars.slice(4, 8)}-${chars.slice(8, 12)}`;
}

function mapInviteRow(row: Record<string, unknown>): WorkspaceInviteSummary {
  const rawStatus = String(row.status || 'active') as InviteCodeStatus;
  const expiresAtIso = new Date(String(row.expires_at)).toISOString();
  const effectiveStatus: InviteCodeStatus =
    rawStatus === 'active' && new Date(expiresAtIso).getTime() <= Date.now()
      ? 'expired'
      : rawStatus;

  return {
    id: String(row.id),
    workspaceId: String(row.workspace_id),
    codePrefix: String(row.code_prefix || ''),
    boundEmail: row.bound_email ? String(row.bound_email) : null,
    assignedRole: 'company_staff',
    maxUses: Number(row.max_uses || 1),
    usedCount: Number(row.used_count || 0),
    status: effectiveStatus,
    createdByUid: String(row.created_by_uid),
    expiresAt: expiresAtIso,
    revokedAt: row.revoked_at ? new Date(String(row.revoked_at)).toISOString() : null,
    revokedByUid: row.revoked_by_uid ? String(row.revoked_by_uid) : null,
    createdAt: new Date(String(row.created_at)).toISOString(),
  };
}

export function createWorkspaceInviteService(executor: PostgresExecutor) {
  const lifecycle = createWorkspaceLifecycleService(executor);

  async function countActiveStaff(workspaceId: string): Promise<number> {
    const res = await executor.query<{ cnt: string }>(
      `SELECT COUNT(*)::text AS cnt
       FROM workspace_memberships
       WHERE workspace_id = $1 AND role = 'company_staff' AND status = 'active'`,
      [workspaceId]
    );
    return Number(res.rows[0]?.cnt || 0);
  }

  return {
    /**
     * Company Admin creates a hashed single-use or multi-use Staff invitation code.
     * Plaintext code is returned ONCE upon creation and never persisted.
     */
    async createInviteCode(input: {
      workspaceId: string;
      callerUid: string;
      boundEmail?: string | null;
      maxUses?: number;
      expiresInDays?: number;
    }): Promise<{ invite: WorkspaceInviteSummary; code: string }> {
      const workspaceId = String(input.workspaceId || '').trim();
      const callerUid = String(input.callerUid || '').trim();
      if (!workspaceId || !callerUid) {
        throw new WorkspaceInviteError(400, 'INVALID_INPUT', 'workspaceId and callerUid are required.');
      }

      await lifecycle.assertActiveMember(workspaceId, callerUid, { requireAdmin: true });
      const ws = await lifecycle.getWorkspace(workspaceId);
      if (!ws) {
        throw new WorkspaceInviteError(404, 'WORKSPACE_NOT_FOUND', 'Workspace not found.');
      }
      if (ws.subscriptionStatus !== 'active') {
        throw new WorkspaceInviteError(
          403,
          'WORKSPACE_INACTIVE',
          'An active workspace subscription is required to create Staff invitations.'
        );
      }

      const maxUses = Math.min(500, Math.max(1, Math.floor(Number(input.maxUses ?? 1) || 1)));
      const expiresInDays = Math.min(90, Math.max(1, Math.floor(Number(input.expiresInDays ?? 7) || 7)));
      const boundEmail = input.boundEmail
        ? String(input.boundEmail).trim().toLowerCase().slice(0, 200) || null
        : null;

      if (boundEmail && !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(boundEmail)) {
        throw new WorkspaceInviteError(400, 'INVALID_EMAIL', 'boundEmail must be a valid email address.');
      }

      const rawCode = generateInviteCode();
      const codeHash = hashInviteCode(rawCode);
      const codePrefix = rawCode.slice(0, 8);
      const inviteId = `inv_${Date.now()}_${crypto.randomBytes(6).toString('hex')}`;
      const expiresAt = new Date(Date.now() + expiresInDays * 24 * 60 * 60 * 1000).toISOString();

      const inserted = await executor.query<Record<string, unknown>>(
        `INSERT INTO workspace_invite_codes (
           id, workspace_id, code_hash, code_prefix, bound_email,
           assigned_role, max_uses, used_count, status, created_by_uid, expires_at
         ) VALUES ($1,$2,$3,$4,$5,'company_staff',$6,0,'active',$7,$8::timestamptz)
         RETURNING *`,
        [inviteId, workspaceId, codeHash, codePrefix, boundEmail, maxUses, callerUid, expiresAt]
      );

      await recordOwnershipAuditEvent(executor, {
        workspaceId,
        actorUid: callerUid,
        operation: 'invite_code_created',
        result: 'succeeded',
        details: { inviteId, maxUses, expiresInDays, emailBound: Boolean(boundEmail) },
      });

      return { invite: mapInviteRow(inserted.rows[0]), code: rawCode };
    },

    async listInviteCodes(input: {
      workspaceId: string;
      callerUid: string;
    }): Promise<WorkspaceInviteSummary[]> {
      await lifecycle.assertActiveMember(input.workspaceId, input.callerUid, { requireAdmin: true });
      const res = await executor.query<Record<string, unknown>>(
        `SELECT * FROM workspace_invite_codes
         WHERE workspace_id = $1
         ORDER BY created_at DESC`,
        [input.workspaceId]
      );
      return res.rows.map(mapInviteRow);
    },

    async revokeInviteCode(input: {
      inviteId: string;
      workspaceId: string;
      callerUid: string;
    }): Promise<WorkspaceInviteSummary> {
      const { inviteId, workspaceId, callerUid } = input;
      await lifecycle.assertActiveMember(workspaceId, callerUid, { requireAdmin: true });

      const updated = await executor.query<Record<string, unknown>>(
        `UPDATE workspace_invite_codes
         SET status = 'revoked',
             revoked_at = NOW(),
             revoked_by_uid = $3,
             updated_at = NOW()
         WHERE id = $1 AND workspace_id = $2 AND status <> 'revoked'
         RETURNING *`,
        [inviteId, workspaceId, callerUid]
      );
      if (!updated.rows[0]) {
        const existing = await executor.query<Record<string, unknown>>(
          `SELECT * FROM workspace_invite_codes WHERE id = $1 AND workspace_id = $2`,
          [inviteId, workspaceId]
        );
        if (!existing.rows[0]) {
          throw new WorkspaceInviteError(404, 'INVITE_NOT_FOUND', 'Invitation code not found.');
        }
        return mapInviteRow(existing.rows[0]);
      }

      await recordOwnershipAuditEvent(executor, {
        workspaceId,
        actorUid: callerUid,
        operation: 'invite_code_revoked',
        result: 'succeeded',
        details: { inviteId },
      });

      return mapInviteRow(updated.rows[0]);
    },

    /**
     * Read-only preview before joining. Never accepts client workspaceId or role.
     */
    async validateInviteCode(input: {
      code: string;
      callerUid: string;
      callerEmail: string;
    }): Promise<InvitePreviewResult> {
      const normalized = normalizeInviteCode(input.code);
      if (!normalized || normalized.length < 8) {
        return {
          valid: false,
          canJoin: false,
          reasonCode: 'INVITE_NOT_FOUND',
          reasonMessage: 'Enter a valid invitation code.',
        };
      }
      const codeHash = hashInviteCode(normalized);
      const res = await executor.query<Record<string, unknown>>(
        `SELECT * FROM workspace_invite_codes WHERE code_hash = $1`,
        [codeHash]
      );
      const row = res.rows[0];
      if (!row) {
        return {
          valid: false,
          canJoin: false,
          reasonCode: 'INVITE_NOT_FOUND',
          reasonMessage: 'Invitation code was not found or is invalid.',
        };
      }

      const invite = mapInviteRow(row);
      const ws = await lifecycle.getWorkspace(invite.workspaceId);
      if (!ws || ws.subscriptionStatus !== 'active') {
        return {
          valid: false,
          canJoin: false,
          reasonCode: 'WORKSPACE_INACTIVE',
          reasonMessage: 'This company workspace is not currently active.',
        };
      }
      if (invite.status === 'revoked') {
        return {
          valid: false,
          canJoin: false,
          reasonCode: 'INVITE_REVOKED',
          reasonMessage: 'This invitation code has been revoked.',
        };
      }
      if (invite.status === 'expired') {
        return {
          valid: false,
          canJoin: false,
          reasonCode: 'INVITE_EXPIRED',
          reasonMessage: 'This invitation code has expired.',
        };
      }
      if (invite.status === 'exhausted' || invite.usedCount >= invite.maxUses) {
        return {
          valid: false,
          canJoin: false,
          reasonCode: 'INVITE_EXHAUSTED',
          reasonMessage: 'This invitation code has reached its maximum number of uses.',
        };
      }

      const cleanCallerEmail = String(input.callerEmail || '').trim().toLowerCase();
      if (invite.boundEmail && invite.boundEmail !== cleanCallerEmail) {
        return {
          valid: false,
          canJoin: false,
          reasonCode: 'EMAIL_MISMATCH',
          reasonMessage: `This invitation is bound to a different email address.`,
        };
      }

      const existingMem = await lifecycle.getMembership(invite.workspaceId, input.callerUid);
      const activeStaffCount = await countActiveStaff(invite.workspaceId);
      if (existingMem && existingMem.status === 'active') {
        return {
          valid: true,
          canJoin: false,
          reasonCode: 'ALREADY_MEMBER',
          reasonMessage: 'You are already an active member of this company workspace.',
          workspaceId: ws.workspaceId,
          workspaceName: ws.name,
          assignedRole: 'company_staff',
          seatLimit: ws.seatLimit,
          activeStaffCount,
          expiresAt: invite.expiresAt,
          boundEmail: invite.boundEmail,
        };
      }

      if (activeStaffCount >= ws.seatLimit) {
        return {
          valid: true,
          canJoin: false,
          reasonCode: 'SEAT_LIMIT_REACHED',
          reasonMessage: 'All Staff seats in this company workspace are currently occupied.',
          workspaceId: ws.workspaceId,
          workspaceName: ws.name,
          assignedRole: 'company_staff',
          seatLimit: ws.seatLimit,
          activeStaffCount,
          expiresAt: invite.expiresAt,
          boundEmail: invite.boundEmail,
        };
      }

      return {
        valid: true,
        canJoin: true,
        reasonCode: 'OK',
        reasonMessage: `You can join ${ws.name} as Company Staff.`,
        workspaceId: ws.workspaceId,
        workspaceName: ws.name,
        assignedRole: 'company_staff',
        seatLimit: ws.seatLimit,
        activeStaffCount,
        expiresAt: invite.expiresAt,
        boundEmail: invite.boundEmail,
      };
    },

    /**
     * Redeems a valid invitation code for an already-authenticated user.
     * - Preserves existing user UID & personal data.
     * - NEVER accepts workspaceId or role from the caller.
     * - Serializes concurrent final-seat joins via PG advisory lock on workspaceId.
     * - Strictly assigns role='company_staff'.
     */
    async joinWithInviteCode(input: {
      code: string;
      callerUid: string;
      callerEmail: string;
      callerDisplayName?: string;
      emailVerified: boolean;
    }): Promise<{
      workspace: WorkspaceRecord;
      membership: WorkspaceMembershipRecord;
      alreadyMember: boolean;
    }> {
      const callerUid = String(input.callerUid || '').trim();
      const callerEmail = String(input.callerEmail || '').trim().toLowerCase().slice(0, 200);
      if (!callerUid || !callerEmail) {
        throw new WorkspaceInviteError(400, 'INVALID_CALLER', 'Authenticated user identity is required.');
      }
      if (!input.emailVerified) {
        throw new WorkspaceInviteError(
          403,
          'EMAIL_NOT_VERIFIED',
          'Verify your email address before joining a company workspace.'
        );
      }

      const normalized = normalizeInviteCode(input.code);
      if (!normalized || normalized.length < 8) {
        throw new WorkspaceInviteError(400, 'INVALID_INVITE_CODE', 'Enter a valid invitation code.');
      }
      const codeHash = hashInviteCode(normalized);

      // Step 1: resolve workspaceId strictly from the server-side hashed invite record
      const lookupRes = await executor.query<Record<string, unknown>>(
        `SELECT * FROM workspace_invite_codes WHERE code_hash = $1`,
        [codeHash]
      );
      if (!lookupRes.rows[0]) {
        throw new WorkspaceInviteError(404, 'INVITE_NOT_FOUND', 'Invitation code was not found.');
      }
      const resolvedWorkspaceId = String(lookupRes.rows[0].workspace_id);

      // Step 2: serialize all joins/seat checks for this workspace using a single-client transaction-scoped advisory lock
      const lockOutcome = await runAdvisoryLockTransaction(
        executor,
        `ws_invite_seat:${resolvedWorkspaceId}`,
        async (tx) => {
            const invRes = await tx.query<Record<string, unknown>>(
              `SELECT * FROM workspace_invite_codes WHERE code_hash = $1`,
              [codeHash]
            );
            const invRow = invRes.rows[0];
            if (!invRow) {
              throw new WorkspaceInviteError(404, 'INVITE_NOT_FOUND', 'Invitation code was not found.');
            }
            const invite = mapInviteRow(invRow);

            const wsRes = await tx.query<Record<string, unknown>>(
              `SELECT * FROM workspace_records WHERE workspace_id = $1`,
              [invite.workspaceId]
            );
            const wsRow = wsRes.rows[0];
            if (!wsRow || String(wsRow.subscription_status) !== 'active') {
              throw new WorkspaceInviteError(
                403,
                'WORKSPACE_INACTIVE',
                'This company workspace is not currently active.'
              );
            }
            if (invite.status === 'revoked') {
              throw new WorkspaceInviteError(410, 'INVITE_REVOKED', 'This invitation code has been revoked.');
            }
            if (invite.status === 'expired') {
              throw new WorkspaceInviteError(410, 'INVITE_EXPIRED', 'This invitation code has expired.');
            }
            if (invite.boundEmail && invite.boundEmail !== callerEmail) {
              throw new WorkspaceInviteError(
                403,
                'EMAIL_MISMATCH',
                'This invitation code is bound to a different email address.'
              );
            }

            // Duplicate active membership prevention (never consumes a second seat/use)
            const memRes = await tx.query<Record<string, unknown>>(
              `SELECT * FROM workspace_memberships WHERE workspace_id = $1 AND user_id = $2`,
              [invite.workspaceId, callerUid]
            );
            if (memRes.rows[0] && String(memRes.rows[0].status) === 'active') {
              const existingRole = String(memRes.rows[0].role) as 'company_admin' | 'company_staff';
              return {
                workspace: {
                  workspaceId: String(wsRow.workspace_id),
                  name: String(wsRow.name || ''),
                  companyAdminUid: String(wsRow.company_admin_uid || ''),
                  planKey: String(wsRow.plan_key || 'unactivated'),
                  subscriptionStatus: String(wsRow.subscription_status) as WorkspaceRecord['subscriptionStatus'],
                  seatLimit: Number(wsRow.seat_limit || 0),
                  originPaymentId: wsRow.origin_payment_id ? String(wsRow.origin_payment_id) : null,
                  createdFromPurchase: Boolean(wsRow.created_from_purchase),
                  createdAt: new Date(String(wsRow.created_at)).toISOString(),
                  updatedAt: new Date(String(wsRow.updated_at)).toISOString(),
                },
                membership: {
                  workspaceId: String(memRes.rows[0].workspace_id),
                  userId: String(memRes.rows[0].user_id),
                  role: existingRole,
                  status: 'active' as const,
                  email: String(memRes.rows[0].email || ''),
                  displayName: String(memRes.rows[0].display_name || ''),
                  invitedByUid: memRes.rows[0].invited_by_uid ? String(memRes.rows[0].invited_by_uid) : null,
                  inviteId: memRes.rows[0].invite_id ? String(memRes.rows[0].invite_id) : null,
                  joinedAt: new Date(String(memRes.rows[0].joined_at)).toISOString(),
                  revokedAt: null,
                  revokedByUid: null,
                  updatedAt: new Date(String(memRes.rows[0].updated_at)).toISOString(),
                },
                alreadyMember: true,
              };
            }

            if (invite.status === 'exhausted' || invite.usedCount >= invite.maxUses) {
              throw new WorkspaceInviteError(
                409,
                'INVITE_EXHAUSTED',
                'This invitation code has reached its maximum number of uses.'
              );
            }

            // Re-check seat capacity strictly inside advisory lock + transaction
            const seatLimit = Number(wsRow.seat_limit || 0);
            const staffCountRes = await tx.query<{ cnt: string }>(
              `SELECT COUNT(*)::text AS cnt
               FROM workspace_memberships
               WHERE workspace_id = $1 AND role = 'company_staff' AND status = 'active'`,
              [invite.workspaceId]
            );
            const activeStaffCount = Number(staffCountRes.rows[0]?.cnt || 0);
            if (activeStaffCount >= seatLimit) {
              await recordOwnershipAuditEvent(tx, {
                workspaceId: invite.workspaceId,
                actorUid: callerUid,
                operation: 'invite_join_blocked',
                result: 'blocked',
                failureCode: 'SEAT_LIMIT_REACHED',
                details: { inviteId: invite.id, seatLimit, activeStaffCount },
              });
              throw new WorkspaceInviteError(
                409,
                'SEAT_LIMIT_REACHED',
                'All Staff seats in this company workspace are currently occupied.'
              );
            }

            // Ensure personal account row exists while preserving existing UID and personal state
            const displayName = String(
              input.callerDisplayName || callerEmail.split('@')[0] || 'Staff Member'
            )
              .trim()
              .slice(0, 120);
            await tx.query(
              `INSERT INTO workspace_accounts (
                 uid, email, display_name, account_type, active_workspace_id, email_verified, is_platform_super_admin
               ) VALUES ($1, $2, $3, 'company_member', $4, TRUE, FALSE)
               ON CONFLICT (uid) DO UPDATE SET
                 email = EXCLUDED.email,
                 email_verified = TRUE,
                 account_type = CASE
                   WHEN workspace_accounts.account_type = 'company_admin' THEN 'company_admin'
                   ELSE 'company_member'
                 END,
                 active_workspace_id = $4,
                 updated_at = NOW()`,
              [callerUid, callerEmail, displayName, invite.workspaceId]
            );

            // Strictly assign company_staff — invite codes can NEVER grant company_admin
            const upsertedMem = await tx.query<Record<string, unknown>>(
              `INSERT INTO workspace_memberships (
                 workspace_id, user_id, role, status, email, display_name,
                 invited_by_uid, invite_id, joined_at, revoked_at, revoked_by_uid, updated_at
               ) VALUES ($1, $2, 'company_staff', 'active', $3, $4, $5, $6, NOW(), NULL, NULL, NOW())
               ON CONFLICT (workspace_id, user_id) DO UPDATE SET
                 role = 'company_staff',
                 status = 'active',
                 email = EXCLUDED.email,
                 display_name = EXCLUDED.display_name,
                 invited_by_uid = EXCLUDED.invited_by_uid,
                 invite_id = EXCLUDED.invite_id,
                 revoked_at = NULL,
                 revoked_by_uid = NULL,
                 updated_at = NOW()
               RETURNING *`,
              [invite.workspaceId, callerUid, callerEmail, displayName, invite.createdByUid, invite.id]
            );

            const nextUsed = invite.usedCount + 1;
            const nextStatus: InviteCodeStatus = nextUsed >= invite.maxUses ? 'exhausted' : 'active';
            await tx.query(
              `UPDATE workspace_invite_codes
               SET used_count = $2,
                   status = $3,
                   updated_at = NOW()
               WHERE id = $1`,
              [invite.id, nextUsed, nextStatus]
            );

            await tx.query(
              `INSERT INTO workspace_invite_redemptions (invite_id, workspace_id, user_id)
               VALUES ($1, $2, $3)
               ON CONFLICT (invite_id, user_id) DO NOTHING`,
              [invite.id, invite.workspaceId, callerUid]
            );

            await recordOwnershipAuditEvent(tx, {
              workspaceId: invite.workspaceId,
              actorUid: callerUid,
              operation: 'invite_code_redeemed',
              result: 'succeeded',
              details: {
                inviteId: invite.id,
                assignedRole: 'company_staff',
                usedCount: nextUsed,
                maxUses: invite.maxUses,
              },
            });

            const m = upsertedMem.rows[0];
            return {
              workspace: {
                workspaceId: String(wsRow.workspace_id),
                name: String(wsRow.name || ''),
                companyAdminUid: String(wsRow.company_admin_uid || ''),
                planKey: String(wsRow.plan_key || 'unactivated'),
                subscriptionStatus: String(wsRow.subscription_status) as WorkspaceRecord['subscriptionStatus'],
                seatLimit: Number(wsRow.seat_limit || 0),
                originPaymentId: wsRow.origin_payment_id ? String(wsRow.origin_payment_id) : null,
                createdFromPurchase: Boolean(wsRow.created_from_purchase),
                createdAt: new Date(String(wsRow.created_at)).toISOString(),
                updatedAt: new Date(String(wsRow.updated_at)).toISOString(),
              },
              membership: {
                workspaceId: String(m.workspace_id),
                userId: String(m.user_id),
                role: 'company_staff' as const,
                status: 'active' as const,
                email: String(m.email || ''),
                displayName: String(m.display_name || ''),
                invitedByUid: m.invited_by_uid ? String(m.invited_by_uid) : null,
                inviteId: m.invite_id ? String(m.invite_id) : null,
                joinedAt: new Date(String(m.joined_at)).toISOString(),
                revokedAt: null,
                revokedByUid: null,
                updatedAt: new Date(String(m.updated_at)).toISOString(),
              },
              alreadyMember: false,
            };
        }
      );

      if (!lockOutcome.acquired || !lockOutcome.result) {
        throw new WorkspaceInviteError(
          409,
          'INVITE_JOIN_BUSY',
          'Another team join is being processed right now. Please retry.'
        );
      }

      return lockOutcome.result;
    },
  };
}

export type WorkspaceInviteService = ReturnType<typeof createWorkspaceInviteService>;
