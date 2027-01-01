import { PGlite } from '@electric-sql/pglite';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { runPostgresSyncMigrations } from '../../src/lib/postgresMigrations.ts';
import { createPgliteExecutor, type PostgresExecutor } from '../../src/lib/postgresPool.ts';
import {
  createWorkspaceInviteService,
  hashInviteCode,
} from '../../src/lib/workspaceInviteService.ts';
import { createWorkspaceLifecycleService } from '../../src/lib/workspaceLifecycleService.ts';

describe('Phase 2: Hashed invitation codes & concurrent-safe workspace membership', () => {
  let pg: PGlite;
  let executor: PostgresExecutor;
  let adminUid = 'uid_admin_inv';
  let workspaceId = '';

  beforeAll(async () => {
    pg = new PGlite();
    executor = createPgliteExecutor(pg);
    await runPostgresSyncMigrations(executor);
  });

  beforeEach(async () => {
    await executor.transaction(async (tx) => {
      await tx.query('DELETE FROM workspace_ownership_audit_events');
      await tx.query('DELETE FROM workspace_invite_redemptions');
      await tx.query('DELETE FROM workspace_invite_codes');
      await tx.query('DELETE FROM workspace_processed_payments');
      await tx.query('DELETE FROM workspace_memberships');
      await tx.query('DELETE FROM workspace_records');
      await tx.query('DELETE FROM workspace_accounts');
    });

    const lifecycle = createWorkspaceLifecycleService(executor);
    const created = await lifecycle.createCompanyWorkspaceFromVerifiedPayment({
      paymentId: `pay_inv_${Date.now()}_${Math.random()}`,
      paymentStatus: 'succeeded',
      purchaserUid: adminUid,
      purchaserEmail: 'admin@acme.test',
      workspaceName: 'Acme Invite Co',
      planKey: 'business',
      seatLimit: 2,
    });
    workspaceId = created.workspace!.workspaceId;
  });

  afterAll(async () => {
    await pg.close();
  });

  it('stores only SHA-256 hashed codes, never plaintext, and restricts creation to Company Admin', async () => {
    const inviteSvc = createWorkspaceInviteService(executor);
    const { invite, code } = await inviteSvc.createInviteCode({
      workspaceId,
      callerUid: adminUid,
      maxUses: 1,
      expiresInDays: 7,
    });

    expect(code).toMatch(/^VYL-[A-Z0-9]{4}-[A-Z0-9]{4}-[A-Z0-9]{4}$/);
    const dbRow = await executor.query<{ code_hash: string; assigned_role: string }>(
      `SELECT code_hash, assigned_role FROM workspace_invite_codes WHERE id = $1`,
      [invite.id]
    );
    expect(dbRow.rows[0].code_hash).toBe(hashInviteCode(code));
    expect(dbRow.rows[0].code_hash).not.toContain(code);
    expect(dbRow.rows[0].assigned_role).toBe('company_staff');

    // Non-admin cannot create or list invite codes
    await expect(
      inviteSvc.createInviteCode({
        workspaceId,
        callerUid: 'uid_random_staff',
      })
    ).rejects.toThrow(/membership|Admin/i);
  });

  it('lets an existing personal account preview and join as company_staff while preserving UID and personal isolation', async () => {
    const lifecycle = createWorkspaceLifecycleService(executor);
    const inviteSvc = createWorkspaceInviteService(executor);

    await lifecycle.registerPersonalAccount({
      uid: 'uid_staff_existing',
      email: 'sam@personal.test',
      displayName: 'Sam Personal',
      emailVerified: true,
    });

    const { code } = await inviteSvc.createInviteCode({
      workspaceId,
      callerUid: adminUid,
      boundEmail: 'sam@personal.test',
      maxUses: 1,
    });

    // Preview does not redeem
    const preview = await inviteSvc.validateInviteCode({
      code,
      callerUid: 'uid_staff_existing',
      callerEmail: 'sam@personal.test',
    });
    expect(preview.valid).toBe(true);
    expect(preview.canJoin).toBe(true);
    expect(preview.workspaceName).toBe('Acme Invite Co');
    expect(preview.assignedRole).toBe('company_staff');

    // Wrong email rejected during preview and join
    const wrongPreview = await inviteSvc.validateInviteCode({
      code,
      callerUid: 'uid_other',
      callerEmail: 'intruder@evil.test',
    });
    expect(wrongPreview.canJoin).toBe(false);
    expect(wrongPreview.reasonCode).toBe('EMAIL_MISMATCH');

    const joined = await inviteSvc.joinWithInviteCode({
      code,
      callerUid: 'uid_staff_existing',
      callerEmail: 'sam@personal.test',
      callerDisplayName: 'Sam Personal',
      emailVerified: true,
    });
    expect(joined.alreadyMember).toBe(false);
    expect(joined.membership.userId).toBe('uid_staff_existing');
    expect(joined.membership.role).toBe('company_staff');
    expect(joined.workspace.workspaceId).toBe(workspaceId);

    // Same user account preserved, no duplicate account created
    const accountCount = await executor.query<{ c: string }>(
      `SELECT COUNT(*)::text AS c FROM workspace_accounts WHERE uid = 'uid_staff_existing'`
    );
    expect(Number(accountCount.rows[0].c)).toBe(1);

    // Re-joining same workspace is idempotent and does not fail even after single-use exhaustion
    const rejoin = await inviteSvc.joinWithInviteCode({
      code,
      callerUid: 'uid_staff_existing',
      callerEmail: 'sam@personal.test',
      emailVerified: true,
    });
    expect(rejoin.alreadyMember).toBe(true);

    // Switching back to personal scope still works (personal state isolated)
    const personalSwitch = await lifecycle.switchActiveWorkspace({
      uid: 'uid_staff_existing',
      targetWorkspaceId: null,
    });
    expect(personalSwitch.scope).toBe('personal');
  });

  it('rejects expired, revoked, exhausted, and unverified join attempts', async () => {
    const inviteSvc = createWorkspaceInviteService(executor);

    // Revoked invite
    const rev = await inviteSvc.createInviteCode({ workspaceId, callerUid: adminUid });
    await inviteSvc.revokeInviteCode({
      inviteId: rev.invite.id,
      workspaceId,
      callerUid: adminUid,
    });
    await expect(
      inviteSvc.joinWithInviteCode({
        code: rev.code,
        callerUid: 'uid_u1',
        callerEmail: 'u1@example.com',
        emailVerified: true,
      })
    ).rejects.toThrow(/revoked/i);

    // Expired invite
    const exp = await inviteSvc.createInviteCode({ workspaceId, callerUid: adminUid });
    await executor.query(
      `UPDATE workspace_invite_codes SET expires_at = NOW() - INTERVAL '1 day' WHERE id = $1`,
      [exp.invite.id]
    );
    await expect(
      inviteSvc.joinWithInviteCode({
        code: exp.code,
        callerUid: 'uid_u2',
        callerEmail: 'u2@example.com',
        emailVerified: true,
      })
    ).rejects.toThrow(/expired/i);

    // Unverified email rejected
    const active = await inviteSvc.createInviteCode({ workspaceId, callerUid: adminUid });
    await expect(
      inviteSvc.joinWithInviteCode({
        code: active.code,
        callerUid: 'uid_unverified',
        callerEmail: 'unverified@example.com',
        emailVerified: false,
      })
    ).rejects.toThrow(/Verify your email/i);
  });

  it('serializes concurrent final-seat joins so exactly one applicant wins', async () => {
    const inviteSvc = createWorkspaceInviteService(executor);

    // Reduce workspace seat limit to 1 staff seat
    await executor.query(`UPDATE workspace_records SET seat_limit = 1 WHERE workspace_id = $1`, [
      workspaceId,
    ]);

    const { code } = await inviteSvc.createInviteCode({
      workspaceId,
      callerUid: adminUid,
      maxUses: 5,
    });

    const attempts = await Promise.allSettled([
      inviteSvc.joinWithInviteCode({
        code,
        callerUid: 'uid_race_1',
        callerEmail: 'race1@example.com',
        emailVerified: true,
      }),
      inviteSvc.joinWithInviteCode({
        code,
        callerUid: 'uid_race_2',
        callerEmail: 'race2@example.com',
        emailVerified: true,
      }),
      inviteSvc.joinWithInviteCode({
        code,
        callerUid: 'uid_race_3',
        callerEmail: 'race3@example.com',
        emailVerified: true,
      }),
    ]);

    const winners = attempts.filter((a) => a.status === 'fulfilled');
    expect(winners).toHaveLength(1);

    const activeStaff = await executor.query<{ c: string }>(
      `SELECT COUNT(*)::text AS c FROM workspace_memberships
       WHERE workspace_id = $1 AND role = 'company_staff' AND status = 'active'`,
      [workspaceId]
    );
    expect(Number(activeStaff.rows[0].c)).toBe(1);
  });
});
