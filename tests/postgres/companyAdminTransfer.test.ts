import { PGlite } from '@electric-sql/pglite';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import {
  AdminTransferError,
  createAdminTransferService,
} from '../../src/lib/adminTransferService.ts';
import { runPostgresSyncMigrations } from '../../src/lib/postgresMigrations.ts';
import { createPgliteExecutor, type PostgresExecutor } from '../../src/lib/postgresPool.ts';
import { createWorkspaceInviteService } from '../../src/lib/workspaceInviteService.ts';
import { createWorkspaceLifecycleService } from '../../src/lib/workspaceLifecycleService.ts';

describe('Phase 3: Company Admin 2-step transfer & single-admin invariant', () => {
  let pg: PGlite;
  let executor: PostgresExecutor;
  let workspaceId = '';
  const adminUid = 'uid_old_admin';
  const staffUid = 'uid_new_admin';

  beforeAll(async () => {
    pg = new PGlite();
    executor = createPgliteExecutor(pg);
    await runPostgresSyncMigrations(executor);
  });

  beforeEach(async () => {
    await executor.transaction(async (tx) => {
      await tx.query('DELETE FROM workspace_ownership_audit_events');
      await tx.query('DELETE FROM workspace_authority_outbox');
      await tx.query('DELETE FROM workspace_admin_transfers');
      await tx.query('DELETE FROM workspace_invite_redemptions');
      await tx.query('DELETE FROM workspace_invite_codes');
      await tx.query('DELETE FROM workspace_processed_payments');
      await tx.query('DELETE FROM workspace_memberships');
      await tx.query('DELETE FROM workspace_records');
      await tx.query('DELETE FROM workspace_accounts');
    });

    const lifecycle = createWorkspaceLifecycleService(executor);
    const inviteSvc = createWorkspaceInviteService(executor);
    const ws = await lifecycle.createCompanyWorkspaceFromVerifiedPayment({
      paymentId: `pay_tx_${Date.now()}_${Math.random()}`,
      paymentStatus: 'succeeded',
      purchaserUid: adminUid,
      purchaserEmail: 'old@acme.test',
      workspaceName: 'Transfer Co',
      planKey: 'business',
      seatLimit: 5,
    });
    workspaceId = ws.workspace!.workspaceId;

    const { code } = await inviteSvc.createInviteCode({ workspaceId, callerUid: adminUid });
    await inviteSvc.joinWithInviteCode({
      code,
      callerUid: staffUid,
      callerEmail: 'new@acme.test',
      callerDisplayName: 'New Admin',
      emailVerified: true,
    });
  });

  afterAll(async () => {
    await pg.close();
  });

  it('blocks transfer if step-up auth is stale or target is from another workspace', async () => {
    const svc = createAdminTransferService(executor);

    // Stale recent auth (> 15 minutes ago)
    await expect(
      svc.initiateTransfer({
        workspaceId,
        callerUid: adminUid,
        proposedAdminUid: staffUid,
        verifiedAuthTimeSec: Math.floor((Date.now() - 30 * 60 * 1000) / 1000),
      })
    ).rejects.toMatchObject({ code: 'STEP_UP_AUTH_REQUIRED' });

    // Cross-workspace user rejected
    const readiness = await svc.checkReadiness({
      workspaceId,
      callerUid: adminUid,
      proposedAdminUid: 'uid_outsider_ws2',
    });
    expect(readiness.eligible).toBe(false);
    expect(readiness.blockers.length).toBeGreaterThan(0);

    // Staff cannot initiate transfer
    await expect(
      svc.initiateTransfer({
        workspaceId,
        callerUid: staffUid,
        proposedAdminUid: adminUid,
        verifiedAuthTimeSec: Math.floor(Date.now() / 1000),
      })
    ).rejects.toThrow(/Company Admin/i);
  });

  it('completes 2-step initiate + confirm transfer atomically, keeps single active admin, and preserves platform super admin flag', async () => {
    const svc = createAdminTransferService(executor);

    // Mark old admin as Platform Super Admin — customer transfer MUST NOT grant or revoke this flag
    await executor.query(
      `UPDATE workspace_accounts SET is_platform_super_admin = TRUE WHERE uid = $1`,
      [adminUid]
    );

    const initiated = await svc.initiateTransfer({
      workspaceId,
      callerUid: adminUid,
      proposedAdminUid: staffUid,
      verifiedAuthTimeSec: Math.floor(Date.now() / 1000),
      idempotencyKey: 'idem_tx_1',
    });
    expect(initiated.transfer.status).toBe('drive_readiness_checked');
    expect(initiated.confirmToken.length).toBeGreaterThan(16);

    // Wrong confirmation token blocked
    await expect(
      svc.confirmTransfer({
        workspaceId,
        callerUid: adminUid,
        transferId: initiated.transfer.id,
        confirmToken: 'wrong-token-value',
      })
    ).rejects.toBeInstanceOf(AdminTransferError);

    let syncedCalls = 0;
    const completed = await svc.confirmTransfer({
      workspaceId,
      callerUid: adminUid,
      transferId: initiated.transfer.id,
      confirmToken: initiated.confirmToken,
      syncFirestoreFn: async () => {
        syncedCalls += 1;
      },
    });
    expect(completed.status).toBe('completed');
    expect(completed.firestoreSyncStatus).toBe('synced');
    expect(syncedCalls).toBe(1);

    // Single active Admin invariant
    const activeAdmins = await executor.query<{ user_id: string }>(
      `SELECT user_id FROM workspace_memberships
       WHERE workspace_id = $1 AND role = 'company_admin' AND status = 'active'`,
      [workspaceId]
    );
    expect(activeAdmins.rows).toEqual([{ user_id: staffUid }]);

    // Old Admin demoted to active company_staff
    const oldMem = await executor.query<{ role: string; status: string }>(
      `SELECT role, status FROM workspace_memberships WHERE workspace_id = $1 AND user_id = $2`,
      [workspaceId, adminUid]
    );
    expect(oldMem.rows[0]).toEqual({ role: 'company_staff', status: 'active' });

    // Workspace admin pointer updated
    const ws = await executor.query<{ company_admin_uid: string }>(
      `SELECT company_admin_uid FROM workspace_records WHERE workspace_id = $1`,
      [workspaceId]
    );
    expect(ws.rows[0].company_admin_uid).toBe(staffUid);

    // Platform Super Admin separation strictly preserved
    const accts = await executor.query<{ uid: string; is_platform_super_admin: boolean }>(
      `SELECT uid, is_platform_super_admin FROM workspace_accounts WHERE uid IN ($1, $2) ORDER BY uid`,
      [adminUid, staffUid]
    );
    expect(accts.rows.find((r) => r.uid === adminUid)?.is_platform_super_admin).toBe(true);
    expect(accts.rows.find((r) => r.uid === staffUid)?.is_platform_super_admin).toBe(false);

    // Reusing confirmation token rejected
    await expect(
      svc.confirmTransfer({
        workspaceId,
        callerUid: adminUid,
        transferId: initiated.transfer.id,
        confirmToken: initiated.confirmToken,
      })
    ).rejects.toThrow(/cannot be confirmed|already been used/i);
  });

  it('keeps PG transfer recoverable and single-admin safe when Firestore sync fails, then recovers on retry', async () => {
    const svc = createAdminTransferService(executor);
    const initiated = await svc.initiateTransfer({
      workspaceId,
      callerUid: adminUid,
      proposedAdminUid: staffUid,
      verifiedAuthTimeSec: Math.floor(Date.now() / 1000),
    });

    const partial = await svc.confirmTransfer({
      workspaceId,
      callerUid: adminUid,
      transferId: initiated.transfer.id,
      confirmToken: initiated.confirmToken,
      syncFirestoreFn: async () => {
        throw new Error('Firestore temporarily unavailable');
      },
    });
    expect(partial.status).toBe('failed_recoverable');
    expect(partial.firestoreSyncStatus).toBe('failed_retryable');
    expect(partial.retryCount).toBe(1);

    // Still strictly ONE active Company Admin
    const admins = await executor.query<{ c: string }>(
      `SELECT COUNT(*)::text AS c FROM workspace_memberships
       WHERE workspace_id = $1 AND role = 'company_admin' AND status = 'active'`,
      [workspaceId]
    );
    expect(Number(admins.rows[0].c)).toBe(1);

    // Retry succeeds and marks completed
    const recovered = await svc.retryFirestoreSync({
      workspaceId,
      callerUid: staffUid,
      transferId: initiated.transfer.id,
      syncFirestoreFn: async () => undefined,
    });
    expect(recovered.status).toBe('completed');
    expect(recovered.firestoreSyncStatus).toBe('synced');
  });

  it('rejects expired confirmation tokens and concurrent duplicate active transfers', async () => {
    const svc = createAdminTransferService(executor);
    const initiated = await svc.initiateTransfer({
      workspaceId,
      callerUid: adminUid,
      proposedAdminUid: staffUid,
      verifiedAuthTimeSec: Math.floor(Date.now() / 1000),
    });

    // Second concurrent transfer rejected
    await expect(
      svc.initiateTransfer({
        workspaceId,
        callerUid: adminUid,
        proposedAdminUid: staffUid,
        verifiedAuthTimeSec: Math.floor(Date.now() / 1000),
      })
    ).rejects.toMatchObject({ code: 'TRANSFER_NOT_READY' });

    // Force token expiry
    await executor.query(
      `UPDATE workspace_admin_transfers SET confirm_token_expires_at = NOW() - INTERVAL '5 minutes' WHERE id = $1`,
      [initiated.transfer.id]
    );
    await expect(
      svc.confirmTransfer({
        workspaceId,
        callerUid: adminUid,
        transferId: initiated.transfer.id,
        confirmToken: initiated.confirmToken,
      })
    ).rejects.toMatchObject({ code: 'TOKEN_EXPIRED' });
  });
});
