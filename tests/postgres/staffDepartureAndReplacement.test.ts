import { PGlite } from '@electric-sql/pglite';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { runPostgresSyncMigrations } from '../../src/lib/postgresMigrations.ts';
import { createPgliteExecutor, type PostgresExecutor } from '../../src/lib/postgresPool.ts';
import {
  createStaffDepartureDriveService,
  StaffDepartureError,
} from '../../src/lib/staffDepartureDriveService.ts';
import { createWorkspaceInviteService } from '../../src/lib/workspaceInviteService.ts';
import { createWorkspaceLifecycleService } from '../../src/lib/workspaceLifecycleService.ts';

describe('Phase 5: Staff departure & replacement without impacting Admin, workspace, or subscription', () => {
  let pg: PGlite;
  let executor: PostgresExecutor;
  let workspaceId = '';
  const adminUid = 'uid_admin_dep';
  const departingUid = 'uid_staff_leaving';
  const remainingUid = 'uid_staff_staying';
  const replacementUid = 'uid_staff_new';

  beforeAll(async () => {
    pg = new PGlite();
    executor = createPgliteExecutor(pg);
    await runPostgresSyncMigrations(executor);
  });

  beforeEach(async () => {
    await executor.transaction(async (tx) => {
      await tx.query('DELETE FROM workspace_ownership_audit_events');
      await tx.query('DELETE FROM workspace_drive_handover_items');
      await tx.query('DELETE FROM workspace_drive_handover_migrations');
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
      paymentId: `pay_dep_${Date.now()}_${Math.random()}`,
      paymentStatus: 'succeeded',
      purchaserUid: adminUid,
      purchaserEmail: 'admin@acme.test',
      workspaceName: 'Acme Team Co',
      planKey: 'business',
      seatLimit: 2,
    });
    workspaceId = ws.workspace!.workspaceId;

    const { code } = await inviteSvc.createInviteCode({
      workspaceId,
      callerUid: adminUid,
      maxUses: 5,
    });
    await inviteSvc.joinWithInviteCode({
      code,
      callerUid: departingUid,
      callerEmail: 'leaving@acme.test',
      emailVerified: true,
    });
    await inviteSvc.joinWithInviteCode({
      code,
      callerUid: remainingUid,
      callerEmail: 'staying@acme.test',
      emailVerified: true,
    });
  });

  afterAll(async () => {
    await pg.close();
  });

  it('prevents revoking the Company Admin or allowing Staff to remove other Staff', async () => {
    const svc = createStaffDepartureDriveService(executor);

    await expect(
      svc.processStaffDeparture({
        workspaceId,
        callerUid: adminUid,
        departingStaffUid: adminUid,
      })
    ).rejects.toBeInstanceOf(StaffDepartureError);

    await expect(
      svc.processStaffDeparture({
        workspaceId,
        callerUid: remainingUid,
        departingStaffUid: departingUid,
      })
    ).rejects.toThrow(/Company Admin/i);
  });

  it('revokes departing Staff, frees their seat for replacement, initiates targeted Drive handover, and leaves Admin/workspace/subscription untouched', async () => {
    const svc = createStaffDepartureDriveService(executor);
    const lifecycle = createWorkspaceLifecycleService(executor);
    const inviteSvc = createWorkspaceInviteService(executor);

    const result = await svc.processStaffDeparture({
      workspaceId,
      callerUid: adminUid,
      departingStaffUid: departingUid,
      destinationOwnerUid: remainingUid,
      reason: 'offboarding',
      memberDriveInspector: async () => ({
        memberFolderId: 'fld_member_leaving',
        driveType: 'my_drive_personal',
        totalFiles: 3,
        employeeOwnedFiles: 2,
        companyOrSharedFiles: 1,
        handoverRequired: true,
        files: [
          {
            driveId: 'f_emp_1',
            name: 'contacts_part_0001.parquet',
            ownerCategory: 'employee_owned',
            requiresHandover: true,
          },
          {
            driveId: 'f_emp_2',
            name: 'deals_part_0001.parquet',
            ownerCategory: 'employee_owned',
            requiresHandover: true,
          },
          {
            driveId: 'f_shared_1',
            name: 'manifest.json',
            ownerCategory: 'company_or_shared',
            requiresHandover: false,
          },
        ],
      }),
    });

    expect(result.departedMembership.status).toBe('revoked');
    expect(result.seatReleased).toBe(true);
    expect(result.handoverMigration).not.toBeNull();
    expect(result.handoverMigration?.handoverKind).toBe('staff_departure');
    expect(result.handoverMigration?.sourceOwnerUid).toBe(departingUid);
    expect(result.handoverMigration?.destinationOwnerUid).toBe(remainingUid);

    // Departing user's personal account UID preserved, active_workspace_id cleared
    const departedAcct = await lifecycle.getAccount(departingUid);
    expect(departedAcct?.uid).toBe(departingUid);
    expect(departedAcct?.activeWorkspaceId).toBeNull();

    // Departing user cannot switch back into company workspace
    await expect(
      lifecycle.switchActiveWorkspace({
        uid: departingUid,
        targetWorkspaceId: workspaceId,
      })
    ).rejects.toThrow(/active member/i);

    // Admin, workspace, subscription & remaining staff remain untouched
    const ws = await lifecycle.getWorkspace(workspaceId);
    expect(ws?.companyAdminUid).toBe(adminUid);
    expect(ws?.subscriptionStatus).toBe('active');
    expect(ws?.planKey).toBe('business');
    expect(ws?.seatLimit).toBe(2);

    const remainingMem = await lifecycle.getMembership(workspaceId, remainingUid);
    expect(remainingMem?.status).toBe('active');
    expect(remainingMem?.role).toBe('company_staff');

    // Released seat can now be occupied by a replacement Staff member!
    const { code } = await inviteSvc.createInviteCode({
      workspaceId,
      callerUid: adminUid,
      maxUses: 1,
    });
    const replaced = await inviteSvc.joinWithInviteCode({
      code,
      callerUid: replacementUid,
      callerEmail: 'replacement@acme.test',
      emailVerified: true,
    });
    expect(replaced.membership.status).toBe('active');
    expect(replaced.membership.role).toBe('company_staff');
  });
});
