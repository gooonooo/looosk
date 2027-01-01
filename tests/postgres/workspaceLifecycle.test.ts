import { PGlite } from '@electric-sql/pglite';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import {
  getPostgresMigrationStatus,
  REQUIRED_SYNC_TABLES,
  runPostgresSyncMigrations,
} from '../../src/lib/postgresMigrations.ts';
import { createPgliteExecutor, type PostgresExecutor } from '../../src/lib/postgresPool.ts';
import {
  createWorkspaceLifecycleService,
  sanitizeAuditDetails,
  WorkspaceLifecycleError,
} from '../../src/lib/workspaceLifecycleService.ts';

describe('Phase 1: Personal account & company workspace lifecycle', () => {
  let pg: PGlite;
  let executor: PostgresExecutor;

  beforeAll(async () => {
    pg = new PGlite();
    executor = createPgliteExecutor(pg);
    const mig = await runPostgresSyncMigrations(executor);
    expect(mig.currentVersion).toBeGreaterThanOrEqual(12);
    const status = await getPostgresMigrationStatus(executor);
    expect(status.upToDate).toBe(true);
    expect(REQUIRED_SYNC_TABLES).toContain('workspace_accounts');
    expect(REQUIRED_SYNC_TABLES).toContain('workspace_memberships');
    expect(REQUIRED_SYNC_TABLES).toContain('workspace_admin_transfers');
    expect(REQUIRED_SYNC_TABLES).toContain('workspace_drive_handover_migrations');
    expect(REQUIRED_SYNC_TABLES).toContain('workspace_ownership_audit_events');
  });

  beforeEach(async () => {
    await executor.transaction(async (tx) => {
      await tx.query('DELETE FROM workspace_ownership_audit_events');
      await tx.query('DELETE FROM workspace_processed_payments');
      await tx.query('DELETE FROM workspace_memberships');
      await tx.query('DELETE FROM workspace_records');
      await tx.query('DELETE FROM workspace_accounts');
    });
  });

  afterAll(async () => {
    await pg.close();
  });

  it('registers a pure personal account without creating a workspace or assigning company_admin', async () => {
    const svc = createWorkspaceLifecycleService(executor);
    const res = await svc.registerPersonalAccount({
      uid: 'uid_personal_1',
      email: 'Alice@Example.com',
      displayName: 'Alice',
      emailVerified: false,
    });

    expect(res.created).toBe(true);
    expect(res.account.accountType).toBe('personal');
    expect(res.account.activeWorkspaceId).toBeNull();
    expect(res.account.email).toBe('alice@example.com');
    expect(res.account.isPlatformSuperAdmin).toBe(false);

    const workspaces = await svc.listUserWorkspaces('uid_personal_1');
    expect(workspaces).toHaveLength(0);

    const wsCount = await executor.query<{ c: string }>('SELECT COUNT(*)::text AS c FROM workspace_records');
    expect(Number(wsCount.rows[0].c)).toBe(0);

    const memCount = await executor.query<{ c: string }>('SELECT COUNT(*)::text AS c FROM workspace_memberships');
    expect(Number(memCount.rows[0].c)).toBe(0);

    // Idempotent re-registration preserves account without duplicating
    const again = await svc.registerPersonalAccount({
      uid: 'uid_personal_1',
      email: 'alice@example.com',
      displayName: 'Alice Updated',
      emailVerified: true,
    });
    expect(again.created).toBe(false);
    expect(again.account.emailVerified).toBe(true);
    expect(again.account.displayName).toBe('Alice Updated');
  });

  it('never creates a workspace for pending or failed payments', async () => {
    const svc = createWorkspaceLifecycleService(executor);

    const pendingRes = await svc.createCompanyWorkspaceFromVerifiedPayment({
      paymentId: 'pay_pending_1',
      paymentStatus: 'pending',
      purchaserUid: 'uid_buyer_1',
      purchaserEmail: 'buyer1@example.com',
      workspaceName: 'Pending Co',
      planKey: 'starter',
      seatLimit: 5,
    });
    expect(pendingRes.created).toBe(false);
    expect(pendingRes.workspace).toBeNull();

    const failedRes = await svc.createCompanyWorkspaceFromVerifiedPayment({
      paymentId: 'pay_failed_1',
      paymentStatus: 'failed',
      purchaserUid: 'uid_buyer_1',
      purchaserEmail: 'buyer1@example.com',
      workspaceName: 'Failed Co',
      planKey: 'starter',
      seatLimit: 5,
    });
    expect(failedRes.created).toBe(false);
    expect(failedRes.workspace).toBeNull();

    const wsCount = await executor.query<{ c: string }>('SELECT COUNT(*)::text AS c FROM workspace_records');
    expect(Number(wsCount.rows[0].c)).toBe(0);

    const audits = await executor.query<{ result: string; failure_code: string }>(
      `SELECT result, failure_code FROM workspace_ownership_audit_events ORDER BY created_at ASC`
    );
    expect(audits.rows.map((r) => r.failure_code)).toEqual(['PAYMENT_PENDING', 'PAYMENT_FAILED']);
  });

  it('creates exactly one workspace and assigns purchaser as company_admin on succeeded payment, idempotently', async () => {
    const svc = createWorkspaceLifecycleService(executor);

    const first = await svc.createCompanyWorkspaceFromVerifiedPayment({
      paymentId: 'pay_ok_123',
      paymentStatus: 'succeeded',
      purchaserUid: 'uid_owner_1',
      purchaserEmail: 'owner@acme.test',
      purchaserDisplayName: 'Acme Owner',
      workspaceName: 'Acme Corp',
      planKey: 'business',
      seatLimit: 10,
    });

    expect(first.created).toBe(true);
    expect(first.duplicate).toBe(false);
    expect(first.workspace?.companyAdminUid).toBe('uid_owner_1');
    expect(first.workspace?.subscriptionStatus).toBe('active');
    expect(first.workspace?.seatLimit).toBe(10);
    expect(first.membership?.role).toBe('company_admin');
    expect(first.membership?.status).toBe('active');

    // Duplicate webhook delivery must be strictly idempotent
    const dup = await svc.createCompanyWorkspaceFromVerifiedPayment({
      paymentId: 'pay_ok_123',
      paymentStatus: 'succeeded',
      purchaserUid: 'uid_owner_1',
      purchaserEmail: 'owner@acme.test',
      workspaceName: 'Acme Corp Duplicate',
      planKey: 'business',
      seatLimit: 10,
    });
    expect(dup.created).toBe(false);
    expect(dup.duplicate).toBe(true);
    expect(dup.workspace?.workspaceId).toBe(first.workspace?.workspaceId);

    const wsCount = await executor.query<{ c: string }>('SELECT COUNT(*)::text AS c FROM workspace_records');
    expect(Number(wsCount.rows[0].c)).toBe(1);

    const account = await svc.getAccount('uid_owner_1');
    expect(account?.accountType).toBe('company_admin');
    expect(account?.activeWorkspaceId).toBe(first.workspace?.workspaceId);
  });

  it('enforces single active company_admin per workspace at the PostgreSQL index level', async () => {
    const svc = createWorkspaceLifecycleService(executor);
    const created = await svc.createCompanyWorkspaceFromVerifiedPayment({
      paymentId: 'pay_single_admin',
      paymentStatus: 'succeeded',
      purchaserUid: 'uid_admin_a',
      purchaserEmail: 'admina@example.com',
      workspaceName: 'Single Admin Co',
      planKey: 'starter',
      seatLimit: 5,
    });
    const wsId = created.workspace!.workspaceId;

    await expect(
      executor.query(
        `INSERT INTO workspace_memberships (workspace_id, user_id, role, status, email, display_name)
         VALUES ($1, 'uid_admin_b', 'company_admin', 'active', 'b@example.com', 'B')`,
        [wsId]
      )
    ).rejects.toThrow();
  });

  it('validates workspace switching strictly against active membership and supports returning to personal scope', async () => {
    const svc = createWorkspaceLifecycleService(executor);
    const ws = await svc.createCompanyWorkspaceFromVerifiedPayment({
      paymentId: 'pay_switch_1',
      paymentStatus: 'succeeded',
      purchaserUid: 'uid_owner_s',
      purchaserEmail: 'owner@s.test',
      workspaceName: 'Switch Co',
      planKey: 'starter',
      seatLimit: 3,
    });
    await svc.registerPersonalAccount({
      uid: 'uid_outsider',
      email: 'outsider@example.com',
      emailVerified: true,
    });

    // Outsider cannot switch into Switch Co
    await expect(
      svc.switchActiveWorkspace({
        uid: 'uid_outsider',
        targetWorkspaceId: ws.workspace!.workspaceId,
      })
    ).rejects.toBeInstanceOf(WorkspaceLifecycleError);

    // Owner can return to personal scope and switch back
    const toPersonal = await svc.switchActiveWorkspace({
      uid: 'uid_owner_s',
      targetWorkspaceId: null,
    });
    expect(toPersonal.scope).toBe('personal');
    expect(toPersonal.activeWorkspaceId).toBeNull();

    const back = await svc.switchActiveWorkspace({
      uid: 'uid_owner_s',
      targetWorkspaceId: ws.workspace!.workspaceId,
    });
    expect(back.scope).toBe('company');
    expect(back.role).toBe('company_admin');
  });

  it('strips sensitive keys when writing ownership audit details', () => {
    const sanitized = sanitizeAuditDetails({
      planKey: 'business',
      accessToken: 'ya29.secret',
      refresh_token: '1//secret',
      clientSecret: 'super-secret',
      totpCode: '123456',
      apiKey: 'AIzaSecret',
      seatLimit: 5,
    });
    expect(sanitized).toEqual({ planKey: 'business', seatLimit: 5 });
  });
});
