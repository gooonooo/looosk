import { PGlite } from '@electric-sql/pglite';
import pgModule from 'pg';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import {
  AdminTransferError,
  createAdminTransferService,
  defaultDriveReadinessInspector,
  validateVerifiedAuthTime,
} from '../../src/lib/adminTransferService.ts';
import { verifyFirebaseIdTokenWithAdmin } from '../../src/lib/firestoreApi.ts';
import { runPostgresSyncMigrations } from '../../src/lib/postgresMigrations.ts';
import {
  createPgPoolExecutor,
  createPgliteExecutor,
  type PostgresExecutor,
} from '../../src/lib/postgresPool.ts';
import {
  defaultMemberDriveInspector,
  StaffDepartureError,
} from '../../src/lib/staffDepartureDriveService.ts';
import { createWorkspaceInviteService } from '../../src/lib/workspaceInviteService.ts';
import { createWorkspaceLifecycleService } from '../../src/lib/workspaceLifecycleService.ts';
import { createApp } from '../../server.ts';
import http from 'node:http';

describe('Phase 1 Critical Security & Database Remediation', () => {
  let pg: PGlite;
  let executor: PostgresExecutor;
  let workspaceId = '';
  const adminUid = 'uid_sec_admin';
  const staffUid = 'uid_sec_staff';

  beforeAll(async () => {
    pg = new PGlite();
    executor = createPgliteExecutor(pg);
    await runPostgresSyncMigrations(executor);
  });

  beforeEach(async () => {
    await executor.transaction(async (tx) => {
      await tx.query('DELETE FROM workspace_ownership_audit_events');
      await tx.query('DELETE FROM workspace_admin_transfers');
      await tx.query('DELETE FROM workspace_drive_files');
      await tx.query('DELETE FROM workspace_member_drive_folders');
      await tx.query('DELETE FROM workspace_drive_connections');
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
      paymentId: `pay_sec_${Date.now()}_${Math.random()}`,
      paymentStatus: 'succeeded',
      purchaserUid: adminUid,
      purchaserEmail: 'admin@sec.test',
      workspaceName: 'Security Remediation Co',
      planKey: 'business',
      seatLimit: 5,
    });
    workspaceId = ws.workspace!.workspaceId;
    const { code } = await inviteSvc.createInviteCode({ workspaceId, callerUid: adminUid });
    await inviteSvc.joinWithInviteCode({
      code,
      callerUid: staffUid,
      callerEmail: 'staff@sec.test',
      emailVerified: true,
    });
  });

  afterAll(async () => {
    await pg.close();
  });

  it('1. rejects spoofed recentAuthAtIso and missing/stale Firebase auth_time on HTTP initiate route', async () => {
    let mockedCallerAuthTime: number | undefined = Math.floor(Date.now() / 1000) - 3600; // stale (1h old)
    const app = await createApp({
      postgresExecutor: executor,
      startArchiveScheduler: false,
      verifyMasterToken: async () => ({
        uid: adminUid,
        email: 'admin@sec.test',
        emailVerified: true,
        role: 'company_admin',
        companyId: workspaceId,
        status: 'active',
        ...(mockedCallerAuthTime !== undefined ? { authTime: mockedCallerAuthTime } : {}),
      }),
    });

    const server = http.createServer(app);
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const addr = server.address() as { port: number };
    const base = `http://127.0.0.1:${addr.port}`;

    try {
      // Spoofed recentAuthAtIso MUST be rejected by strict schema with 400
      const spoofResp = await fetch(`${base}/api/workspace/${workspaceId}/admin/transfer/initiate`, {
        method: 'POST',
        headers: {
          Authorization: 'Bearer test-token',
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({
          proposedAdminUid: staffUid,
          recentAuthAtIso: new Date().toISOString(),
        }),
      });
      expect(spoofResp.status).toBe(400);

      // Stale verified token auth_time (1 hour ago) MUST fail with 403 STEP_UP_AUTH_REQUIRED
      const staleResp = await fetch(`${base}/api/workspace/${workspaceId}/admin/transfer/initiate`, {
        method: 'POST',
        headers: {
          Authorization: 'Bearer stale-stolen-token',
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({ proposedAdminUid: staffUid }),
      });
      expect(staleResp.status).toBe(403);
      const staleJson = (await staleResp.json()) as { code?: string };
      expect(staleJson.code).toBe('STEP_UP_AUTH_REQUIRED');

      // Missing auth_time MUST fail closed (never default to now)
      mockedCallerAuthTime = undefined;
      const missingResp = await fetch(`${base}/api/workspace/${workspaceId}/admin/transfer/initiate`, {
        method: 'POST',
        headers: {
          Authorization: 'Bearer no-auth-time-token',
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({ proposedAdminUid: staffUid }),
      });
      expect(missingResp.status).toBe(403);
      const missingJson = (await missingResp.json()) as { code?: string };
      expect(missingJson.code).toBe('STEP_UP_AUTH_REQUIRED');

      // Fresh verified auth_time succeeds with 201
      mockedCallerAuthTime = Math.floor(Date.now() / 1000) - 60;
      const okResp = await fetch(`${base}/api/workspace/${workspaceId}/admin/transfer/initiate`, {
        method: 'POST',
        headers: {
          Authorization: 'Bearer fresh-token',
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({ proposedAdminUid: staffUid }),
      });
      expect(okResp.status).toBe(201);
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    }
  });

  it('2. extracts Firebase auth_time from verified ID token and validates all timestamp boundaries', async () => {
    const nowMs = Date.now();
    const nowSec = Math.floor(nowMs / 1000);

    const caller = await verifyFirebaseIdTokenWithAdmin('fake-jwt', {
      adminAuthOverride: {
        verifyIdToken: async () => ({
          uid: 'uid_verified_1',
          email: 'v@sec.test',
          email_verified: true,
          auth_time: nowSec - 120,
        }),
      },
      allowIdentityToolkitFallbackWhenUnconfigured: false,
    });
    expect(caller?.authTime).toBe(nowSec - 120);

    expect(validateVerifiedAuthTime(nowSec - 60, nowMs)).toEqual({ valid: true });
    expect(validateVerifiedAuthTime(nowSec - 16 * 60, nowMs)).toEqual({
      valid: false,
      reason: 'STALE_AUTH_TIME',
    });
    expect(validateVerifiedAuthTime(nowSec + 120, nowMs)).toEqual({
      valid: false,
      reason: 'FUTURE_AUTH_TIME',
    });
    expect(validateVerifiedAuthTime(undefined, nowMs)).toEqual({
      valid: false,
      reason: 'MISSING_AUTH_TIME',
    });
    expect(validateVerifiedAuthTime(0, nowMs)).toEqual({
      valid: false,
      reason: 'INVALID_AUTH_TIME',
    });
    expect(validateVerifiedAuthTime(Number.NaN, nowMs)).toEqual({
      valid: false,
      reason: 'INVALID_AUTH_TIME',
    });
  });

  it('3. executes both corrected Drive inspector SQL queries against real Migration 004 schema and throws 503 on DB error', async () => {
    // Disconnected workspace returns ready/disconnected without SQL error
    const disconnected = await defaultDriveReadinessInspector(executor, {
      workspaceId,
      currentAdminUid: adminUid,
      proposedAdminUid: staffUid,
    });
    expect(disconnected.driveType).toBe('disconnected');

    // Insert real Migration 004 connection, member folder, and files
    await executor.query(
      `INSERT INTO workspace_drive_connections (
         workspace_id, google_account_id, root_folder_id, workspace_root_folder_id,
         members_folder_id, connection_status, connected_by_user_id
       ) VALUES ($1, 'admin@gmail.com', 'root_fld_1', 'ws_root_1', 'members_fld_1', 'connected', $2)`,
      [workspaceId, adminUid]
    );
    await executor.query(
      `INSERT INTO workspace_member_drive_folders (
         workspace_id, user_id, member_root_folder_id, crm_folder_id, provision_status, access_status
       ) VALUES ($1, $2, 'member_root_staff_1', 'crm_fld_staff_1', 'ready', 'active')`,
      [workspaceId, staffUid]
    );
    await executor.query(
      `INSERT INTO workspace_drive_files (
         workspace_id, owner_uid, parent_folder_id, subfolder_kind,
         drive_file_id, original_filename, is_shared
       ) VALUES
         ($1, $2, 'crm_fld_staff_1', 'crm', 'file_emp_1', 'contacts_part_0001.parquet', FALSE),
         ($1, $2, 'shared_fld_1', 'shared', 'file_shr_1', 'manifest.json', TRUE)`,
      [workspaceId, staffUid]
    );

    const readiness = await defaultDriveReadinessInspector(executor, {
      workspaceId,
      currentAdminUid: adminUid,
      proposedAdminUid: staffUid,
    });
    expect(readiness.driveType).toBe('my_drive');
    expect(readiness.oauthReauthorizationRequired).toBe(true);
    expect(readiness.warnings[0]).toMatch(/Shared Drives from My Drive/i);

    const inspection = await defaultMemberDriveInspector(executor, {
      workspaceId,
      departingStaffUid: staffUid,
    });
    expect(inspection.memberFolderId).toBe('member_root_staff_1');
    expect(inspection.totalFiles).toBe(2);
    expect(inspection.employeeOwnedFiles).toBe(1);
    expect(inspection.companyOrSharedFiles).toBe(1);
    expect(inspection.handoverRequired).toBe(true);

    // Broken DB MUST throw structured 503 — never silently return unknown / handoverRequired: false
    const brokenExecutor: PostgresExecutor = {
      ...executor,
      query: async () => {
        const err = new Error('Simulated DB error with Bearer secret_token_123') as Error & { code: string };
        err.code = '42703';
        throw err;
      },
    };
    const errSpy = vi.spyOn(console, 'error').mockImplementation(() => undefined);
    try {
      await expect(
        defaultDriveReadinessInspector(brokenExecutor, {
          workspaceId,
          currentAdminUid: adminUid,
          proposedAdminUid: staffUid,
        })
      ).rejects.toMatchObject({ status: 503, code: 'DRIVE_READINESS_DB_ERROR' });
      await expect(
        defaultMemberDriveInspector(brokenExecutor, {
          workspaceId,
          departingStaffUid: staffUid,
        })
      ).rejects.toMatchObject({ status: 503, code: 'MEMBER_DRIVE_INSPECTION_FAILED' });

      // Ensure error logging redacted secret bearer tokens
      for (const call of errSpy.mock.calls) {
        expect(JSON.stringify(call)).not.toContain('secret_token_123');
      }
    } finally {
      errSpy.mockRestore();
    }
  });

  it('4. rolls back ALL workspace creation writes on intermediate failure', async () => {
    const lifecycle = createWorkspaceLifecycleService(executor);
    const failPaymentId = 'pay_rollback_test_1';
    const failUid = 'uid_rollback_buyer';

    // Force intermediate failure on workspace_processed_payments insert
    const baseTx = executor.withAdvisoryLockTransaction!.bind(executor);
    const failingExecutor: PostgresExecutor = {
      ...executor,
      withAdvisoryLockTransaction: async (lockKey, fn) =>
        baseTx(lockKey, async (tx) =>
          fn({
            query: async (sql, params) => {
              if (sql.includes('INSERT INTO workspace_processed_payments')) {
                throw new Error('Injected failure mid-transaction');
              }
              return tx.query(sql, params);
            },
          })
        ),
    };

    const failingLifecycle = createWorkspaceLifecycleService(failingExecutor);
    await expect(
      failingLifecycle.createCompanyWorkspaceFromVerifiedPayment({
        paymentId: failPaymentId,
        paymentStatus: 'succeeded',
        purchaserUid: failUid,
        purchaserEmail: 'rollback@sec.test',
        workspaceName: 'Rollback Co',
        planKey: 'business',
        seatLimit: 5,
      })
    ).rejects.toThrow(/Injected failure mid-transaction/);

    // Verify ZERO partial rows exist in ANY table
    const [acct, ws, mem, pay] = await Promise.all([
      executor.query<{ c: string }>(`SELECT COUNT(*)::text AS c FROM workspace_accounts WHERE uid = $1`, [failUid]),
      executor.query<{ c: string }>(`SELECT COUNT(*)::text AS c FROM workspace_records WHERE origin_payment_id = $1`, [failPaymentId]),
      executor.query<{ c: string }>(`SELECT COUNT(*)::text AS c FROM workspace_memberships WHERE user_id = $1`, [failUid]),
      executor.query<{ c: string }>(`SELECT COUNT(*)::text AS c FROM workspace_processed_payments WHERE payment_id = $1`, [failPaymentId]),
    ]);
    expect(Number(acct.rows[0].c)).toBe(0);
    expect(Number(ws.rows[0].c)).toBe(0);
    expect(Number(mem.rows[0].c)).toBe(0);
    expect(Number(pay.rows[0].c)).toBe(0);

    // Retry succeeds cleanly after rollback
    const recovered = await lifecycle.createCompanyWorkspaceFromVerifiedPayment({
      paymentId: failPaymentId,
      paymentStatus: 'succeeded',
      purchaserUid: failUid,
      purchaserEmail: 'rollback@sec.test',
      workspaceName: 'Rollback Co',
      planKey: 'business',
      seatLimit: 5,
    });
    expect(recovered.created).toBe(true);
  });

  it('5 & 6. handles duplicate and concurrent workspace creation payments safely', async () => {
    const lifecycle = createWorkspaceLifecycleService(executor);
    const payId = 'pay_concurrent_sec_1';

    const results = await Promise.allSettled([
      lifecycle.createCompanyWorkspaceFromVerifiedPayment({
        paymentId: payId,
        paymentStatus: 'succeeded',
        purchaserUid: 'uid_conc_1',
        purchaserEmail: 'c1@sec.test',
        workspaceName: 'Concurrent Co',
        planKey: 'starter',
        seatLimit: 5,
      }),
      lifecycle.createCompanyWorkspaceFromVerifiedPayment({
        paymentId: payId,
        paymentStatus: 'succeeded',
        purchaserUid: 'uid_conc_1',
        purchaserEmail: 'c1@sec.test',
        workspaceName: 'Concurrent Co',
        planKey: 'starter',
        seatLimit: 5,
      }),
    ]);

    const fulfilled = results.filter((r) => r.status === 'fulfilled');
    expect(fulfilled.length).toBeGreaterThanOrEqual(1);
    const wsCount = await executor.query<{ c: string }>(
      `SELECT COUNT(*)::text AS c FROM workspace_records WHERE origin_payment_id = $1`,
      [payId]
    );
    expect(Number(wsCount.rows[0].c)).toBe(1);

    // Subsequent duplicate webhook returns duplicate: true
    const dup = await lifecycle.createCompanyWorkspaceFromVerifiedPayment({
      paymentId: payId,
      paymentStatus: 'succeeded',
      purchaserUid: 'uid_conc_1',
      purchaserEmail: 'c1@sec.test',
      workspaceName: 'Concurrent Co',
      planKey: 'starter',
      seatLimit: 5,
    });
    expect(dup.created).toBe(false);
    expect(dup.duplicate).toBe(true);
  });

  it('7. checks out only ONE PoolClient and releases it on lock failure and errors in real pg path', async () => {
    const queries: string[] = [];
    let released = 0;
    let connected = 0;
    let lockResponse = false;

    const fakeClient = {
      query: async (sql: string) => {
        queries.push(sql);
        if (sql.includes('pg_try_advisory_xact_lock')) {
          return { rows: [{ locked: lockResponse }], rowCount: 1 };
        }
        return { rows: [], rowCount: 0 };
      },
      release: () => {
        released += 1;
      },
    };

    const connectSpy = vi.spyOn(pgModule.Pool.prototype, 'connect').mockImplementation(async () => {
      connected += 1;
      return fakeClient as unknown as pgModule.PoolClient;
    });
    const endSpy = vi.spyOn(pgModule.Pool.prototype, 'end').mockImplementation(async () => undefined);

    const exec = createPgPoolExecutor({
      configured: true,
      connectionString: 'postgres://user:pass@localhost:5432/testdb',
      host: 'localhost',
      port: 5432,
      database: 'testdb',
      user: 'user',
      sanitizedUrl: 'postgres://user:***@localhost:5432/testdb',
      pool: {
        minConnections: 0,
        maxConnections: 1,
        idleTimeoutMs: 1000,
        connectionTimeoutMs: 1000,
        statementTimeoutMs: 5000,
        queryTimeoutMs: 5000,
        sslMode: 'disable',
      },
    });

    try {
      // Case A: lock NOT acquired -> rolls back and releases single client
      lockResponse = false;
      const notAcquired = await exec.withAdvisoryLockTransaction!('k1', async () => 'should-not-run');
      expect(notAcquired.acquired).toBe(false);
      expect(connected).toBe(1);
      expect(released).toBe(1);
      expect(queries).toContain('ROLLBACK');

      // Case B: lock acquired and fn throws -> rolls back and releases single client
      queries.length = 0;
      lockResponse = true;
      await expect(
        exec.withAdvisoryLockTransaction!('k2', async () => {
          throw new Error('boom inside lock tx');
        })
      ).rejects.toThrow('boom inside lock tx');
      expect(connected).toBe(2);
      expect(released).toBe(2);
      expect(queries.filter((q) => q.includes('pg_try_advisory_xact_lock'))).toHaveLength(1);
      expect(queries).toContain('ROLLBACK');

      // Case C: lock acquired and succeeds -> commits on SINGLE client and releases
      queries.length = 0;
      const ok = await exec.withAdvisoryLockTransaction!('k3', async (tx) => {
        await tx.query('SELECT 1');
        return 42;
      });
      expect(ok).toEqual({ acquired: true, result: 42 });
      expect(connected).toBe(3);
      expect(released).toBe(3);
      expect(queries).toContain('COMMIT');
    } finally {
      await exec.drain();
      connectSpy.mockRestore();
      endSpy.mockRestore();
    }
  });
});
