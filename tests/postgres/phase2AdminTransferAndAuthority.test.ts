import fs from 'node:fs';
import http from 'node:http';
import path from 'node:path';
import { PGlite } from '@electric-sql/pglite';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { createApp } from '../../server.ts';
import { createAdminTransferService } from '../../src/lib/adminTransferService.ts';
import {
  ExternalAuthoritySyncError,
  createFirebaseBillingStore,
} from '../../src/lib/dodoBilling.ts';
import type { OAuthPendingStateStore, PendingOAuthStateRecord } from '../../src/lib/oauthPendingStateStore.ts';
import { runPostgresSyncMigrations } from '../../src/lib/postgresMigrations.ts';
import { createPgliteExecutor, type PostgresExecutor } from '../../src/lib/postgresPool.ts';
import { createStaffDepartureDriveService } from '../../src/lib/staffDepartureDriveService.ts';
import { createWorkspaceAuthorityOutboxService } from '../../src/lib/workspaceAuthorityOutboxService.ts';
import { createWorkspaceInviteService } from '../../src/lib/workspaceInviteService.ts';
import { createWorkspaceLifecycleService } from '../../src/lib/workspaceLifecycleService.ts';

async function startServer(app: http.RequestListener) {
  const server = http.createServer(app);
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const addr = server.address() as { port: number };
  return {
    baseUrl: `http://127.0.0.1:${addr.port}`,
    close: async () => {
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

function createFakeFirestore(initialDocs: Record<string, Record<string, unknown>> = {}) {
  const store = new Map<string, Record<string, unknown>>(
    Object.entries(initialDocs).map(([k, v]) => [k, { ...v }])
  );
  const autoIds: string[] = [];

  const makeDocRef = (docPath: string): any => ({
    id: docPath.split('/').pop() || '',
    path: docPath,
    collection: (sub: string) => makeCollectionRef(`${docPath}/${sub}`),
    async get() {
      const data = store.get(docPath);
      return {
        exists: Boolean(data),
        id: docPath.split('/').pop() || '',
        data: () => (data ? { ...data } : undefined),
      };
    },
  });

  const makeCollectionRef = (colPath: string): any => ({
    doc(id?: string) {
      const docId = id || `auto_${autoIds.length + 1}_${Date.now()}`;
      if (!id) autoIds.push(docId);
      return makeDocRef(`${colPath}/${docId}`);
    },
  });

  return {
    store,
    firestore: {
      collection: (name: string) => makeCollectionRef(name),
      async runTransaction<T>(fn: (tx: any) => Promise<T>): Promise<T> {
        const tx = {
          async get(ref: any) {
            return ref.get();
          },
          set(ref: any, data: Record<string, unknown>, opts?: { merge?: boolean }) {
            const existing = store.get(ref.path) || {};
            store.set(ref.path, opts?.merge ? { ...existing, ...data } : { ...data });
          },
          update(ref: any, data: Record<string, unknown>) {
            const existing = store.get(ref.path) || {};
            store.set(ref.path, { ...existing, ...data });
          },
        };
        return fn(tx);
      },
    } as any,
  };
}

describe('Phase 2 — Admin Transfer, Staff Revocation & Authority Reconciliation', () => {
  let pg: PGlite;
  let executor: PostgresExecutor;
  let workspaceId = '';
  const oldAdminUid = 'uid_p2_old_admin';
  const newAdminUid = 'uid_p2_staff_promoted';
  const otherStaffUid = 'uid_p2_staff_other';
  const superAdminUid = 'uid_p2_super_admin';

  beforeAll(async () => {
    pg = new PGlite();
    executor = createPgliteExecutor(pg);
    await runPostgresSyncMigrations(executor);
  });

  beforeEach(async () => {
    await executor.transaction(async (tx) => {
      await tx.query('DELETE FROM workspace_authority_outbox');
      await tx.query('DELETE FROM workspace_staff_departures');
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
    const created = await lifecycle.createCompanyWorkspaceFromVerifiedPayment({
      paymentId: `pay_p2_${Date.now()}_${Math.random()}`,
      paymentStatus: 'succeeded',
      purchaserUid: oldAdminUid,
      purchaserEmail: 'oldadmin@phase2.test',
      purchaserDisplayName: 'Old Admin',
      workspaceName: 'Phase 2 Corp',
      planKey: 'business',
      seatLimit: 5,
    });
    workspaceId = created.workspace!.workspaceId;

    const { code } = await inviteSvc.createInviteCode({
      workspaceId,
      callerUid: oldAdminUid,
      maxUses: 10,
    });
    await inviteSvc.joinWithInviteCode({
      code,
      callerUid: newAdminUid,
      callerEmail: 'promoted@phase2.test',
      callerDisplayName: 'Promoted Staff',
      emailVerified: true,
    });
    await inviteSvc.joinWithInviteCode({
      code,
      callerUid: otherStaffUid,
      callerEmail: 'otherstaff@phase2.test',
      callerDisplayName: 'Other Staff',
      emailVerified: true,
    });
    await lifecycle.registerPersonalAccount({
      uid: superAdminUid,
      email: 'super@veylocrm.com',
      displayName: 'Platform Super',
      emailVerified: true,
    });
    await executor.query(
      `UPDATE workspace_accounts SET is_platform_super_admin = TRUE WHERE uid = $1`,
      [superAdminUid]
    );
  });

  afterAll(async () => {
    await pg.close();
  });

  it('1. SettingsView uses 2-step Admin Transfer endpoints and completes HTTP initiate -> confirm -> retry-sync workflow', async () => {
    const settingsSrc = fs.readFileSync(
      path.resolve(process.cwd(), 'src/components/SettingsView.tsx'),
      'utf8'
    );
    expect(settingsSrc).toContain('/admin/transfer/readiness');
    expect(settingsSrc).toContain('/admin/transfer/initiate');
    expect(settingsSrc).toContain('/admin/transfer/confirm');
    expect(settingsSrc).toContain('/retry-sync');
    expect(settingsSrc).not.toContain('actions.transferOwnership');

    let externalSyncCalls = 0;
    const nowSec = Math.floor(Date.now() / 1000);
    const app = await createApp({
      postgresExecutor: executor,
      startArchiveScheduler: false,
      syncAdminTransferExternal: async () => {
        externalSyncCalls += 1;
        if (externalSyncCalls === 1) {
          throw new ExternalAuthoritySyncError(
            'FIRESTORE_SYNC_FAILED',
            'Transient Firestore outage during step confirm',
            {
              firestoreSynced: false,
              claimsUpdated: false,
              tokensRevoked: false,
              failedStep: 'firestore_sync',
            }
          );
        }
        return {
          firestoreSynced: true,
          claimsUpdated: true,
          tokensRevoked: true,
          oldAdminClaimsUpdated: true,
          newAdminClaimsUpdated: true,
          oldAdminTokensRevoked: true,
          newAdminTokensRevoked: true,
        };
      },
      verifyMasterToken: async (token) => {
        if (token === 'tok-old') {
          return {
            uid: oldAdminUid,
            email: 'oldadmin@phase2.test',
            emailVerified: true,
            role: 'company_admin',
            companyId: workspaceId,
            status: 'active',
            authTime: nowSec - 30,
          };
        }
        if (token === 'tok-new') {
          return {
            uid: newAdminUid,
            email: 'promoted@phase2.test',
            emailVerified: true,
            role: 'company_admin',
            companyId: workspaceId,
            status: 'active',
            authTime: nowSec - 30,
          };
        }
        return null;
      },
    });
    const srv = await startServer(app);
    try {
      const readinessResp = await fetch(
        `${srv.baseUrl}/api/workspace/${workspaceId}/admin/transfer/readiness?proposedAdminUid=${newAdminUid}`,
        { headers: { Authorization: 'Bearer tok-old' } }
      );
      expect(readinessResp.status).toBe(200);
      const readinessJson = (await readinessResp.json()) as { eligible: boolean };
      expect(readinessJson.eligible).toBe(true);

      const initResp = await fetch(
        `${srv.baseUrl}/api/workspace/${workspaceId}/admin/transfer/initiate`,
        {
          method: 'POST',
          headers: { Authorization: 'Bearer tok-old', 'Content-Type': 'application/json' },
          body: JSON.stringify({ proposedAdminUid: newAdminUid }),
        }
      );
      expect(initResp.status).toBe(201);
      const initJson = (await initResp.json()) as {
        transfer: { id: string };
        confirmToken: string;
      };

      // Step 2 confirm fails Firestore transiently -> status recoverable + outbox queued
      const confirmResp = await fetch(
        `${srv.baseUrl}/api/workspace/${workspaceId}/admin/transfer/confirm`,
        {
          method: 'POST',
          headers: { Authorization: 'Bearer tok-old', 'Content-Type': 'application/json' },
          body: JSON.stringify({
            transferId: initJson.transfer.id,
            confirmToken: initJson.confirmToken,
          }),
        }
      );
      expect(confirmResp.status).toBe(200);
      const confirmJson = (await confirmResp.json()) as {
        transfer: { id: string; status: string; firestoreSyncStatus: string };
      };
      expect(confirmJson.transfer.status).toBe('failed_recoverable');
      expect(confirmJson.transfer.firestoreSyncStatus).toBe('failed_retryable');

      // Polling status exposes outbox state
      const pollResp = await fetch(
        `${srv.baseUrl}/api/workspace/${workspaceId}/admin/transfer/${initJson.transfer.id}`,
        { headers: { Authorization: 'Bearer tok-new' } }
      );
      expect(pollResp.status).toBe(200);
      const pollJson = (await pollResp.json()) as {
        transfer: { status: string };
        outbox: { status: string; attempts: number };
      };
      expect(pollJson.transfer.status).toBe('failed_recoverable');
      expect(pollJson.outbox?.status).toBe('pending');

      // New Admin clicks Retry Sync -> completes reconciliation
      const retryResp = await fetch(
        `${srv.baseUrl}/api/workspace/${workspaceId}/admin/transfer/${initJson.transfer.id}/retry-sync`,
        {
          method: 'POST',
          headers: { Authorization: 'Bearer tok-new', 'Content-Type': 'application/json' },
        }
      );
      expect(retryResp.status).toBe(200);
      const retryJson = (await retryResp.json()) as { transfer: { status: string; firestoreSynced: boolean } };
      expect(retryJson.transfer.status).toBe('completed');
      expect(retryJson.transfer.firestoreSynced).toBe(true);
    } finally {
      await srv.close();
    }
  });

  it('2. hardens legacy /transfer-ownership to require step-up auth, run PG invariants & propagate ExternalAuthoritySyncError', async () => {
    const nowSec = Math.floor(Date.now() / 1000);
    let callerAuthTime: number | undefined = nowSec - 3600; // stale
    let shouldFailSync = true;

    const app = await createApp({
      postgresExecutor: executor,
      startArchiveScheduler: false,
      syncAdminTransferExternal: async () => {
        if (shouldFailSync) {
          throw new ExternalAuthoritySyncError('FIRESTORE_SYNC_FAILED', 'Simulated sync failure', {
            firestoreSynced: false,
            claimsUpdated: false,
            tokensRevoked: false,
            failedStep: 'firestore_sync',
          });
        }
        return { firestoreSynced: true, claimsUpdated: true, tokensRevoked: true };
      },
      verifyMasterToken: async () => ({
        uid: oldAdminUid,
        email: 'oldadmin@phase2.test',
        emailVerified: true,
        role: 'company_admin',
        companyId: workspaceId,
        status: 'active',
        authTime: callerAuthTime,
      }),
    });
    const srv = await startServer(app);
    try {
      // Stale auth_time blocked with 403 STEP_UP_AUTH_REQUIRED
      const stale = await fetch(
        `${srv.baseUrl}/api/workspaces/${workspaceId}/transfer-ownership`,
        {
          method: 'POST',
          headers: { Authorization: 'Bearer tok', 'Content-Type': 'application/json' },
          body: JSON.stringify({ newOwnerUid: newAdminUid }),
        }
      );
      expect(stale.status).toBe(403);
      expect(((await stale.json()) as { code: string }).code).toBe('STEP_UP_AUTH_REQUIRED');

      // Fresh auth_time runs PG two-step internally -> when Firestore fails, returns 202 (NOT 200 completed!)
      callerAuthTime = nowSec - 15;
      const pendingResp = await fetch(
        `${srv.baseUrl}/api/workspaces/${workspaceId}/transfer-ownership`,
        {
          method: 'POST',
          headers: { Authorization: 'Bearer tok', 'Content-Type': 'application/json' },
          body: JSON.stringify({ newOwnerUid: newAdminUid }),
        }
      );
      expect(pendingResp.status).toBe(202);
      const pendingJson = (await pendingResp.json()) as {
        transfer: { status: string; id: string };
      };
      expect(pendingJson.transfer.status).toBe('failed_recoverable');
    } finally {
      await srv.close();
    }
  });

  it('3 & 8 & 9. blocks BOTH old Admin (even with stale admin JWT) and new Admin while pending sync; permanently blocks old Admin after completion and unlocks new Admin', async () => {
    const nowSec = Math.floor(Date.now() / 1000);
    let failSync = true;

    const app = await createApp({
      postgresExecutor: executor,
      startArchiveScheduler: false,
      syncAdminTransferExternal: async () => {
        if (failSync) {
          throw new ExternalAuthoritySyncError('FIRESTORE_SYNC_FAILED', 'Firestore down', {
            firestoreSynced: false,
            claimsUpdated: false,
            tokensRevoked: false,
            failedStep: 'firestore_sync',
          });
        }
        return { firestoreSynced: true, claimsUpdated: true, tokensRevoked: true };
      },
      verifyMasterToken: async (token) => {
        if (token === 'stale-old-admin-jwt') {
          return {
            uid: oldAdminUid,
            email: 'oldadmin@phase2.test',
            emailVerified: true,
            role: 'company_admin', // STALE claim!
            companyId: workspaceId,
            status: 'active',
            authTime: nowSec - 20,
          };
        }
        if (token === 'new-admin-jwt') {
          return {
            uid: newAdminUid,
            email: 'promoted@phase2.test',
            emailVerified: true,
            role: 'company_staff', // even before token refresh!
            companyId: workspaceId,
            status: 'active',
            authTime: nowSec - 20,
          };
        }
        return null;
      },
    });
    const srv = await startServer(app);
    try {
      const init = await (
        await fetch(`${srv.baseUrl}/api/workspace/${workspaceId}/admin/transfer/initiate`, {
          method: 'POST',
          headers: { Authorization: 'Bearer stale-old-admin-jwt', 'Content-Type': 'application/json' },
          body: JSON.stringify({ proposedAdminUid: newAdminUid }),
        })
      ).json() as { transfer: { id: string }; confirmToken: string };

      const conf = await (
        await fetch(`${srv.baseUrl}/api/workspace/${workspaceId}/admin/transfer/confirm`, {
          method: 'POST',
          headers: { Authorization: 'Bearer stale-old-admin-jwt', 'Content-Type': 'application/json' },
          body: JSON.stringify({ transferId: init.transfer.id, confirmToken: init.confirmToken }),
        })
      ).json() as { transfer: { status: string } };
      expect(conf.transfer.status).toBe('failed_recoverable');

      // Outbox record persisted durably
      const outboxRes = await executor.query<Record<string, unknown>>(
        `SELECT * FROM workspace_authority_outbox WHERE workspace_id = $1 AND entity_id = $2`,
        [workspaceId, init.transfer.id]
      );
      expect(outboxRes.rows.length).toBe(1);
      expect(outboxRes.rows[0].status).toBe('pending');

      // Old Admin blocked from Admin actions during failed_recoverable even with stale JWT
      const oldInviteAttempt = await fetch(`${srv.baseUrl}/api/invites/codes`, {
        method: 'POST',
        headers: { Authorization: 'Bearer stale-old-admin-jwt', 'Content-Type': 'application/json' },
        body: JSON.stringify({ workspaceId }),
      });
      expect(oldInviteAttempt.status).toBe(403);

      // New Admin ALSO blocked from Company Admin operations while pending sync!
      const newAdminBlockedInvite = await fetch(`${srv.baseUrl}/api/invites/codes`, {
        method: 'POST',
        headers: { Authorization: 'Bearer new-admin-jwt', 'Content-Type': 'application/json' },
        body: JSON.stringify({ workspaceId }),
      });
      expect(newAdminBlockedInvite.status).toBe(403);
      expect(((await newAdminBlockedInvite.json()) as { code?: string }).code).toBe(
        'ADMIN_TRANSFER_SYNC_PENDING'
      );

      const newAdminBlockedDepart = await fetch(
        `${srv.baseUrl}/api/workspace/${workspaceId}/staff/depart`,
        {
          method: 'POST',
          headers: { Authorization: 'Bearer new-admin-jwt', 'Content-Type': 'application/json' },
          body: JSON.stringify({ departingStaffUid: otherStaffUid }),
        }
      );
      expect(newAdminBlockedDepart.status).toBe(403);
      expect(((await newAdminBlockedDepart.json()) as { code?: string }).code).toBe(
        'ADMIN_TRANSFER_SYNC_PENDING'
      );

      // Complete outbox sync
      failSync = false;
      const retry = await fetch(
        `${srv.baseUrl}/api/workspace/${workspaceId}/admin/transfer/${init.transfer.id}/retry-sync`,
        {
          method: 'POST',
          headers: { Authorization: 'Bearer new-admin-jwt', 'Content-Type': 'application/json' },
        }
      );
      expect(retry.status).toBe(200);
      expect(((await retry.json()) as { transfer: { status: string } }).transfer.status).toBe('completed');

      // New Admin is now UNLOCKED (even using stale JWT claim!) via authoritative PG state
      const newAdminUnlockedInvite = await fetch(`${srv.baseUrl}/api/invites/codes`, {
        method: 'POST',
        headers: { Authorization: 'Bearer new-admin-jwt', 'Content-Type': 'application/json' },
        body: JSON.stringify({ workspaceId }),
      });
      expect(newAdminUnlockedInvite.status).toBe(201);

      // Old Admin remains PERMANENTLY blocked from Company Admin operations
      const oldAdminStillBlocked = await fetch(`${srv.baseUrl}/api/invites/codes`, {
        method: 'POST',
        headers: { Authorization: 'Bearer stale-old-admin-jwt', 'Content-Type': 'application/json' },
        body: JSON.stringify({ workspaceId }),
      });
      expect(oldAdminStillBlocked.status).toBe(403);
    } finally {
      await srv.close();
    }
  });

  it('4 & 5. outbox survives simulated server restart and concurrent workers acquire lease/advisory-lock only ONCE', async () => {
    let virtualNowMs = Date.now();
    let syncAttempts = 0;

    // Worker Instance 1 fails with transient error and enqueues outbox item
    const outbox1 = createWorkspaceAuthorityOutboxService(executor, {
      workerId: 'worker_instance_1',
      baseBackoffMs: 100,
      maxBackoffMs: 1000,
      nowMs: () => virtualNowMs,
      handlers: {
        syncAdminTransfer: async () => {
          syncAttempts += 1;
          throw new ExternalAuthoritySyncError('FIRESTORE_SYNC_FAILED', 'Boom bearer ya29.secret_tok', {
            firestoreSynced: false,
            claimsUpdated: false,
            tokensRevoked: false,
            failedStep: 'firestore_sync',
          });
        },
      },
    });
    const transferSvc1 = createAdminTransferService(executor, {
      outboxService: outbox1,
    });

    const init = await transferSvc1.initiateTransfer({
      workspaceId,
      callerUid: oldAdminUid,
      proposedAdminUid: newAdminUid,
      verifiedAuthTimeSec: Math.floor(Date.now() / 1000) - 10,
    });
    const confirmed = await transferSvc1.confirmTransfer({
      workspaceId,
      callerUid: oldAdminUid,
      transferId: init.transfer.id,
      confirmToken: init.confirmToken,
      useRegisteredOutboxHandler: true,
    });
    expect(confirmed.status).toBe('failed_recoverable');
    expect(syncAttempts).toBe(1);
    // Secret must be redacted from DB error message!
    const storedOutbox = await outbox1.getOutboxItemByEntity(
      'admin_transfer_sync',
      workspaceId,
      init.transfer.id
    );
    expect(storedOutbox?.lastErrorMessage).not.toContain('ya29.secret_tok');

    // Simulated server restart: advance clock past backoff and instantiate TWO fresh workers
    virtualNowMs += 500;
    let worker2Executions = 0;
    let worker3Executions = 0;
    const sharedSync = async (worker: 'w2' | 'w3') => {
      if (worker === 'w2') worker2Executions += 1;
      else worker3Executions += 1;
      await new Promise((r) => setTimeout(r, 40));
      return {
        firestoreSynced: true,
        claimsUpdated: true,
        tokensRevoked: true,
        oldAdminClaimsUpdated: true,
        newAdminClaimsUpdated: true,
        oldAdminTokensRevoked: true,
        newAdminTokensRevoked: true,
      };
    };

    const outbox2 = createWorkspaceAuthorityOutboxService(executor, {
      workerId: 'worker_restart_2',
      nowMs: () => virtualNowMs,
      handlers: { syncAdminTransfer: async () => sharedSync('w2') },
    });
    const outbox3 = createWorkspaceAuthorityOutboxService(executor, {
      workerId: 'worker_restart_3',
      nowMs: () => virtualNowMs,
      handlers: { syncAdminTransfer: async () => sharedSync('w3') },
    });

    await Promise.all([outbox2.runDueRetriesOnce(), outbox3.runDueRetriesOnce()]);

    // Across both concurrent workers, external handler executed EXACTLY ONCE!
    expect(worker2Executions + worker3Executions).toBe(1);

    const completedTx = await transferSvc1.getTransferStatus({
      workspaceId,
      callerUid: newAdminUid,
      transferId: init.transfer.id,
    });
    expect(completedTx.status).toBe('completed');
  });

  it('6 & 7 & 13a. billingStore throws ExternalAuthoritySyncError on claims or revocation failure (never swallowed), replays idempotently, and preserves Super Admin claim', async () => {
    const { firestore, store } = createFakeFirestore({
      [`workspaces/${workspaceId}`]: {
        ownerId: oldAdminUid,
        ownerEmail: 'oldadmin@phase2.test',
      },
      [`workspaces/${workspaceId}/members/${oldAdminUid}`]: {
        uid: oldAdminUid,
        role: 'company_admin',
        status: 'active',
        displayName: 'Old Admin',
      },
      [`workspaces/${workspaceId}/members/${newAdminUid}`]: {
        uid: newAdminUid,
        role: 'company_staff',
        status: 'active',
        displayName: 'Promoted Admin',
      },
    });

    const userClaims: Record<string, Record<string, unknown>> = {
      [oldAdminUid]: { role: 'company_admin', companyId: workspaceId, status: 'active' },
      [newAdminUid]: {
        role: 'company_staff',
        companyId: workspaceId,
        status: 'active',
        admin: true, // Platform Super Admin claim MUST be preserved!
      },
    };
    const revokedUids: string[] = [];
    let failClaims = true;
    let failRevoke = false;

    const fakeAuth = {
      getUser: async (uid: string) => ({ customClaims: userClaims[uid] || {} }),
      setCustomUserClaims: async (uid: string, claims: Record<string, unknown>) => {
        if (failClaims) {
          throw new Error('Firebase setCustomUserClaims unavailable');
        }
        userClaims[uid] = claims;
      },
      revokeRefreshTokens: async (uid: string) => {
        if (failRevoke) {
          throw new Error('Firebase revokeRefreshTokens unavailable');
        }
        revokedUids.push(uid);
      },
    } as any;

    const billingStore = createFirebaseBillingStore({ firestore, firebaseAuth: fakeAuth });

    // Scenario 6: setCustomUserClaims failure throws ExternalAuthoritySyncError (NOT swallowed)
    await expect(
      billingStore.transferWorkspaceOwnership!({
        workspaceId,
        callerUid: oldAdminUid,
        callerEmail: 'oldadmin@phase2.test',
        callerName: 'Old Admin',
        newOwnerUid: newAdminUid,
      })
    ).rejects.toMatchObject({
      name: 'ExternalAuthoritySyncError',
      code: 'FIREBASE_CLAIMS_UPDATE_FAILED',
    });

    // Firestore WAS already updated in tx to newAdminUid
    expect(store.get(`workspaces/${workspaceId}`)?.ownerId).toBe(newAdminUid);

    // Scenario 7: claims succeed now, but revokeRefreshTokens fails -> throws FIREBASE_TOKEN_REVOCATION_FAILED AND replays idempotently despite Firestore already having newAdminUid!
    failClaims = false;
    failRevoke = true;
    await expect(
      billingStore.transferWorkspaceOwnership!({
        workspaceId,
        callerUid: oldAdminUid,
        callerEmail: 'oldadmin@phase2.test',
        callerName: 'Old Admin',
        newOwnerUid: newAdminUid,
      })
    ).rejects.toMatchObject({
      name: 'ExternalAuthoritySyncError',
      code: 'FIREBASE_TOKEN_REVOCATION_FAILED',
    });

    // Scenario 7 retry succeeds cleanly
    failRevoke = false;
    const okResult = await billingStore.transferWorkspaceOwnership!({
      workspaceId,
      callerUid: oldAdminUid,
      callerEmail: 'oldadmin@phase2.test',
      callerName: 'Old Admin',
      newOwnerUid: newAdminUid,
    });
    expect(okResult.ok).toBe(true);
    expect(okResult.tokensRevoked).toBe(true);
    // Super Admin claim `admin: true` preserved!
    expect(userClaims[newAdminUid].admin).toBe(true);
    expect(userClaims[newAdminUid].role).toBe('company_admin');
    expect(userClaims[oldAdminUid].role).toBe('company_staff');
    expect(revokedUids).toContain(oldAdminUid);
    expect(revokedUids).toContain(newAdminUid);
  });

  it('10 & 11 & 13b. unifies staff revocation, recovers external revocation failures via outbox, releases seat ONLY ONCE, and preserves Admin/workspace/SuperAdmin/personal UID', async () => {
    const nowSec = Math.floor(Date.now() / 1000);
    let failRevoke = true;
    let revokeHandlerCalls = 0;

    // Make otherStaffUid also have is_platform_super_admin = TRUE to test PG flag preservation across revocation!
    await executor.query(
      `UPDATE workspace_accounts SET is_platform_super_admin = TRUE WHERE uid = $1`,
      [otherStaffUid]
    );

    const app = await createApp({
      postgresExecutor: executor,
      startArchiveScheduler: false,
      revokeStaffExternal: async ({ departingStaffUid }) => {
        revokeHandlerCalls += 1;
        if (failRevoke) {
          throw new ExternalAuthoritySyncError(
            'FIREBASE_TOKEN_REVOCATION_FAILED',
            `Transient Firebase revoke failure for ${departingStaffUid}`,
            {
              firestoreSynced: true,
              claimsUpdated: true,
              tokensRevoked: false,
              failedStep: 'revoke_refresh_tokens',
            }
          );
        }
        return { firestoreSynced: true, claimsUpdated: true, tokensRevoked: true };
      },
      verifyMasterToken: async (token) => {
        if (token === 'tok-admin') {
          return {
            uid: oldAdminUid,
            email: 'oldadmin@phase2.test',
            emailVerified: true,
            role: 'company_admin',
            companyId: workspaceId,
            status: 'active',
            authTime: nowSec - 10,
          };
        }
        if (token === 'tok-staff') {
          return {
            uid: otherStaffUid,
            email: 'otherstaff@phase2.test',
            emailVerified: true,
            role: 'company_staff',
            companyId: workspaceId,
            status: 'active',
            authTime: nowSec - 10,
          };
        }
        return null;
      },
    });
    const srv = await startServer(app);
    try {
      // First call via TeamHub PATCH /team/members/:uid status=revoked -> PG revokes immediately, external failure enqueued!
      const patchResp = await fetch(
        `${srv.baseUrl}/api/workspaces/${workspaceId}/team/members/${otherStaffUid}`,
        {
          method: 'PATCH',
          headers: { Authorization: 'Bearer tok-admin', 'Content-Type': 'application/json' },
          body: JSON.stringify({ status: 'revoked' }),
        }
      );
      expect(patchResp.status).toBe(200);
      const patchJson = (await patchResp.json()) as {
        seatReleased: boolean;
        departureSyncStatus: string;
        departureId: string;
      };
      expect(patchJson.seatReleased).toBe(true);
      expect(patchJson.departureSyncStatus).toBe('failed_recoverable');
      expect(revokeHandlerCalls).toBe(1);

      // Concurrent/duplicate POST /staff/depart releases seat ONLY ONCE (`seatReleased: false`)
      const [dup1, dup2] = await Promise.all([
        fetch(`${srv.baseUrl}/api/workspace/${workspaceId}/staff/depart`, {
          method: 'POST',
          headers: { Authorization: 'Bearer tok-admin', 'Content-Type': 'application/json' },
          body: JSON.stringify({ departingStaffUid: otherStaffUid }),
        }),
        fetch(`${srv.baseUrl}/api/workspace/${workspaceId}/staff/depart`, {
          method: 'POST',
          headers: { Authorization: 'Bearer tok-admin', 'Content-Type': 'application/json' },
          body: JSON.stringify({ departingStaffUid: otherStaffUid }),
        }),
      ]);
      expect(dup1.status).toBe(200);
      expect(dup2.status).toBe(200);
      expect(((await dup1.json()) as { seatReleased: boolean }).seatReleased).toBe(false);
      expect(((await dup2.json()) as { seatReleased: boolean }).seatReleased).toBe(false);

      // Outbox retry succeeds after transient failure clears
      failRevoke = false;
      await executor.query(
        `UPDATE workspace_authority_outbox SET next_retry_at = NOW() - INTERVAL '1 minute' WHERE workspace_id = $1`,
        [workspaceId]
      );
      const outboxSvc = (app.locals as any).workspaceAuthorityOutboxService as ReturnType<
        typeof createWorkspaceAuthorityOutboxService
      >;
      await outboxSvc.runDueRetriesOnce();

      const depRes = await executor.query<Record<string, unknown>>(
        `SELECT * FROM workspace_staff_departures WHERE id = $1`,
        [patchJson.departureId]
      );
      expect(depRes.rows[0].sync_status).toBe('completed');
      expect(depRes.rows[0].tokens_revoked).toBe(true);

      // Verify Company Admin, workspace ID, remaining staff (promoted), and departing user's personal account + Super Admin flag are intact!
      const lifecycle = createWorkspaceLifecycleService(executor);
      const ws = await lifecycle.getWorkspace(workspaceId);
      expect(ws?.companyAdminUid).toBe(oldAdminUid);
      const remainingMem = await lifecycle.getMembership(workspaceId, newAdminUid);
      expect(remainingMem?.status).toBe('active');
      const departedAcct = await lifecycle.getAccount(otherStaffUid);
      expect(departedAcct?.uid).toBe(otherStaffUid);
      expect(departedAcct?.activeWorkspaceId).toBeNull();
      expect(departedAcct?.isPlatformSuperAdmin).toBe(true);
    } finally {
      await srv.close();
    }
  });

  it('12. protects legacy Firestore-only workspaces in Google BYOS callback while allowing personal Drive setup', async () => {
    const legacyWorkspaceId = 'legacy_ws_firestore_only';
    const legacyStaffUid = 'uid_legacy_staff';
    const personalUid = 'uid_personal_owner';

    const pendingMap = new Map<string, PendingOAuthStateRecord>();
    const fakeStateStore: OAuthPendingStateStore = {
      mode: 'test-memory',
      async save(state, record) {
        pendingMap.set(state, record);
      },
      async consume(state) {
        const rec = pendingMap.get(state) || null;
        pendingMap.delete(state);
        return rec;
      },
    };

    pendingMap.set('state_legacy_staff', {
      provider: 'google-drive',
      uid: legacyStaffUid,
      workspaceId: legacyWorkspaceId,
      codeVerifier: 'ver1',
      redirectUri: 'http://127.0.0.1/api/byos/google/callback',
      openerOrigin: 'http://127.0.0.1:3000',
      expiresAtMs: Date.now() + 60_000,
    });
    pendingMap.set('state_personal', {
      provider: 'google-drive',
      uid: personalUid,
      workspaceId: personalUid,
      codeVerifier: 'ver2',
      redirectUri: 'http://127.0.0.1/api/byos/google/callback',
      openerOrigin: 'http://127.0.0.1:3000',
      expiresAtMs: Date.now() + 60_000,
    });

    process.env.GOOGLE_OAUTH_CLIENT_ID = 'test-client-id';
    process.env.GOOGLE_OAUTH_CLIENT_SECRET = 'test-client-secret';

    const tokenMemory = new Map<string, any>();
    const fakeTokenStore: any = {
      resolveStorageReference: ({ workspaceId }: { workspaceId: string }) => ({
        backend: 'test-memory',
        storageKey: workspaceId,
        reference: `test-memory:${workspaceId}`,
      }),
      saveToken: async (p: any) => {
        tokenMemory.set(`${p.workspaceId}::${p.uid}`, p);
      },
      getToken: async ({ workspaceId, uid }: any) => tokenMemory.get(`${workspaceId}::${uid}`) || null,
      getWorkspaceSharedToken: async ({ workspaceId }: any) =>
        [...tokenMemory.entries()].find(([k]) => k.startsWith(`${workspaceId}::`))?.[1] || null,
      deleteToken: async () => undefined,
      deleteWorkspaceTokens: async () => undefined,
    };
    const fakeStage2Provisioner: any = {
      provisionWorkspaceRootAndAdmin: async () => ({}),
      provisionPendingMembersAfterConnect: async () => ({ provisioned: [], failed: [] }),
    };

    const app = await createApp({
      postgresExecutor: executor,
      startArchiveScheduler: false,
      googleByosTokenStore: fakeTokenStore,
      workspaceDriveProvisioner: fakeStage2Provisioner,
      oauthPendingStateStore: fakeStateStore,
      oauthFetch: (async (url: string | URL | Request) => {
        const u = String(url);
        if (u.includes('oauth2.googleapis.com/token')) {
          return new Response(
            JSON.stringify({
              access_token: 'mock-access-token',
              refresh_token: 'mock-refresh-token',
              expires_in: 3600,
            }),
            { status: 200, headers: { 'Content-Type': 'application/json' } }
          );
        }
        return new Response(
          JSON.stringify({ user: { emailAddress: 'user@example.com' } }),
          { status: 200, headers: { 'Content-Type': 'application/json' } }
        );
      }) as typeof fetch,
      checkWorkspaceMember: async (wsId, uid) => {
        if (wsId === legacyWorkspaceId && uid === legacyStaffUid) return 'active'; // active staff, NOT owner!
        if (wsId === uid) return 'owner';
        return 'none';
      },
      provisionAdminDriveRoot: async () => ({
        rootFolderId: 'rf_1',
        adminFolderId: 'af_1',
      }),
    });
    const srv = await startServer(app);
    try {
      // Legacy staff attempting BYOS callback MUST be blocked with 403 COMPANY_ADMIN_REQUIRED
      const staffCb = await fetch(
        `${srv.baseUrl}/api/byos/google/callback?state=state_legacy_staff&code=auth_code_1`
      );
      expect(staffCb.status).toBe(403);
      const staffHtml = await staffCb.text();
      expect(staffHtml).toContain('COMPANY_ADMIN_REQUIRED');

      // Personal workspace (workspaceId === uid) succeeds cleanly with 200 VEYLO_OAUTH_SUCCESS
      const personalCb = await fetch(
        `${srv.baseUrl}/api/byos/google/callback?state=state_personal&code=auth_code_2`
      );
      expect(personalCb.status).toBe(200);
      const personalHtml = await personalCb.text();
      expect(personalHtml).toContain('VEYLO_OAUTH_SUCCESS');
    } finally {
      await srv.close();
    }
  });
});
