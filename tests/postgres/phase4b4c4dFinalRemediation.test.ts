import crypto from 'node:crypto';
import { describe, expect, it, afterEach } from 'vitest';
import { PGlite } from '@electric-sql/pglite';
import { createPgliteExecutor, type PostgresExecutor } from '../../src/lib/postgresPool.ts';
import {
  getPostgresMigrationStatus,
  runPostgresSyncMigrations,
} from '../../src/lib/postgresMigrations.ts';
import {
  createGoogleDriveHandoverAdapter,
} from '../../src/lib/googleDriveHandoverAdapter.ts';
import {
  classifyDriveHandoverHttpError,
  createDriveHandoverService,
  type DriveHandoverItem,
} from '../../src/lib/driveHandoverService.ts';
import {
  createDriveHandoverQueue,
  resolveRecoveryPhaseFromStatus,
  buildDriveHandoverJobId,
} from '../../src/lib/driveHandoverQueue.ts';
import {
  createWorkspaceAuthorityOutboxService,
  enqueueAuthorityOutboxInTx,
} from '../../src/lib/workspaceAuthorityOutboxService.ts';
import {
  resolveDrivePersistenceIdleConfig,
  resolveStage2CacheEvictionEnabled,
} from '../../src/lib/drivePersistenceConfig.ts';
import { resolveDriveAllowCustomerDelete } from '../../src/lib/driveProtectionPolicy.ts';
import { createWorkspaceLifecycleService } from '../../src/lib/workspaceLifecycleService.ts';
import type { GoogleByosTokenStore } from '../../src/lib/googleByosTokens.ts';

function sha256(buf: Buffer): string {
  return crypto.createHash('sha256').update(buf).digest('hex');
}

function makeInMemoryTokenStore(): GoogleByosTokenStore {
  const store = new Map<string, {
    workspaceId: string;
    uid: string;
    provider: 'google-drive';
    credentialScope: 'owner_workspace_shared' | 'user_scoped';
    email: string | null;
    refreshToken: string;
    accessToken: string | null;
    accessTokenExpiresAtIso: string | null;
  }>();
  const key = (wsId: string, uid: string) => `${wsId}::${uid}`;
  return {
    async saveToken(input: Parameters<GoogleByosTokenStore['saveToken']>[0]) {
      store.set(key(input.workspaceId, input.uid), {
        workspaceId: input.workspaceId,
        uid: input.uid,
        provider: 'google-drive',
        credentialScope: input.credentialScope ?? 'user_scoped',
        email: input.email ?? null,
        refreshToken: input.refreshToken,
        accessToken: input.accessToken ?? null,
        accessTokenExpiresAtIso: input.accessTokenExpiresAtIso ?? null,
      });
    },
    async getToken(input: Parameters<GoogleByosTokenStore['getToken']>[0]) {
      return store.get(key(input.workspaceId, input.uid)) ?? null;
    },
    async getWorkspaceSharedToken(input: Parameters<GoogleByosTokenStore['getWorkspaceSharedToken']>[0]) {
      for (const rec of store.values()) {
        if (rec.workspaceId === input.workspaceId && rec.credentialScope === 'owner_workspace_shared') {
          return rec;
        }
      }
      return null;
    },
    async deleteToken(input: Parameters<GoogleByosTokenStore['deleteToken']>[0]) {
      store.delete(key(input.workspaceId, input.uid));
    },
  } as GoogleByosTokenStore;
}

function makeItem(overrides: Partial<DriveHandoverItem> = {}): DriveHandoverItem {
  return {
    migrationId: 'mig_1',
    sourceDriveId: 'src_file_1',
    destinationDriveId: null,
    sourceParentId: 'src_root',
    destinationParentId: 'dst_root',
    sourceName: 'report.bin',
    itemKind: 'file',
    mimeType: 'application/octet-stream',
    sizeBytes: 1024,
    sourceSha256: null,
    md5Checksum: null,
    destinationSha256: null,
    isShortcut: false,
    shortcutTargetId: null,
    ownedByMe: true,
    canCopy: true,
    driveOwnerEmail: 'old@example.com',
    transferStrategy: 'copy_stream',
    status: 'pending',
    resumableSessionUri: null,
    bytesTransferred: 0,
    skipReason: null,
    errorCode: null,
    errorMessage: null,
    attempts: 0,
    verificationDetails: {},
    verifiedAt: null,
    ...overrides,
  };
}

describe('Phase 4B + 4C + 4D Final Remediation', () => {
  const cleanups: Array<() => Promise<void>> = [];

  afterEach(async () => {
    while (cleanups.length > 0) {
      const fn = cleanups.pop()!;
      await fn().catch(() => undefined);
    }
  });

  async function createMigratedDb(): Promise<{ db: PGlite; executor: PostgresExecutor }> {
    const db = new PGlite();
    const executor = createPgliteExecutor(db);
    cleanups.push(async () => {
      await db.close();
    });
    await runPostgresSyncMigrations(executor);
    return { db, executor };
  }

  describe('Section 2: Resumable Google Drive upload reliability', () => {
    it('recovers from HTTP 416 when resumeOffset >= sizeBytes without issuing invalid Range header or duplicate files', async () => {
      const payload = Buffer.alloc(1024, 0x41);
      const tokenStore = makeInMemoryTokenStore();
      const futureIso = new Date(Date.now() + 3600_000).toISOString();
      await tokenStore.saveToken({
        workspaceId: 'ws_416',
        uid: 'src_u',
        provider: 'google-drive',
        credentialScope: 'user_scoped',
        email: 'src@example.com',
        refreshToken: 'src_ref',
        accessToken: 'src_tok',
        accessTokenExpiresAtIso: futureIso,
      });
      await tokenStore.saveToken({
        workspaceId: 'ws_416',
        uid: 'dst_u',
        provider: 'google-drive',
        credentialScope: 'user_scoped',
        email: 'dst@example.com',
        refreshToken: 'dst_ref',
        accessToken: 'dst_tok',
        accessTokenExpiresAtIso: futureIso,
      });

      const progressEvents: Array<{ uri: string | null; bytes: number; sha?: string | null }> = [];
      let sawInvalidSourceRange = false;
      let createSessionCount = 0;

      const adapter = createGoogleDriveHandoverAdapter({
        workspaceId: 'ws_416',
        migrationId: 'mig_416',
        driveType: 'my_drive_personal',
        sourceOwnerUid: 'src_u',
        destinationOwnerUid: 'dst_u',
        tokenStore,
        getOAuthCreds: () => ({ googleClientId: 'cid', googleClientSecret: 'csec' }),
        onResumableSessionUpdated: async (p) => {
          progressEvents.push({
            uri: p.resumableSessionUri,
            bytes: p.bytesTransferred,
            sha: p.sourceSha256,
          });
        },
        fetchImpl: async (rawUrl, init) => {
          const url = String(rawUrl);
          const headers = new Headers(init?.headers || {});
          if (url === 'https://upload.example/session-already-full') {
            const cr = headers.get('Content-Range');
            if (cr === 'bytes */1024') {
              return new Response(null, { status: 308, headers: { Range: 'bytes=0-1023' } });
            }
          }
          if (url.includes('/files?supportsAllDrives=true&includeItemsFromAllDrives=true')) {
            return new Response(
              JSON.stringify({
                files: [
                  {
                    id: 'dst_existing_dedup',
                    name: 'report.bin',
                    size: '1024',
                    sha256Checksum: sha256(payload),
                  },
                ],
              }),
              { status: 200, headers: { 'Content-Type': 'application/json' } }
            );
          }
          if (url.includes('uploadType=resumable')) {
            createSessionCount += 1;
            return new Response(null, { status: 200, headers: { Location: 'https://upload.example/new' } });
          }
          if (url.includes('alt=media')) {
            if (headers.get('Range') === 'bytes=1024-') {
              sawInvalidSourceRange = true;
              return new Response('Range Not Satisfiable', { status: 416 });
            }
            return new Response(new Uint8Array(payload), { status: 200 });
          }
          throw new Error(`Unexpected URL: ${url}`);
        },
      });

      const res = await adapter.streamCopyItem!({
        item: makeItem({
          migrationId: 'mig_416',
          sourceDriveId: 'src_416',
          sizeBytes: 1024,
          resumableSessionUri: 'https://upload.example/session-already-full',
          bytesTransferred: 1024,
        }),
        destinationParentId: 'dst_root',
        destinationGoogleAccount: 'dst@example.com',
      });

      expect(sawInvalidSourceRange).toBe(false);
      expect(createSessionCount).toBe(0);
      expect(res.destinationDriveId).toBe('dst_existing_dedup');
      expect(res.sourceSha256).toBe(sha256(payload));
      expect(progressEvents.at(-1)?.uri).toBeNull();
    });

    it('clears expired session URI (410), refreshes 401 token, retries 503, and computes SHA-256 across recovery', async () => {
      const payload = Buffer.from('Veylo resumable payload bytes for integrity check!');
      const expectedSha = sha256(payload);
      const tokenStore = makeInMemoryTokenStore();
      const futureIso = new Date(Date.now() + 3600_000).toISOString();
      await tokenStore.saveToken({
        workspaceId: 'ws_exp',
        uid: 'src_u',
        provider: 'google-drive',
        credentialScope: 'user_scoped',
        email: 'src@example.com',
        refreshToken: 'src_ref',
        accessToken: 'src_expired',
        accessTokenExpiresAtIso: futureIso,
      });
      await tokenStore.saveToken({
        workspaceId: 'ws_exp',
        uid: 'dst_u',
        provider: 'google-drive',
        credentialScope: 'user_scoped',
        email: 'dst@example.com',
        refreshToken: 'dst_ref',
        accessToken: 'dst_tok',
        accessTokenExpiresAtIso: futureIso,
      });

      const clearedUris: Array<string | null> = [];
      let refreshedCount = 0;
      let src503Once = false;
      let uploadDone = false;

      const adapter = createGoogleDriveHandoverAdapter({
        workspaceId: 'ws_exp',
        migrationId: 'mig_exp',
        driveType: 'my_drive_personal',
        sourceOwnerUid: 'src_u',
        destinationOwnerUid: 'dst_u',
        baseBackoffMs: 1,
        maxBackoffMs: 5,
        tokenStore,
        getOAuthCreds: () => ({ googleClientId: 'cid', googleClientSecret: 'csec' }),
        onResumableSessionUpdated: async (p) => {
          clearedUris.push(p.resumableSessionUri);
        },
        fetchImpl: async (rawUrl, init) => {
          const url = String(rawUrl);
          const headers = new Headers(init?.headers || {});
          if (url === 'https://oauth2.googleapis.com/token') {
            refreshedCount += 1;
            return new Response(JSON.stringify({ access_token: 'src_fresh', expires_in: 3600 }), {
              status: 200,
              headers: { 'Content-Type': 'application/json' },
            });
          }
          if (url === 'https://upload.example/expired-uri') {
            return new Response('Gone', { status: 410 });
          }
          if (url.includes('includeItemsFromAllDrives=true')) {
            return new Response(JSON.stringify({ files: [] }), { status: 200 });
          }
          if (url.includes('uploadType=resumable')) {
            return new Response(null, { status: 200, headers: { Location: 'https://upload.example/fresh-uri' } });
          }
          if (url.includes('alt=media')) {
            if (headers.get('Authorization') === 'Bearer src_expired') {
              return new Response('Unauthorized', { status: 401 });
            }
            if (!src503Once) {
              src503Once = true;
              return new Response('Service Unavailable', { status: 503 });
            }
            return new Response(new Uint8Array(payload), { status: 200 });
          }
          if (url === 'https://upload.example/fresh-uri') {
            uploadDone = true;
            return new Response(
              JSON.stringify({ id: 'dst_fresh_id', size: String(payload.length), sha256Checksum: expectedSha }),
              { status: 200, headers: { 'Content-Type': 'application/json' } }
            );
          }
          throw new Error(`Unexpected URL: ${url}`);
        },
      });

      const res = await adapter.streamCopyItem!({
        item: makeItem({
          migrationId: 'mig_exp',
          sourceDriveId: 'src_exp',
          sizeBytes: payload.length,
          resumableSessionUri: 'https://upload.example/expired-uri',
        }),
        destinationParentId: 'dst_root',
        destinationGoogleAccount: 'dst@example.com',
      });

      expect(uploadDone).toBe(true);
      expect(refreshedCount).toBe(1);
      expect(clearedUris).toContain(null);
      expect(res.destinationDriveId).toBe('dst_fresh_id');
      expect(res.sourceSha256).toBe(expectedSha);
      expect(res.destinationSha256).toBe(expectedSha);
    });

    it('fails closed in verifyItemIntegrity when binary file has no checksum and source cannot be read', async () => {
      const tokenStore = makeInMemoryTokenStore();
      const futureIso = new Date(Date.now() + 3600_000).toISOString();
      await tokenStore.saveToken({
        workspaceId: 'ws_chk',
        uid: 'src_u',
        provider: 'google-drive',
        credentialScope: 'user_scoped',
        email: 'src@example.com',
        refreshToken: 'src_ref',
        accessToken: 'src_tok',
        accessTokenExpiresAtIso: futureIso,
      });
      await tokenStore.saveToken({
        workspaceId: 'ws_chk',
        uid: 'dst_u',
        provider: 'google-drive',
        credentialScope: 'user_scoped',
        email: 'dst@example.com',
        refreshToken: 'dst_ref',
        accessToken: 'dst_tok',
        accessTokenExpiresAtIso: futureIso,
      });

      const adapter = createGoogleDriveHandoverAdapter({
        workspaceId: 'ws_chk',
        migrationId: 'mig_chk',
        driveType: 'my_drive_personal',
        sourceOwnerUid: 'src_u',
        destinationOwnerUid: 'dst_u',
        tokenStore,
        getOAuthCreds: () => ({ googleClientId: 'cid', googleClientSecret: 'csec' }),
        fetchImpl: async (rawUrl) => {
          const url = String(rawUrl);
          if (url.includes('dst_no_sha?supportsAllDrives')) {
            return new Response(
              JSON.stringify({
                id: 'dst_no_sha',
                mimeType: 'application/octet-stream',
                size: '256',
                parents: ['dst_root'],
                trashed: false,
              }),
              { status: 200, headers: { 'Content-Type': 'application/json' } }
            );
          }
          if (url.includes('alt=media')) {
            return new Response('Forbidden', { status: 403 });
          }
          throw new Error(`Unexpected URL: ${url}`);
        },
      });

      const check = await adapter.verifyItemIntegrity!({
        item: makeItem({
          destinationDriveId: 'dst_no_sha',
          sizeBytes: 256,
          sourceSha256: null,
          md5Checksum: null,
        }),
      });

      expect(check.ok).toBe(false);
      expect(check.reason).toMatch(/checksum/i);
    });

    it('recovers when source ignores Range header on resume (returns 200 instead of 206) without appending duplicate bytes', async () => {
      const payload = Buffer.alloc(512, 0x55);
      const tokenStore = makeInMemoryTokenStore();
      const futureIso = new Date(Date.now() + 3600_000).toISOString();
      await tokenStore.saveToken({
        workspaceId: 'ws_200',
        uid: 'src_u',
        provider: 'google-drive',
        credentialScope: 'user_scoped',
        email: 'src@example.com',
        refreshToken: 'src_ref',
        accessToken: 'src_tok',
        accessTokenExpiresAtIso: futureIso,
      });
      await tokenStore.saveToken({
        workspaceId: 'ws_200',
        uid: 'dst_u',
        provider: 'google-drive',
        credentialScope: 'user_scoped',
        email: 'dst@example.com',
        refreshToken: 'dst_ref',
        accessToken: 'dst_tok',
        accessTokenExpiresAtIso: futureIso,
      });

      let sourceAttempts = 0;
      const adapter = createGoogleDriveHandoverAdapter({
        workspaceId: 'ws_200',
        migrationId: 'mig_200',
        driveType: 'my_drive_personal',
        sourceOwnerUid: 'src_u',
        destinationOwnerUid: 'dst_u',
        tokenStore,
        getOAuthCreds: () => ({ googleClientId: 'cid', googleClientSecret: 'csec' }),
        fetchImpl: async (rawUrl, init) => {
          const url = String(rawUrl);
          const headers = new Headers(init?.headers || {});
          if (url === 'https://upload.example/partial') {
            return new Response(null, { status: 308, headers: { Range: 'bytes=0-127' } });
          }
          if (url.includes('includeItemsFromAllDrives=true')) {
            return new Response(JSON.stringify({ files: [] }), { status: 200 });
          }
          if (url.includes('uploadType=resumable')) {
            return new Response(null, { status: 200, headers: { Location: 'https://upload.example/restarted' } });
          }
          if (url.includes('alt=media')) {
            sourceAttempts += 1;
            // First call had Range header and server erroneously returned 200 OK; second call has no Range header.
            if (sourceAttempts === 1) {
              expect(headers.get('Range')).toBe('bytes=128-');
              return new Response(new Uint8Array(payload), { status: 200 });
            }
            expect(headers.get('Range')).toBeNull();
            return new Response(new Uint8Array(payload), { status: 200 });
          }
          if (url === 'https://upload.example/restarted') {
            expect(headers.get('Content-Range')).toBe(`bytes 0-${payload.length - 1}/${payload.length}`);
            return new Response(
              JSON.stringify({ id: 'dst_clean_200', size: String(payload.length), sha256Checksum: sha256(payload) }),
              { status: 200 }
            );
          }
          throw new Error(`Unexpected URL: ${url}`);
        },
      });

      const res = await adapter.streamCopyItem!({
        item: makeItem({
          migrationId: 'mig_200',
          sourceDriveId: 'src_200',
          sizeBytes: payload.length,
          resumableSessionUri: 'https://upload.example/partial',
        }),
        destinationParentId: 'dst_root',
        destinationGoogleAccount: 'dst@example.com',
      });
      expect(res.destinationDriveId).toBe('dst_clean_200');
      expect(sourceAttempts).toBe(2);
    });
  });

  describe('Section 3 & 7: Durable handover leases, queue fallback, and recovery', () => {
    it('prevents concurrent same-phase execution via short DB leases and recovers expired leases', async () => {
      const { executor } = await createMigratedDb();
      const lifecycle = createWorkspaceLifecycleService(executor);
      const created = await lifecycle.createCompanyWorkspaceFromVerifiedPayment({
        paymentId: 'pay_lease_1',
        paymentStatus: 'succeeded',
        purchaserUid: 'admin_1',
        purchaserEmail: 'admin1@example.com',
        workspaceName: 'Lease Corp',
        planKey: 'business',
        seatLimit: 5,
      });
      const wsId = created.workspace!.workspaceId;
      const handover = createDriveHandoverService(executor, { leaseTtlMs: 30_000 });
      const mig = await handover.startMigration({
        workspaceId: wsId,
        callerUid: 'admin_1',
        handoverKind: 'admin_transfer',
        sourceOwnerUid: 'admin_1',
        destinationOwnerUid: 'staff_1',
        driveType: 'my_drive_personal',
        sourceRootFolderId: 'root_src_1',
      });

      const claim1 = await handover.claimPhaseLease(mig.id, 'worker_a', 60_000);
      expect(claim1.acquired).toBe(true);
      const claim2 = await handover.claimPhaseLease(mig.id, 'worker_b', 60_000);
      expect(claim2.acquired).toBe(false);

      // Simulate crashed worker leaving expired lease in copy_in_progress
      await executor.query(
        `UPDATE workspace_drive_handover_migrations
         SET status = 'copy_in_progress',
             lease_expires_at = NOW() - INTERVAL '5 minutes'
         WHERE id = $1`,
        [mig.id]
      );
      const recoverable = await handover.listRecoverableMigrations();
      expect(recoverable.some((m) => m.id === mig.id)).toBe(true);

      const claim3 = await handover.claimPhaseLease(mig.id, 'worker_c', 60_000);
      expect(claim3.acquired).toBe(true);
      await handover.releasePhaseLease(mig.id, 'worker_c');

      expect(classifyDriveHandoverHttpError(410)).toEqual({ code: 'DRIVE_SESSION_EXPIRED', retryable: true });
      expect(classifyDriveHandoverHttpError(416)).toEqual({ code: 'DRIVE_RANGE_NOT_SATISFIABLE', retryable: true });
      expect(resolveRecoveryPhaseFromStatus('inventory_in_progress')).toBe('inventory');
      expect(resolveRecoveryPhaseFromStatus('copy_in_progress')).toBe('execute');
      expect(resolveRecoveryPhaseFromStatus('verification_in_progress')).toBe('verify');
      expect(resolveRecoveryPhaseFromStatus('completed')).toBeNull();
      expect(buildDriveHandoverJobId('mig/1', 'execute')).toBe('dh__mig_1__execute');
    });

    it('runs driveHandoverQueue cleanly in fallback mode without Redis and recovers pending migrations', async () => {
      const { executor } = await createMigratedDb();
      const lifecycle = createWorkspaceLifecycleService(executor);
      const created = await lifecycle.createCompanyWorkspaceFromVerifiedPayment({
        paymentId: 'pay_q_1',
        paymentStatus: 'succeeded',
        purchaserUid: 'admin_q',
        purchaserEmail: 'adminq@example.com',
        workspaceName: 'Queue Corp',
        planKey: 'business',
        seatLimit: 5,
      });
      const wsId = created.workspace!.workspaceId;
      const handover = createDriveHandoverService(executor);
      const mig = await handover.startMigration({
        workspaceId: wsId,
        callerUid: 'admin_q',
        handoverKind: 'admin_transfer',
        sourceOwnerUid: 'admin_q',
        destinationOwnerUid: 'staff_q',
        driveType: 'my_drive_personal',
        sourceRootFolderId: 'root_q',
      });
      await executor.query(
        `UPDATE workspace_drive_handover_migrations SET status = 'copy_in_progress' WHERE id = $1`,
        [mig.id]
      );

      const processed: string[] = [];
      const q = createDriveHandoverQueue({
        handoverService: handover,
        enableBullMq: false,
        processPhase: async (job) => {
          processed.push(`${job.migrationId}:${job.phase}`);
        },
      });
      const scheduled = await q.recoverPendingMigrations();
      expect(scheduled).toEqual([{ migrationId: mig.id, phase: 'execute' }]);
      await new Promise((r) => setTimeout(r, 25));
      expect(processed).toEqual([`${mig.id}:execute`]);
      expect(q.getDiagnostics().mode).toBe('in_process_fallback');
      await q.close();
    });
  });

  describe('Section 4: Authority outbox permanent vs transient failure handling', () => {
    it('marks permanent 404 WORKSPACE_NOT_FOUND as failed_permanent immediately while retrying transient errors', async () => {
      const { executor } = await createMigratedDb();
      const lifecycle = createWorkspaceLifecycleService(executor);
      const created = await lifecycle.createCompanyWorkspaceFromVerifiedPayment({
        paymentId: 'pay_ob_1',
        paymentStatus: 'succeeded',
        purchaserUid: 'admin_ob',
        purchaserEmail: 'adminob@example.com',
        workspaceName: 'Outbox Corp',
        planKey: 'business',
        seatLimit: 5,
      });
      const wsId = created.workspace!.workspaceId;
      const outbox = createWorkspaceAuthorityOutboxService(executor);

      const permItem = await enqueueAuthorityOutboxInTx(executor, {
        operationType: 'staff_departure_revoke',
        workspaceId: wsId,
        entityId: 'dep_perm_1',
        actorUid: 'admin_ob',
        targetUid: 'staff_perm',
        payload: { departureId: 'dep_perm_1', departingStaffUid: 'staff_perm', actorUid: 'admin_ob' },
      });
      const transientItem = await enqueueAuthorityOutboxInTx(executor, {
        operationType: 'staff_departure_revoke',
        workspaceId: wsId,
        entityId: 'dep_temp_1',
        actorUid: 'admin_ob',
        targetUid: 'staff_temp',
        payload: { departureId: 'dep_temp_1', departingStaffUid: 'staff_temp', actorUid: 'admin_ob' },
      });

      const permRes = await outbox.processOutboxItem(permItem.id, {
        revokeStaffExternal: async () => {
          const e = Object.assign(new Error('Workspace not found.'), {
            code: 'WORKSPACE_NOT_FOUND',
            status: 404,
          });
          throw e;
        },
      });
      expect(permRes.outcome).toBe('failed_permanent');
      expect(permRes.record?.status).toBe('failed_permanent');
      expect(permRes.record?.attempts).toBe(1);

      const tempRes = await outbox.processOutboxItem(transientItem.id, {
        revokeStaffExternal: async () => {
          const e = Object.assign(new Error('Firebase temporarily unavailable'), {
            code: 'UNAVAILABLE',
            status: 503,
          });
          throw e;
        },
      });
      expect(tempRes.outcome).toBe('retry_scheduled');
      expect(tempRes.record?.status).toBe('pending');
      expect(tempRes.record?.attempts).toBe(1);
    });
  });

  describe('Section 5: Migration 015 FKs, exactly-one-Admin invariant, and readiness validator', () => {
    it('reports complete schema health including Migration 014 oauth_pending_states columns, FKs, indexes, and trigger', async () => {
      const { executor } = await createMigratedDb();
      const status = await getPostgresMigrationStatus(executor);
      expect(status.currentVersion).toBe(15);
      expect(status.upToDate).toBe(true);
      expect(status.missingTables).toEqual([]);
      expect(status.missingColumns).toEqual([]);
      expect(status.missingIndexes).toEqual([]);
      expect(status.invalidIndexes).toEqual([]);
      expect(status.missingForeignKeys).toEqual([]);
      expect(status.unvalidatedConstraints).toEqual([]);
      expect(status.missingTriggers).toEqual([]);
    });

    it('enforces FKs and exactly-one-active-Admin invariant (blocks 0 and >1, allows atomic transfer)', async () => {
      const { executor } = await createMigratedDb();
      const lifecycle = createWorkspaceLifecycleService(executor);
      const created = await lifecycle.createCompanyWorkspaceFromVerifiedPayment({
        paymentId: 'pay_inv_1',
        paymentStatus: 'succeeded',
        purchaserUid: 'admin_inv',
        purchaserEmail: 'admininv@example.com',
        workspaceName: 'Invariant Corp',
        planKey: 'business',
        seatLimit: 5,
      });
      const wsId = created.workspace!.workspaceId;

      await executor.query(
        `INSERT INTO workspace_accounts (uid, email, display_name, account_type, active_workspace_id, email_verified)
         VALUES ('staff_inv', 'staffinv@example.com', 'Staff', 'company_member', $1, TRUE)`,
        [wsId]
      );
      await executor.query(
        `INSERT INTO workspace_memberships (workspace_id, user_id, role, status, email, display_name)
         VALUES ($1, 'staff_inv', 'company_staff', 'active', 'staffinv@example.com', 'Staff')`,
        [wsId]
      );

      // 1. FK rejects orphan workspace_memberships row
      await expect(
        executor.query(
          `INSERT INTO workspace_memberships (workspace_id, user_id, role, status, email, display_name)
           VALUES ('ws_nonexistent', 'staff_inv', 'company_staff', 'active', 'x@example.com', 'X')`
        )
      ).rejects.toThrow();

      // 2. Unique partial index blocks >1 active Company Admin
      await expect(
        executor.query(
          `UPDATE workspace_memberships SET role = 'company_admin' WHERE workspace_id = $1 AND user_id = 'staff_inv'`,
          [wsId]
        )
      ).rejects.toThrow();

      // 3. Deferred constraint trigger blocks 0 active Company Admins at commit
      await expect(
        executor.transaction(async (tx) => {
          await tx.query(
            `UPDATE workspace_memberships SET role = 'company_staff' WHERE workspace_id = $1 AND user_id = 'admin_inv'`,
            [wsId]
          );
        })
      ).rejects.toThrow(/exactly one active Company Admin/i);

      // 4. Atomic swap inside one transaction succeeds (deferred trigger sees 1 active Admin at commit)
      await executor.transaction(async (tx) => {
        await tx.query(
          `UPDATE workspace_memberships SET role = 'company_staff' WHERE workspace_id = $1 AND user_id = 'admin_inv'`,
          [wsId]
        );
        await tx.query(
          `UPDATE workspace_memberships SET role = 'company_admin' WHERE workspace_id = $1 AND user_id = 'staff_inv'`,
          [wsId]
        );
      });

      const admins = await executor.query<{ user_id: string }>(
        `SELECT user_id FROM workspace_memberships WHERE workspace_id = $1 AND role = 'company_admin' AND status = 'active'`,
        [wsId]
      );
      expect(admins.rows.map((r) => r.user_id)).toEqual(['staff_inv']);
    });
  });

  describe('Sections 8 & 9: 4-hour lifecycle & Drive protection defaults', () => {
    it('preserves 240-minute inactivity policy, disables Stage 2 eviction, and forbids customer Drive deletion', () => {
      const idle = resolveDrivePersistenceIdleConfig({});
      expect(idle.idleMinutes).toBe(240);
      expect(resolveStage2CacheEvictionEnabled({})).toBe(false);
      const delPolicy = resolveDriveAllowCustomerDelete({});
      expect(delPolicy.allow).toBe(false);
    });
  });
});
