import { PGlite } from '@electric-sql/pglite';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import {
  classifyDriveHandoverHttpError,
  createDriveHandoverService,
  DriveHandoverError,
} from '../../src/lib/driveHandoverService.ts';
import { runPostgresSyncMigrations } from '../../src/lib/postgresMigrations.ts';
import { createPgliteExecutor, type PostgresExecutor } from '../../src/lib/postgresPool.ts';
import { createWorkspaceLifecycleService } from '../../src/lib/workspaceLifecycleService.ts';

describe('Phase 4: Google Drive ownership & connection handover engine', () => {
  let pg: PGlite;
  let executor: PostgresExecutor;
  let workspaceId = '';
  const adminUid = 'uid_drive_admin';
  const nextAdminUid = 'uid_drive_next_admin';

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
      await tx.query('DELETE FROM workspace_processed_payments');
      await tx.query('DELETE FROM workspace_memberships');
      await tx.query('DELETE FROM workspace_records');
      await tx.query('DELETE FROM workspace_accounts');
    });

    const lifecycle = createWorkspaceLifecycleService(executor);
    const created = await lifecycle.createCompanyWorkspaceFromVerifiedPayment({
      paymentId: `pay_dh_${Date.now()}_${Math.random()}`,
      paymentStatus: 'succeeded',
      purchaserUid: adminUid,
      purchaserEmail: 'old-admin@acme.test',
      workspaceName: 'Drive Handover Co',
      planKey: 'business',
      seatLimit: 5,
    });
    workspaceId = created.workspace!.workspaceId;
  });

  afterAll(async () => {
    await pg.close();
  });

  it('handles Shared Drive handover by verifying organizer role WITHOUT copying any files', async () => {
    const svc = createDriveHandoverService(executor);
    const mig = await svc.startMigration({
      workspaceId,
      callerUid: adminUid,
      handoverKind: 'admin_transfer',
      sourceOwnerUid: adminUid,
      destinationOwnerUid: nextAdminUid,
      driveType: 'shared_drive',
      sourceRootFolderId: 'sd_root_001',
      destinationGoogleAccount: 'new-admin@acme.test',
    });

    // Missing organizer permission blocks cutover safely
    const blocked = await svc.runInventory({
      workspaceId,
      callerUid: adminUid,
      migrationId: mig.id,
      adapter: {
        verifySharedDriveOrganizer: async () => ({ isOrganizer: false, reason: 'Content manager only' }),
      },
    });
    expect(blocked.status).toBe('failed_recoverable');
    expect(blocked.lastErrorCode).toBe('SHARED_DRIVE_ORGANIZER_REQUIRED');

    // Once Organizer access is granted, Shared Drive is cutover_ready with preserved canonical ID
    const ready = await svc.runInventory({
      workspaceId,
      callerUid: adminUid,
      migrationId: mig.id,
      adapter: {
        verifySharedDriveOrganizer: async () => ({ isOrganizer: true }),
      },
    });
    expect(ready.status).toBe('cutover_ready');
    expect(ready.filesCopied).toBe(0);

    const cutover = await svc.cutoverAndActivate({
      workspaceId,
      callerUid: adminUid,
      migrationId: mig.id,
    });
    expect(cutover.migration.status).toBe('completed');
    expect(cutover.idMap).toEqual({ sd_root_001: 'sd_root_001' });
  });

  it('runs paginated My Drive inventory, ownership transfer fallback, bounded streaming copy, checksum verification, and canonical ID replacement', async () => {
    const svc = createDriveHandoverService(executor);
    const mig = await svc.startMigration({
      workspaceId,
      callerUid: adminUid,
      handoverKind: 'admin_transfer',
      sourceOwnerUid: adminUid,
      destinationOwnerUid: nextAdminUid,
      driveType: 'my_drive_personal',
      sourceRootFolderId: 'src_root',
      sourceGoogleAccount: 'old@gmail.com',
      destinationGoogleAccount: 'new@gmail.com',
    });

    // Cutover BEFORE inventory/verification must be rejected
    await expect(
      svc.cutoverAndActivate({
        workspaceId,
        callerUid: adminUid,
        migrationId: mig.id,
      })
    ).rejects.toBeInstanceOf(DriveHandoverError);

    const inv = await svc.runInventory({
      workspaceId,
      callerUid: adminUid,
      migrationId: mig.id,
      adapter: {
        listInventoryPage: async ({ cursor }) => {
          if (!cursor) {
            return {
              nextCursor: 'page_2',
              items: [
                {
                  sourceDriveId: 'src_root',
                  sourceParentId: null,
                  itemKind: 'folder',
                  mimeType: 'application/vnd.google-apps.folder',
                  sizeBytes: 0,
                },
                {
                  sourceDriveId: 'src_file_own',
                  sourceParentId: 'src_root',
                  itemKind: 'file',
                  mimeType: 'application/octet-stream',
                  sizeBytes: 1024,
                  sourceSha256: 'sha_own_1',
                  ownershipTransferEligible: true,
                },
              ],
            };
          }
          return {
            nextCursor: null,
            items: [
              {
                sourceDriveId: 'src_file_copy',
                sourceParentId: 'src_root',
                itemKind: 'file',
                mimeType: 'application/octet-stream',
                sizeBytes: 2048,
                sourceSha256: 'sha_copy_2',
                ownershipTransferEligible: false,
              },
            ],
          };
        },
      },
    });
    expect(inv.totalDiscoveredFolders).toBe(1);
    expect(inv.totalDiscoveredFiles).toBe(2);
    expect(inv.estimatedSizeBytes).toBe(3072);

    const verified = await svc.executeAndVerify({
      workspaceId,
      callerUid: adminUid,
      migrationId: mig.id,
      concurrency: 2,
      adapter: {
        requestAndVerifyOwnershipTransfer: async () => ({
          requested: true,
          accepted: false,
          reason: 'Cross-consumer Gmail ownership transfer requires copy',
        }),
        streamCopyItem: async ({ item }) => ({
          destinationDriveId: `dst_${item.sourceDriveId}`,
          destinationSha256: item.sourceSha256,
        }),
        verifyItemIntegrity: async () => ({ ok: true }),
      },
    });
    expect(verified.status).toBe('cutover_ready');
    expect(verified.filesVerified).toBe(3);
    expect(verified.filesFailed).toBe(0);

    let activatedMap: Record<string, string> = {};
    const cutover = await svc.cutoverAndActivate({
      workspaceId,
      callerUid: adminUid,
      migrationId: mig.id,
      onActivateCanonicalIds: async ({ idMap }) => {
        activatedMap = idMap;
      },
    });
    expect(cutover.migration.status).toBe('completed');
    expect(activatedMap).toEqual({
      src_root: 'dst_src_root',
      src_file_own: 'dst_src_file_own',
      src_file_copy: 'dst_src_file_copy',
    });
  });

  it('blocks cutover on checksum mismatch and classifies HTTP 401/403/404/429/503 errors accurately', async () => {
    const svc = createDriveHandoverService(executor);
    const mig = await svc.startMigration({
      workspaceId,
      callerUid: adminUid,
      handoverKind: 'admin_transfer',
      sourceOwnerUid: adminUid,
      destinationOwnerUid: nextAdminUid,
      driveType: 'my_drive_workspace',
      sourceRootFolderId: 'src_ws_root',
    });

    await svc.runInventory({
      workspaceId,
      callerUid: adminUid,
      migrationId: mig.id,
      adapter: {
        listInventoryPage: async () => ({
          nextCursor: null,
          items: [
            {
              sourceDriveId: 'bad_file',
              sourceParentId: 'src_ws_root',
              itemKind: 'file',
              mimeType: 'application/octet-stream',
              sizeBytes: 512,
              sourceSha256: 'expected_sha',
            },
          ],
        }),
      },
    });

    const failed = await svc.executeAndVerify({
      workspaceId,
      callerUid: adminUid,
      migrationId: mig.id,
      adapter: {
        streamCopyItem: async () => ({
          destinationDriveId: 'dst_bad_file',
          destinationSha256: 'corrupted_sha',
        }),
      },
    });
    expect(failed.status).toBe('failed_recoverable');
    expect(failed.filesFailed).toBe(1);

    await expect(
      svc.cutoverAndActivate({
        workspaceId,
        callerUid: adminUid,
        migrationId: mig.id,
      })
    ).rejects.toMatchObject({ code: 'NOT_CUTOVER_READY' });

    expect(classifyDriveHandoverHttpError(401)).toEqual({ code: 'DRIVE_AUTH_EXPIRED', retryable: false });
    expect(classifyDriveHandoverHttpError(403)).toEqual({ code: 'DRIVE_PERMISSION_DENIED', retryable: false });
    expect(classifyDriveHandoverHttpError(404)).toEqual({ code: 'DRIVE_SOURCE_NOT_FOUND', retryable: false });
    expect(classifyDriveHandoverHttpError(429)).toEqual({ code: 'DRIVE_RATE_LIMITED', retryable: true });
    expect(classifyDriveHandoverHttpError(503)).toEqual({ code: 'DRIVE_UPSTREAM_ERROR', retryable: true });
  });
});
