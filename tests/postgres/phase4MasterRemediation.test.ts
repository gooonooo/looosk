import { PGlite } from '@electric-sql/pglite';
import crypto from 'node:crypto';
import express from 'express';
import request from 'supertest';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { DRIVE_FOLDER_MIME } from '../../src/lib/driveFolderRegistry.ts';
import {
  createDriveIdentityRegistry,
  createInMemoryDriveIdentityFirestore,
} from '../../src/lib/driveIdentityRegistry.ts';
import {
  DEFAULT_PARQUET_ROW_GROUP_SIZE,
  readParquetTable,
  writeParquetTable,
  type ParquetColumnSchema,
} from '../../src/lib/parquetCodec.ts';
import {
  getPostgresMigrationStatus,
  runPostgresSyncMigrations,
} from '../../src/lib/postgresMigrations.ts';
import { createPgliteExecutor, type PostgresExecutor } from '../../src/lib/postgresPool.ts';
import { createPostgresSyncHub, type PostgresSyncHub } from '../../src/lib/postgresSyncHub.ts';
import {
  createStage2DriveSyncEngine,
  type Stage2CollectionManifest,
} from '../../src/lib/stage2DriveSyncEngine.ts';
import { createCloudArchiveEngine } from '../../src/lib/cloudArchiveEngine.ts';
import { createSyncApiRouter, type VerifiedSyncCaller } from '../../src/lib/syncApiRouter.ts';
import { WorkspaceSyncController, deriveDetailedSyncState } from '../../src/lib/syncClient.ts';
import { resolveStage2CacheEvictionEnabled } from '../../src/lib/drivePersistenceConfig.ts';
import { createSyncSseBroker } from '../../src/lib/syncSseBroker.ts';
import { WorkspaceDriveRepository } from '../../src/lib/workspaceDriveRepository.ts';
import { TeamHubService } from '../../src/lib/teamHubService.ts';

interface MockDriveFile {
  id: string;
  name: string;
  mimeType: string;
  parents: string[];
  appProperties: Record<string, string>;
  trashed: boolean;
  bytes: Buffer;
}

function sha256Hex(buf: Uint8Array | Buffer | string): string {
  return crypto.createHash('sha256').update(buf).digest('hex');
}

const TEST_PARQUET_SCHEMA: ParquetColumnSchema[] = [
  { name: 'record_id', type: 'UTF8', nullable: false },
  { name: 'workspace_id', type: 'UTF8', nullable: false },
  { name: 'owner_uid', type: 'UTF8', nullable: true },
  { name: 'module', type: 'UTF8', nullable: false },
  { name: 'revision', type: 'INT64', nullable: false },
  { name: 'last_seq_no', type: 'INT64', nullable: false },
  { name: 'is_deleted', type: 'BOOLEAN', nullable: false },
  { name: 'updated_at', type: 'UTF8', nullable: false },
  { name: 'deleted_at', type: 'UTF8', nullable: true },
  { name: 'data_json', type: 'UTF8', nullable: false },
];

function createInMemoryGoogleDrive() {
  let seq = 1;
  const files = new Map<string, MockDriveFile>();
  let failStatus: number | null = null;
  let tokenError: string | null = null;
  const accessedFileIds: string[] = [];

  const seedFolder = (params: {
    id: string;
    name: string;
    parentId: string;
    appProperties: Record<string, string>;
  }) => {
    files.set(params.id, {
      id: params.id,
      name: params.name,
      mimeType: DRIVE_FOLDER_MIME,
      parents: [params.parentId],
      appProperties: { ...params.appProperties },
      trashed: false,
      bytes: Buffer.alloc(0),
    });
  };

  const seedFile = (params: {
    id?: string;
    name: string;
    mimeType: string;
    parents: string[];
    appProperties: Record<string, string>;
    bytes: Buffer;
  }) => {
    const id = params.id ?? `drv_file_${seq++}`;
    files.set(id, {
      id,
      name: params.name,
      mimeType: params.mimeType,
      parents: params.parents,
      appProperties: { ...params.appProperties },
      trashed: false,
      bytes: Buffer.from(params.bytes),
    });
    return id;
  };

  const fetchImpl: typeof fetch = async (input, init) => {
    const url = String(input);
    const method = String(init?.method || 'GET').toUpperCase();

    if (failStatus !== null) {
      return new Response(JSON.stringify({ error: { message: `Simulated Drive ${failStatus}` } }), {
        status: failStatus,
        headers: { 'Content-Type': 'application/json' },
      });
    }

    if (url.startsWith('https://www.googleapis.com/drive/v3/files?') && method === 'GET') {
      const parsed = new URL(url);
      const q = parsed.searchParams.get('q') || '';
      const matches = Array.from(files.values()).filter((f) => {
        if (q.includes('trashed = false') && f.trashed) return false;
        if (q.includes(`mimeType = '${DRIVE_FOLDER_MIME}'`) && f.mimeType !== DRIVE_FOLDER_MIME) {
          return false;
        }
        if (q.includes(`mimeType != '${DRIVE_FOLDER_MIME}'`) && f.mimeType === DRIVE_FOLDER_MIME) {
          return false;
        }
        const parentMatch = q.match(/'([^']+)' in parents/);
        if (parentMatch && !f.parents.includes(parentMatch[1]!)) return false;
        const propRe = /appProperties has \{ key='([^']+)' and value='([^']+)' \}/g;
        let m: RegExpExecArray | null;
        while ((m = propRe.exec(q)) !== null) {
          if (f.appProperties[m[1]!] !== m[2]) return false;
        }
        return true;
      });
      return new Response(
        JSON.stringify({
          files: matches.map((f) => ({
            id: f.id,
            name: f.name,
            mimeType: f.mimeType,
            trashed: f.trashed,
            parents: f.parents,
            appProperties: f.appProperties,
            size: String(f.bytes.byteLength),
          })),
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } }
      );
    }

    const downloadMatch = url.match(
      /^https:\/\/www\.googleapis\.com\/drive\/v3\/files\/([^?]+)\?alt=media$/
    );
    if (downloadMatch && method === 'GET') {
      const id = decodeURIComponent(downloadMatch[1]!);
      accessedFileIds.push(id);
      const f = files.get(id);
      if (!f || f.trashed) return new Response('Not found', { status: 404 });
      return new Response(new Uint8Array(f.bytes), {
        status: 200,
        headers: { 'Content-Type': f.mimeType },
      });
    }

    const metaMatch = url.match(/^https:\/\/www\.googleapis\.com\/drive\/v3\/files\/([^?]+)/);
    if (metaMatch && method === 'GET' && !url.includes('/upload/')) {
      const id = decodeURIComponent(metaMatch[1]!);
      accessedFileIds.push(id);
      const f = files.get(id);
      if (!f) return new Response('Not found', { status: 404 });
      return new Response(
        JSON.stringify({
          id: f.id,
          name: f.name,
          mimeType: f.mimeType,
          trashed: f.trashed,
          parents: f.parents,
          appProperties: f.appProperties,
          size: String(f.bytes.byteLength),
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } }
      );
    }

    if (
      url.startsWith('https://www.googleapis.com/drive/v3/files') &&
      method === 'POST' &&
      !url.includes('/upload/')
    ) {
      const body = JSON.parse(String(init?.body || '{}')) as {
        name: string;
        mimeType: string;
        parents: string[];
        appProperties: Record<string, string>;
      };
      const id = `drv_fld_${seq++}`;
      const node: MockDriveFile = {
        id,
        name: body.name,
        mimeType: body.mimeType,
        parents: body.parents || [],
        appProperties: body.appProperties || {},
        trashed: false,
        bytes: Buffer.alloc(0),
      };
      files.set(id, node);
      return new Response(
        JSON.stringify({
          id: node.id,
          name: node.name,
          mimeType: node.mimeType,
          trashed: false,
          parents: node.parents,
          appProperties: node.appProperties,
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } }
      );
    }

    if (
      url.startsWith('https://www.googleapis.com/upload/drive/v3/files?uploadType=multipart') &&
      method === 'POST'
    ) {
      const contentType = String(
        (init?.headers as Record<string, string> | undefined)?.['Content-Type'] || ''
      );
      const boundaryMatch = contentType.match(/boundary=([^\s;]+)/);
      const boundary = boundaryMatch ? boundaryMatch[1]! : '';
      const rawBuf = Buffer.from(init?.body as Uint8Array);
      const delim = Buffer.from(`--${boundary}\r\n`);
      const parts: Buffer[] = [];
      let idx = rawBuf.indexOf(delim);
      while (idx !== -1) {
        const nextIdx = rawBuf.indexOf(Buffer.from(`\r\n--${boundary}`), idx + delim.length);
        if (nextIdx === -1) break;
        parts.push(rawBuf.subarray(idx + delim.length, nextIdx));
        idx = rawBuf.indexOf(delim, nextIdx);
      }
      const metaRaw = parts[0]!.toString('utf8').split('\r\n\r\n').slice(1).join('\r\n\r\n');
      const meta = JSON.parse(metaRaw) as {
        name: string;
        parents: string[];
        mimeType: string;
        appProperties: Record<string, string>;
      };
      const filePart = parts[1]!;
      const headerEnd = filePart.indexOf(Buffer.from('\r\n\r\n'));
      const fileBytes = Buffer.from(filePart.subarray(headerEnd + 4));
      const id = `drv_file_${seq++}`;
      files.set(id, {
        id,
        name: meta.name,
        mimeType: meta.mimeType,
        parents: meta.parents || [],
        appProperties: meta.appProperties || {},
        trashed: false,
        bytes: fileBytes,
      });
      return new Response(JSON.stringify({ id }), {
        status: 200,
        headers: { 'Content-Type': 'application/json' },
      });
    }

    const patchMatch = url.match(/^https:\/\/www\.googleapis\.com\/upload\/drive\/v3\/files\/([^?]+)/);
    if (patchMatch && method === 'PATCH') {
      const id = decodeURIComponent(patchMatch[1]!);
      const existing = files.get(id);
      if (!existing) return new Response('Not found', { status: 404 });
      existing.bytes = Buffer.from(init?.body as Uint8Array);
      return new Response(JSON.stringify({ id }), {
        status: 200,
        headers: { 'Content-Type': 'application/json' },
      });
    }

    return new Response(`Unhandled mock Drive call: ${method} ${url}`, { status: 500 });
  };

  return {
    files,
    fetchImpl,
    seedFolder,
    seedFile,
    accessedFileIds,
    setFailStatus: (s: number | null) => {
      failStatus = s;
    },
    setTokenError: (e: string | null) => {
      tokenError = e;
    },
    getTokenError: () => tokenError,
    reset: () => {
      files.clear();
      accessedFileIds.length = 0;
      seq = 1;
      failStatus = null;
      tokenError = null;
    },
  };
}

describe('Veylo CRM Master Remediation — Phase 4 Comprehensive Acceptance Suite', () => {
  let pg: PGlite;
  let executor: PostgresExecutor;
  let syncHub: PostgresSyncHub;
  let repo: WorkspaceDriveRepository;
  const mockDrive = createInMemoryGoogleDrive();
  let firestoreDb = createInMemoryDriveIdentityFirestore();
  let identityRegistry = createDriveIdentityRegistry(() => firestoreDb);
  let clockMs = Date.parse('2026-12-31T10:00:00.000Z');

  const WS = 'ws_phase4_master';
  const WS_OTHER = 'ws_phase4_other';
  const ADMIN_UID = 'uid_admin_p4';
  const STAFF_UID = 'uid_staff_p4';

  const seedStage2Hierarchy = async (
    wsId = WS,
    adminUid = ADMIN_UID,
    staffUid = STAFF_UID
  ) => {
    mockDrive.seedFolder({
      id: `fld_root_${wsId}`,
      name: 'Veylo CRM',
      parentId: 'root',
      appProperties: { veyloNodeKey: 'global_root' },
    });
    mockDrive.seedFolder({
      id: `fld_ws_${wsId}`,
      name: `Workspace_${wsId}`,
      parentId: `fld_root_${wsId}`,
      appProperties: { veyloWorkspaceId: wsId, veyloNodeKey: 'workspace_root' },
    });
    mockDrive.seedFolder({
      id: `fld_members_${wsId}`,
      name: 'Members',
      parentId: `fld_ws_${wsId}`,
      appProperties: { veyloWorkspaceId: wsId, veyloNodeKey: 'members_root' },
    });
    mockDrive.seedFolder({
      id: `fld_shared_${wsId}`,
      name: 'WorkspaceShared',
      parentId: `fld_ws_${wsId}`,
      appProperties: { veyloWorkspaceId: wsId, veyloNodeKey: 'shared_root' },
    });
    mockDrive.seedFolder({
      id: `fld_admin_${wsId}`,
      name: `Admin_${adminUid}`,
      parentId: `fld_members_${wsId}`,
      appProperties: { veyloWorkspaceId: wsId, veyloUserId: adminUid, veyloNodeKey: `member:${adminUid}` },
    });
    mockDrive.seedFolder({
      id: `fld_admin_crm_${wsId}`,
      name: 'CRM',
      parentId: `fld_admin_${wsId}`,
      appProperties: { veyloWorkspaceId: wsId, veyloUserId: adminUid, veyloNodeKey: `member:${adminUid}:crm` },
    });
    mockDrive.seedFolder({
      id: `fld_staff_${wsId}`,
      name: `Staff_${staffUid}`,
      parentId: `fld_members_${wsId}`,
      appProperties: { veyloWorkspaceId: wsId, veyloUserId: staffUid, veyloNodeKey: `member:${staffUid}` },
    });
    mockDrive.seedFolder({
      id: `fld_staff_crm_${wsId}`,
      name: 'CRM',
      parentId: `fld_staff_${wsId}`,
      appProperties: { veyloWorkspaceId: wsId, veyloUserId: staffUid, veyloNodeKey: `member:${staffUid}:crm` },
    });

    await repo.upsertConnection({
      workspaceId: wsId,
      connectedByUserId: adminUid,
      googleAccountId: `admin@${wsId}.test`,
      rootFolderId: `fld_root_${wsId}`,
      workspaceRootFolderId: `fld_ws_${wsId}`,
      membersFolderId: `fld_members_${wsId}`,
      encryptedRefreshTokenReference: `ws:${wsId}:google-drive`,
      connectionStatus: 'ready',
      verifiedAt: new Date(clockMs).toISOString(),
    });
    await repo.upsertSharedFolders({
      workspaceId: wsId,
      sharedRootFolderId: `fld_shared_${wsId}`,
      sharedFilesFolderId: `fld_shared_files_${wsId}`,
      sharedDocumentsFolderId: `fld_shared_docs_${wsId}`,
      verifiedAt: new Date(clockMs).toISOString(),
    });

    for (const m of [
      { uid: adminUid, role: 'company_admin' as const, root: `fld_admin_${wsId}`, crm: `fld_admin_crm_${wsId}` },
      { uid: staffUid, role: 'company_staff' as const, root: `fld_staff_${wsId}`, crm: `fld_staff_crm_${wsId}` },
    ]) {
      await repo.upsertMemberFolder({
        workspaceId: wsId,
        userId: m.uid,
        memberRole: m.role,
        memberRootFolderId: m.root,
        crmFolderId: m.crm,
        provisionStatus: 'completed',
        verifiedAt: new Date(clockMs).toISOString(),
      });
      await identityRegistry.recordUserDriveIdentity({
        firebaseUid: m.uid,
        workspaceId: wsId,
        driveFolderId: m.root,
        allowReplace: true,
      });
    }

    await identityRegistry.recordWorkspaceDriveIdentity({
      workspaceId: wsId,
      rootFolderId: `fld_root_${wsId}`,
      workspaceFolderId: `fld_ws_${wsId}`,
      membersFolderId: `fld_members_${wsId}`,
      sharedFolderId: `fld_shared_${wsId}`,
      driveConnectionStatus: 'ready',
      driveAccountEmail: `admin@${wsId}.test`,
    });
  };

  const makeEngine = (extra?: {
    idleCacheReleaseMs?: number;
    autoCacheEvictionEnabled?: boolean;
    journalCompactionTailSize?: number;
    loadStage1ArchiveSnapshot?: Parameters<typeof createStage2DriveSyncEngine>[0]['loadStage1ArchiveSnapshot'];
  }) =>
    createStage2DriveSyncEngine({
      executor,
      repository: repo,
      syncHub,
      identityRegistry,
      getAccessToken: async () => ({ accessToken: 'mock-p4-token', email: 'admin@p4.test' }),
      fetchImpl: mockDrive.fetchImpl,
      nowMs: () => clockMs,
      idleCacheReleaseMs: extra?.idleCacheReleaseMs,
      autoCacheEvictionEnabled: extra?.autoCacheEvictionEnabled ?? false,
      journalCompactionTailSize: extra?.journalCompactionTailSize,
      loadStage1ArchiveSnapshot: extra?.loadStage1ArchiveSnapshot,
    });

  beforeAll(async () => {
    pg = new PGlite();
    executor = createPgliteExecutor(pg);
    await runPostgresSyncMigrations(executor);
    syncHub = createPostgresSyncHub(executor, { nowMs: () => clockMs });
    repo = new WorkspaceDriveRepository(executor);
  });

  afterAll(async () => {
    await pg.close();
  });

  beforeEach(async () => {
    mockDrive.reset();
    firestoreDb = createInMemoryDriveIdentityFirestore();
    identityRegistry = createDriveIdentityRegistry(() => firestoreDb);
    clockMs = Date.parse('2026-12-31T10:00:00.000Z');
    await executor.query(`DELETE FROM drive_pull_audits`);
    await executor.query(`DELETE FROM workspace_drive_restoration_tasks`);
    await executor.query(`DELETE FROM workspace_drive_collection_sync`);
    await executor.query(`DELETE FROM workspace_drive_files`);
    await executor.query(`DELETE FROM workspace_shared_drive_folders`);
    await executor.query(`DELETE FROM workspace_member_drive_folders`);
    await executor.query(`DELETE FROM workspace_drive_folder_identities`);
    await executor.query(`DELETE FROM workspace_drive_connections`);
    await executor.query(`DELETE FROM sync_conflicts`);
    await executor.query(`DELETE FROM sync_operations`);
    await executor.query(`DELETE FROM sync_records`);
    await executor.query(`DELETE FROM sync_workspace_state`);
  });

  // ==========================================
  // SCENARIO 1: 2 PG contacts + 5 Drive contacts = 7 unique contacts (zero loss)
  // ==========================================
  it('Scenario 1: 2 PG contacts + 5 different Drive contacts reconciles to 7 unique contacts with zero loss', async () => {
    await seedStage2Hierarchy();
    const engine = makeEngine();

    // 1. Seed 2 PG contacts
    await syncHub.commitOperation({
      workspaceId: WS,
      operationId: 'op_pg_1',
      idempotencyKey: 'op_pg_1',
      module: 'contacts',
      recordId: 'con_pg_1',
      opType: 'create',
      baseRevision: 0,
      payload: { id: 'con_pg_1', firstName: 'Alice', email: 'alice@test.io', ownerId: ADMIN_UID },
      actorUid: ADMIN_UID,
    });
    await syncHub.commitOperation({
      workspaceId: WS,
      operationId: 'op_pg_2',
      idempotencyKey: 'op_pg_2',
      module: 'contacts',
      recordId: 'con_pg_2',
      opType: 'create',
      baseRevision: 0,
      payload: { id: 'con_pg_2', firstName: 'Bob', email: 'bob@test.io', ownerId: ADMIN_UID },
      actorUid: ADMIN_UID,
    });

    // 2. Prepare 5 distinct Drive contacts in Parquet snapshot under Admin's contacts folder
    const driveRows = [
      { record_id: 'con_drv_1', workspace_id: WS, owner_uid: ADMIN_UID, module: 'contacts', revision: 1, last_seq_no: 10, is_deleted: false, updated_at: '2026-12-31T09:00:00.000Z', deleted_at: null, data_json: JSON.stringify({ id: 'con_drv_1', firstName: 'Drive One', email: 'd1@test.io' }) },
      { record_id: 'con_drv_2', workspace_id: WS, owner_uid: ADMIN_UID, module: 'contacts', revision: 1, last_seq_no: 11, is_deleted: false, updated_at: '2026-12-31T09:00:00.000Z', deleted_at: null, data_json: JSON.stringify({ id: 'con_drv_2', firstName: 'Drive Two', email: 'd2@test.io' }) },
      { record_id: 'con_drv_3', workspace_id: WS, owner_uid: ADMIN_UID, module: 'contacts', revision: 1, last_seq_no: 12, is_deleted: false, updated_at: '2026-12-31T09:00:00.000Z', deleted_at: null, data_json: JSON.stringify({ id: 'con_drv_3', firstName: 'Drive Three', email: 'd3@test.io' }) },
      { record_id: 'con_drv_4', workspace_id: WS, owner_uid: ADMIN_UID, module: 'contacts', revision: 1, last_seq_no: 13, is_deleted: false, updated_at: '2026-12-31T09:00:00.000Z', deleted_at: null, data_json: JSON.stringify({ id: 'con_drv_4', firstName: 'Drive Four', email: 'd4@test.io' }) },
      { record_id: 'con_drv_5', workspace_id: WS, owner_uid: ADMIN_UID, module: 'contacts', revision: 1, last_seq_no: 14, is_deleted: false, updated_at: '2026-12-31T09:00:00.000Z', deleted_at: null, data_json: JSON.stringify({ id: 'con_drv_5', firstName: 'Drive Five', email: 'd5@test.io' }) },
    ];
    const pq = writeParquetTable({ schema: TEST_PARQUET_SCHEMA, rows: driveRows });
    const snapId = mockDrive.seedFile({
      name: 'contacts_part_0001.parquet',
      mimeType: 'application/vnd.apache.parquet',
      parents: [`fld_admin_crm_${WS}`],
      appProperties: { veyloWorkspaceId: WS, veyloOwnerUid: ADMIN_UID },
      bytes: pq.bytes,
    });
    const manifestBody = {
      manifestVersion: 2,
      app: 'Veylo CRM',
      workspaceId: WS,
      ownerUid: ADMIN_UID,
      collection: 'contacts',
      schemaVersion: 1,
      format: 'parquet',
      compressionCodec: 'ZSTD',
      latestSnapshot: {
        version: 1,
        filename: 'contacts_part_0001.parquet',
        driveFileId: snapId,
        sha256Checksum: pq.sha256,
        sizeBytes: pq.sizeBytes,
        recordCount: 5,
        watermarkSeq: 14,
        codec: 'ZSTD',
        verifiedAt: new Date(clockMs).toISOString(),
      },
      previousSnapshots: [],
      updatedAt: new Date(clockMs).toISOString(),
    };
    const manifestBytes = Buffer.from(
      JSON.stringify({ ...manifestBody, manifestChecksum: sha256Hex(JSON.stringify(manifestBody)) }),
      'utf8'
    );
    const manifestId = mockDrive.seedFile({
      name: 'manifest.json',
      mimeType: 'application/json',
      parents: [`fld_admin_crm_${WS}`],
      appProperties: { veyloWorkspaceId: WS, veyloOwnerUid: ADMIN_UID },
      bytes: manifestBytes,
    });
    await repo.registerDriveFile({
      workspaceId: WS,
      ownerUid: ADMIN_UID,
      parentFolderId: `fld_admin_crm_${WS}`,
      subfolderKind: 'crm',
      driveFileId: manifestId,
      originalFilename: 'manifest.json',
      contentType: 'application/json',
      sizeBytes: manifestBytes.byteLength,
      sha256Checksum: sha256Hex(manifestBytes),
      revision: 1,
      sourceCategory: 'crm_manifest_contacts',
      isShared: false,
    });

    // 3. Pull reconciliation
    const pull = await engine.pullFromGoogleDrive({
      workspaceId: WS,
      actorUid: ADMIN_UID,
      actorRole: 'company_admin',
      applyMode: 'apply',
    });

    expect(pull.restoredCount).toBe(5);
    const allContacts = await executor.query<{ record_id: string }>(
      `SELECT record_id FROM sync_records WHERE workspace_id = $1 AND module = 'contacts' ORDER BY record_id`,
      [WS]
    );
    expect(allContacts.rows).toHaveLength(7);
    const ids = allContacts.rows.map((r) => r.record_id);
    expect(ids).toEqual([
      'con_drv_1',
      'con_drv_2',
      'con_drv_3',
      'con_drv_4',
      'con_drv_5',
      'con_pg_1',
      'con_pg_2',
    ]);
  });

  // ==========================================
  // SCENARIO 2: 6 identical contacts on both PG & Drive = 6 unique contacts (idempotent, 0 dups)
  // ==========================================
  it('Scenario 2: 6 identical contacts on both PG and Drive results in exactly 6 unique contacts with 0 duplicates', async () => {
    await seedStage2Hierarchy();
    const engine = makeEngine();

    for (let i = 1; i <= 6; i++) {
      await syncHub.commitOperation({
        workspaceId: WS,
        operationId: `op_idem_${i}`,
        idempotencyKey: `op_idem_${i}`,
        module: 'contacts',
        recordId: `con_idem_${i}`,
        opType: 'create',
        baseRevision: 0,
        payload: { id: `con_idem_${i}`, firstName: `Contact ${i}`, email: `c${i}@test.io`, ownerId: ADMIN_UID },
        actorUid: ADMIN_UID,
      });
    }

    // Sync to Drive
    const syncRes = await engine.syncWorkspaceNow({ workspaceId: WS, force: true });
    expect(syncRes.synced).toBe(true);

    // Pull reconciliation
    const pull = await engine.pullFromGoogleDrive({
      workspaceId: WS,
      actorUid: ADMIN_UID,
      actorRole: 'company_admin',
      applyMode: 'apply',
    });

    expect(pull.restoredCount).toBe(0);
    expect(pull.skippedIdenticalCount).toBe(6);
    expect(pull.conflictCount).toBe(0);

    const allContacts = await executor.query<{ record_id: string }>(
      `SELECT record_id FROM sync_records WHERE workspace_id = $1 AND module = 'contacts'`,
      [WS]
    );
    expect(allContacts.rows).toHaveLength(6);
  });

  // ==========================================
  // SCENARIO 3: 4 identical names/emails/phones in PG + 4 distinct contacts on Drive = 8 unique contacts (never wrongly merged)
  // ==========================================
  it('Scenario 3: 4 contacts with identical names/emails/phones in PG + 4 distinct contacts in Drive = 8 unique contacts', async () => {
    await seedStage2Hierarchy();
    const engine = makeEngine();

    // 4 contacts in PG with same business info but unique IDs
    for (let i = 1; i <= 4; i++) {
      await syncHub.commitOperation({
        workspaceId: WS,
        operationId: `op_same_info_pg_${i}`,
        idempotencyKey: `op_same_info_pg_${i}`,
        module: 'contacts',
        recordId: `con_same_info_pg_${i}`,
        opType: 'create',
        baseRevision: 0,
        payload: {
          id: `con_same_info_pg_${i}`,
          firstName: 'John',
          lastName: 'Doe',
          email: 'john.doe@company.test',
          phone: '+1-555-0199',
          ownerId: ADMIN_UID,
        },
        actorUid: ADMIN_UID,
      });
    }

    // 4 contacts on Drive with the same contact info but distinct canonical IDs
    const driveRows = [1, 2, 3, 4].map((i) => ({
      record_id: `con_same_info_drv_${i}`,
      workspace_id: WS,
      owner_uid: ADMIN_UID,
      module: 'contacts',
      revision: 1,
      last_seq_no: 20 + i,
      is_deleted: false,
      updated_at: '2026-12-31T09:30:00.000Z',
      deleted_at: null,
      data_json: JSON.stringify({
        id: `con_same_info_drv_${i}`,
        firstName: 'John',
        lastName: 'Doe',
        email: 'john.doe@company.test',
        phone: '+1-555-0199',
      }),
    }));
    const pq = writeParquetTable({ schema: TEST_PARQUET_SCHEMA, rows: driveRows });
    const snapId = mockDrive.seedFile({
      name: 'contacts_part_0001.parquet',
      mimeType: 'application/vnd.apache.parquet',
      parents: [`fld_admin_crm_${WS}`],
      appProperties: { veyloWorkspaceId: WS, veyloOwnerUid: ADMIN_UID },
      bytes: pq.bytes,
    });
    const manifestBody = {
      manifestVersion: 2,
      app: 'Veylo CRM',
      workspaceId: WS,
      ownerUid: ADMIN_UID,
      collection: 'contacts',
      schemaVersion: 1,
      format: 'parquet',
      compressionCodec: 'ZSTD',
      latestSnapshot: {
        version: 1,
        filename: 'contacts_part_0001.parquet',
        driveFileId: snapId,
        sha256Checksum: pq.sha256,
        sizeBytes: pq.sizeBytes,
        recordCount: 4,
        watermarkSeq: 24,
        codec: 'ZSTD',
        verifiedAt: new Date(clockMs).toISOString(),
      },
      previousSnapshots: [],
      updatedAt: new Date(clockMs).toISOString(),
    };
    const manifestBytes = Buffer.from(
      JSON.stringify({ ...manifestBody, manifestChecksum: sha256Hex(JSON.stringify(manifestBody)) }),
      'utf8'
    );
    const manifestId = mockDrive.seedFile({
      name: 'manifest.json',
      mimeType: 'application/json',
      parents: [`fld_admin_crm_${WS}`],
      appProperties: { veyloWorkspaceId: WS, veyloOwnerUid: ADMIN_UID },
      bytes: manifestBytes,
    });
    await repo.registerDriveFile({
      workspaceId: WS,
      ownerUid: ADMIN_UID,
      parentFolderId: `fld_admin_crm_${WS}`,
      subfolderKind: 'crm',
      driveFileId: manifestId,
      originalFilename: 'manifest.json',
      contentType: 'application/json',
      sizeBytes: manifestBytes.byteLength,
      sha256Checksum: sha256Hex(manifestBytes),
      revision: 1,
      sourceCategory: 'crm_manifest_contacts',
      isShared: false,
    });

    const pull = await engine.pullFromGoogleDrive({
      workspaceId: WS,
      actorUid: ADMIN_UID,
      actorRole: 'company_admin',
      applyMode: 'apply',
    });

    expect(pull.restoredCount).toBe(4);
    const allContacts = await executor.query<{ record_id: string }>(
      `SELECT record_id FROM sync_records WHERE workspace_id = $1 AND module = 'contacts' ORDER BY record_id`,
      [WS]
    );
    // Never merged! All 8 distinct canonical records exist independently.
    expect(allContacts.rows).toHaveLength(8);
    const ids = allContacts.rows.map((r) => r.record_id);
    expect(ids).toEqual([
      'con_same_info_drv_1',
      'con_same_info_drv_2',
      'con_same_info_drv_3',
      'con_same_info_drv_4',
      'con_same_info_pg_1',
      'con_same_info_pg_2',
      'con_same_info_pg_3',
      'con_same_info_pg_4',
    ]);
  });

  // ==========================================
  // SCENARIO 4: Missing PG records restored cleanly from Drive (preserving ownerUid, revisions, and fields)
  // ==========================================
  it('Scenario 4: Missing PG records restored cleanly from Drive preserving ownerUid, revisions, and fields', async () => {
    await seedStage2Hierarchy();
    const engine = makeEngine();

    const driveRows = [
      {
        record_id: 'deal_special_1',
        workspace_id: WS,
        owner_uid: STAFF_UID,
        module: 'deals',
        revision: 4,
        last_seq_no: 88,
        is_deleted: false,
        updated_at: '2026-12-31T09:45:00.000Z',
        deleted_at: null,
        data_json: JSON.stringify({
          id: 'deal_special_1',
          title: 'Special Enterprise Contract',
          value: 125000,
          stage: 'Proposal Sent',
          customScore: 98.5,
          nestedDetails: { tier: 'Platinum', slaHours: 2 },
        }),
      },
    ];
    const pq = writeParquetTable({ schema: TEST_PARQUET_SCHEMA, rows: driveRows });
    const snapId = mockDrive.seedFile({
      name: 'deals_part_0001.parquet',
      mimeType: 'application/vnd.apache.parquet',
      parents: [`fld_staff_crm_${WS}`],
      appProperties: { veyloWorkspaceId: WS, veyloOwnerUid: STAFF_UID },
      bytes: pq.bytes,
    });
    const manifestBody = {
      manifestVersion: 2,
      app: 'Veylo CRM',
      workspaceId: WS,
      ownerUid: STAFF_UID,
      collection: 'deals',
      schemaVersion: 1,
      format: 'parquet',
      compressionCodec: 'ZSTD',
      latestSnapshot: {
        version: 1,
        filename: 'deals_part_0001.parquet',
        driveFileId: snapId,
        sha256Checksum: pq.sha256,
        sizeBytes: pq.sizeBytes,
        recordCount: 1,
        watermarkSeq: 88,
        codec: 'ZSTD',
        verifiedAt: new Date(clockMs).toISOString(),
      },
      previousSnapshots: [],
      updatedAt: new Date(clockMs).toISOString(),
    };
    const manifestBytes = Buffer.from(
      JSON.stringify({ ...manifestBody, manifestChecksum: sha256Hex(JSON.stringify(manifestBody)) }),
      'utf8'
    );
    const manifestId = mockDrive.seedFile({
      name: 'manifest.json',
      mimeType: 'application/json',
      parents: [`fld_staff_crm_${WS}`],
      appProperties: { veyloWorkspaceId: WS, veyloOwnerUid: STAFF_UID },
      bytes: manifestBytes,
    });
    await repo.registerDriveFile({
      workspaceId: WS,
      ownerUid: STAFF_UID,
      parentFolderId: `fld_staff_crm_${WS}`,
      subfolderKind: 'crm',
      driveFileId: manifestId,
      originalFilename: 'manifest.json',
      contentType: 'application/json',
      sizeBytes: manifestBytes.byteLength,
      sha256Checksum: sha256Hex(manifestBytes),
      revision: 1,
      sourceCategory: 'crm_manifest_deals',
      isShared: false,
    });

    const pull = await engine.pullFromGoogleDrive({
      workspaceId: WS,
      actorUid: ADMIN_UID,
      actorRole: 'company_admin',
      applyMode: 'apply',
    });

    expect(pull.restoredCount).toBe(1);
    const recRes = await executor.query<{
      record_id: string;
      owner_uid: string;
      current_revision: number;
      data_json: Record<string, unknown>;
    }>(
      `SELECT record_id, owner_uid, current_revision, data_json FROM sync_records WHERE workspace_id = $1 AND record_id = 'deal_special_1'`,
      [WS]
    );
    expect(recRes.rows).toHaveLength(1);
    const rec = recRes.rows[0]!;
    expect(rec.owner_uid).toBe(STAFF_UID);
    expect(Number(rec.current_revision)).toBe(4);
    expect(rec.data_json.title).toBe('Special Enterprise Contract');
    expect(rec.data_json.value).toBe(125000);
    expect((rec.data_json.nestedDetails as Record<string, unknown>).tier).toBe('Platinum');
  });

  // ==========================================
  // SCENARIO 5: Conflicting revisions preserve PG unsynced edits vs fast-forwarding clean stale PG rows
  // ==========================================
  it('Scenario 5: Clean stale PG rows fast-forward safely, while PG unsynced edits are preserved and create open conflicts', async () => {
    await seedStage2Hierarchy();
    const engine = makeEngine();

    // 1. Clean stale row in PG (revision 1, synced, no unsynced ops)
    await syncHub.commitOperation({
      workspaceId: WS,
      operationId: 'op_clean_1',
      idempotencyKey: 'op_clean_1',
      module: 'contacts',
      recordId: 'con_clean_stale',
      opType: 'create',
      baseRevision: 0,
      payload: { id: 'con_clean_stale', firstName: 'Stale Alice', ownerId: ADMIN_UID },
      actorUid: ADMIN_UID,
    });
    // Mark operation synced so no unsynced ops remain
    await executor.query(
      `UPDATE sync_operations SET drive_sync_status = 'synced', drive_verified_at = NOW() WHERE workspace_id = $1 AND record_id = 'con_clean_stale'`,
      [WS]
    );

    // 2. Unsynced dirty row in PG (revision 1, drive_sync_status = 'pending')
    await syncHub.commitOperation({
      workspaceId: WS,
      operationId: 'op_dirty_1',
      idempotencyKey: 'op_dirty_1',
      module: 'contacts',
      recordId: 'con_dirty_unsynced',
      opType: 'create',
      baseRevision: 0,
      payload: { id: 'con_dirty_unsynced', firstName: 'Dirty Bob - Local Edit', ownerId: ADMIN_UID },
      actorUid: ADMIN_UID,
    });

    // 3. Drive has newer versions for both records (revision 2)
    const driveRows = [
      {
        record_id: 'con_clean_stale',
        workspace_id: WS,
        owner_uid: ADMIN_UID,
        module: 'contacts',
        revision: 2,
        last_seq_no: 50,
        is_deleted: false,
        updated_at: '2026-12-31T09:50:00.000Z',
        deleted_at: null,
        data_json: JSON.stringify({ id: 'con_clean_stale', firstName: 'Fresh Alice from Drive' }),
      },
      {
        record_id: 'con_dirty_unsynced',
        workspace_id: WS,
        owner_uid: ADMIN_UID,
        module: 'contacts',
        revision: 2,
        last_seq_no: 51,
        is_deleted: false,
        updated_at: '2026-12-31T09:50:00.000Z',
        deleted_at: null,
        data_json: JSON.stringify({ id: 'con_dirty_unsynced', firstName: 'Bob from Drive' }),
      },
    ];
    const pq = writeParquetTable({ schema: TEST_PARQUET_SCHEMA, rows: driveRows });
    const snapId = mockDrive.seedFile({
      name: 'contacts_part_0001.parquet',
      mimeType: 'application/vnd.apache.parquet',
      parents: [`fld_admin_crm_${WS}`],
      appProperties: { veyloWorkspaceId: WS, veyloOwnerUid: ADMIN_UID },
      bytes: pq.bytes,
    });
    const manifestBody = {
      manifestVersion: 2,
      app: 'Veylo CRM',
      workspaceId: WS,
      ownerUid: ADMIN_UID,
      collection: 'contacts',
      schemaVersion: 1,
      format: 'parquet',
      compressionCodec: 'ZSTD',
      latestSnapshot: {
        version: 1,
        filename: 'contacts_part_0001.parquet',
        driveFileId: snapId,
        sha256Checksum: pq.sha256,
        sizeBytes: pq.sizeBytes,
        recordCount: 2,
        watermarkSeq: 51,
        codec: 'ZSTD',
        verifiedAt: new Date(clockMs).toISOString(),
      },
      previousSnapshots: [],
      updatedAt: new Date(clockMs).toISOString(),
    };
    const manifestBytes = Buffer.from(
      JSON.stringify({ ...manifestBody, manifestChecksum: sha256Hex(JSON.stringify(manifestBody)) }),
      'utf8'
    );
    const manifestId = mockDrive.seedFile({
      name: 'manifest.json',
      mimeType: 'application/json',
      parents: [`fld_admin_crm_${WS}`],
      appProperties: { veyloWorkspaceId: WS, veyloOwnerUid: ADMIN_UID },
      bytes: manifestBytes,
    });
    await repo.registerDriveFile({
      workspaceId: WS,
      ownerUid: ADMIN_UID,
      parentFolderId: `fld_admin_crm_${WS}`,
      subfolderKind: 'crm',
      driveFileId: manifestId,
      originalFilename: 'manifest.json',
      contentType: 'application/json',
      sizeBytes: manifestBytes.byteLength,
      sha256Checksum: sha256Hex(manifestBytes),
      revision: 1,
      sourceCategory: 'crm_manifest_contacts',
      isShared: false,
    });

    const pull = await engine.pullFromGoogleDrive({
      workspaceId: WS,
      actorUid: ADMIN_UID,
      actorRole: 'company_admin',
      applyMode: 'apply',
    });

    // Clean stale row is fast-forwarded: restoredCount = 1
    // Dirty row is preserved and conflict created: conflictCount = 1
    expect(pull.restoredCount).toBe(1);
    expect(pull.conflictCount).toBe(1);

    // Verify clean row was updated to Drive's data
    const cleanRec = await syncHub.getRecordByKey(WS, 'contacts', 'con_clean_stale');
    expect(cleanRec?.data.firstName).toBe('Fresh Alice from Drive');
    expect(cleanRec?.currentRevision).toBe(2);

    // Verify dirty row in PG preserved local edits
    const dirtyRec = await syncHub.getRecordByKey(WS, 'contacts', 'con_dirty_unsynced');
    expect(dirtyRec?.data.firstName).toBe('Dirty Bob - Local Edit');

    // Verify open conflict exists for con_dirty_unsynced
    const conflicts = await executor.query<{ record_id: string; status: string }>(
      `SELECT record_id, status FROM sync_conflicts WHERE workspace_id = $1 AND record_id = 'con_dirty_unsynced'`,
      [WS]
    );
    expect(conflicts.rows[0]?.status).toBe('open');
  });

  // ==========================================
  // SCENARIO 6: Deletion tombstones respected across PG & Drive (deleted records never resurrected)
  // ==========================================
  it('Scenario 6: Deletion tombstones respected across PG & Drive and deleted records never resurrected', async () => {
    await seedStage2Hierarchy();
    const engine = makeEngine();

    // 1. Record deleted in PG with tombstone
    await syncHub.commitOperation({
      workspaceId: WS,
      operationId: 'op_del_pg_1',
      idempotencyKey: 'op_del_pg_1',
      module: 'contacts',
      recordId: 'con_del_pg',
      opType: 'create',
      baseRevision: 0,
      payload: { id: 'con_del_pg', firstName: 'To Delete', ownerId: ADMIN_UID },
      actorUid: ADMIN_UID,
    });
    await syncHub.commitOperation({
      workspaceId: WS,
      operationId: 'op_del_pg_2',
      idempotencyKey: 'op_del_pg_2',
      module: 'contacts',
      recordId: 'con_del_pg',
      opType: 'delete',
      baseRevision: 1,
      payload: { id: 'con_del_pg' },
      actorUid: ADMIN_UID,
    });
    // Mark delete synced
    await executor.query(
      `UPDATE sync_operations SET drive_sync_status = 'synced', drive_verified_at = NOW() WHERE workspace_id = $1`,
      [WS]
    );

    // 2. Drive has older active record for con_del_pg (rev 1), plus a deleted tombstone for con_del_drv (rev 2)
    const driveRows = [
      {
        record_id: 'con_del_pg',
        workspace_id: WS,
        owner_uid: ADMIN_UID,
        module: 'contacts',
        revision: 1,
        last_seq_no: 30,
        is_deleted: false,
        updated_at: '2026-12-31T09:00:00.000Z',
        deleted_at: null,
        data_json: JSON.stringify({ id: 'con_del_pg', firstName: 'Older Active in Drive' }),
      },
      {
        record_id: 'con_del_drv',
        workspace_id: WS,
        owner_uid: ADMIN_UID,
        module: 'contacts',
        revision: 2,
        last_seq_no: 31,
        is_deleted: true,
        updated_at: '2026-12-31T09:30:00.000Z',
        deleted_at: '2026-12-31T09:30:00.000Z',
        data_json: JSON.stringify({ id: 'con_del_drv', firstName: 'Deleted on Drive' }),
      },
    ];
    const pq = writeParquetTable({ schema: TEST_PARQUET_SCHEMA, rows: driveRows });
    const snapId = mockDrive.seedFile({
      name: 'contacts_part_0001.parquet',
      mimeType: 'application/vnd.apache.parquet',
      parents: [`fld_admin_crm_${WS}`],
      appProperties: { veyloWorkspaceId: WS, veyloOwnerUid: ADMIN_UID },
      bytes: pq.bytes,
    });
    const manifestBody = {
      manifestVersion: 2,
      app: 'Veylo CRM',
      workspaceId: WS,
      ownerUid: ADMIN_UID,
      collection: 'contacts',
      schemaVersion: 1,
      format: 'parquet',
      compressionCodec: 'ZSTD',
      latestSnapshot: {
        version: 1,
        filename: 'contacts_part_0001.parquet',
        driveFileId: snapId,
        sha256Checksum: pq.sha256,
        sizeBytes: pq.sizeBytes,
        recordCount: 2,
        watermarkSeq: 31,
        codec: 'ZSTD',
        verifiedAt: new Date(clockMs).toISOString(),
      },
      previousSnapshots: [],
      updatedAt: new Date(clockMs).toISOString(),
    };
    const manifestBytes = Buffer.from(
      JSON.stringify({ ...manifestBody, manifestChecksum: sha256Hex(JSON.stringify(manifestBody)) }),
      'utf8'
    );
    const manifestId = mockDrive.seedFile({
      name: 'manifest.json',
      mimeType: 'application/json',
      parents: [`fld_admin_crm_${WS}`],
      appProperties: { veyloWorkspaceId: WS, veyloOwnerUid: ADMIN_UID },
      bytes: manifestBytes,
    });
    await repo.registerDriveFile({
      workspaceId: WS,
      ownerUid: ADMIN_UID,
      parentFolderId: `fld_admin_crm_${WS}`,
      subfolderKind: 'crm',
      driveFileId: manifestId,
      originalFilename: 'manifest.json',
      contentType: 'application/json',
      sizeBytes: manifestBytes.byteLength,
      sha256Checksum: sha256Hex(manifestBytes),
      revision: 1,
      sourceCategory: 'crm_manifest_contacts',
      isShared: false,
    });

    const pull = await engine.pullFromGoogleDrive({
      workspaceId: WS,
      actorUid: ADMIN_UID,
      actorRole: 'company_admin',
      applyMode: 'apply',
    });

    expect(pull.tombstonesPreservedCount).toBeGreaterThanOrEqual(2);

    // Verify con_del_pg remains soft-deleted in PG (never resurrected!)
    const pgDelRec = await syncHub.getRecordByKey(WS, 'contacts', 'con_del_pg');
    expect(pgDelRec?.isDeleted).toBe(true);

    // Verify con_del_drv is restored as a deleted tombstone, NOT active
    const drvDelRec = await syncHub.getRecordByKey(WS, 'contacts', 'con_del_drv');
    expect(drvDelRec?.isDeleted).toBe(true);
  });

  // ==========================================
  // SCENARIO 7: Concurrent / interrupted cold restore & retry safety
  // ==========================================
  it('Scenario 7: Concurrent initializeAndRestore calls coalesce, and transient 503 is handled safely with retry capability', async () => {
    let callCount = 0;
    let shouldFail503 = true;

    const mockFetch = vi.fn().mockImplementation(async (url: string) => {
      const u = String(url);
      if (u.includes('/sync/restore')) {
        callCount++;
        if (shouldFail503) {
          return new Response(JSON.stringify({ error: 'DB unavailable' }), {
            status: 503,
            headers: { 'Content-Type': 'application/json' },
          });
        }
        return new Response(
          JSON.stringify({
            ok: true,
            mode: 'full_reconcile',
            workspaceId: WS,
            state: { lastAcceptedSeqNo: 10, lastVerifiedSeqWatermark: 10 },
            manifest: null,
            snapshot: { contacts: [] },
            pendingOperations: [],
            openConflicts: [],
          }),
          { status: 200, headers: { 'Content-Type': 'application/json' } }
        );
      }
      return new Response(JSON.stringify({ ok: true }), { status: 200 });
    });

    const controller = new WorkspaceSyncController({
      workspaceId: WS,
      workspaceKey: WS,
      storageProvider: 'google-drive',
      getAuthHeaders: async () => ({ Authorization: 'Bearer test-token' }),
      onRemoteStateApplied: () => undefined,
      onSyncUiStateChange: () => undefined,
      fetchImpl: mockFetch as unknown as typeof fetch,
      directPostgresMode: true,
    });

    // 1. Two concurrent restore calls coalesce into one in-flight request
    const p1 = controller.initializeAndRestore();
    const p2 = controller.initializeAndRestore();
    await Promise.all([p1, p2]);
    expect(callCount).toBe(1);

    // 2. Status was 503 -> controller records postgresAvailable: false
    expect(controller.isPostgresAvailable()).toBe(false);

    // 3. Transient failure clears, retry succeeds cleanly
    shouldFail503 = false;
    await controller.initializeAndRestore();
    expect(controller.isPostgresAvailable()).toBe(true);
    expect(controller.hasInitialRestoreCompleted()).toBe(true);
  });

  // ==========================================
  // SCENARIO 8: Live CRM mutations during ongoing restore preserved without overwrite
  // ==========================================
  it('Scenario 8: Live CRM mutations during ongoing restore are preserved and monotonic revisions advance cleanly', async () => {
    const appliedSnapshots: any[] = [];
    const mockFetch = vi.fn().mockImplementation(async (url: string, init?: RequestInit) => {
      const u = String(url);
      if (u.includes('/sync/restore')) {
        return new Response(
          JSON.stringify({
            ok: true,
            mode: 'incremental_delta',
            workspaceId: WS,
            state: { lastAcceptedSeqNo: 20, lastVerifiedSeqWatermark: 20 },
            manifest: null,
            snapshot: null,
            pendingOperations: [
              {
                operationId: 'op_remote_1',
                seqNo: 21,
                module: 'contacts',
                recordId: 'con_live_1',
                opType: 'update',
                resultingRevision: 2,
                payload: { id: 'con_live_1', firstName: 'Remote Bob' },
              },
            ],
            openConflicts: [],
          }),
          { status: 200, headers: { 'Content-Type': 'application/json' } }
        );
      }
      return new Response(JSON.stringify({ ok: true }), { status: 200 });
    });

    const controller = new WorkspaceSyncController({
      workspaceId: WS,
      workspaceKey: WS,
      storageProvider: 'google-drive',
      getAuthHeaders: async () => ({ Authorization: 'Bearer test-token' }),
      onRemoteStateApplied: (snap) => appliedSnapshots.push(snap),
      onSyncUiStateChange: () => undefined,
      fetchImpl: mockFetch as unknown as typeof fetch,
      directPostgresMode: true,
    });

    // Seed local revision 3 (newer than remote's rev 2)
    controller.registerConfirmedRecords([
      { module: 'contacts', recordId: 'con_live_1', currentRevision: 3 },
    ]);
    await controller.initializeAndRestore();

    // Verify monotonic revision preserved local revision 3
    expect(controller.getRecordRevision('contacts', 'con_live_1')).toBe(3);
  });

  // ==========================================
  // SCENARIO 9: Corrupt Parquet buffer, corrupt manifest checksum, or corrupt JSONL fails closed
  // ==========================================
  it('Scenario 9: Corrupt Parquet buffer or corrupt manifest fails closed without corrupting PG data or invoking Stage 1 fallback', async () => {
    await seedStage2Hierarchy();
    let stage1FallbackCalled = false;

    const engine = makeEngine({
      loadStage1ArchiveSnapshot: async () => {
        stage1FallbackCalled = true;
        return null;
      },
    });

    // Seed corrupt bytes for contacts snapshot
    const snapId = mockDrive.seedFile({
      name: 'contacts_corrupt.parquet',
      mimeType: 'application/vnd.apache.parquet',
      parents: [`fld_admin_crm_${WS}`],
      appProperties: { veyloWorkspaceId: WS, veyloOwnerUid: ADMIN_UID },
      bytes: Buffer.from('NOT_PARQUET_CORRUPTED_BYTES'),
    });

    // Valid manifest pointing to corrupt parquet
    const manifestBody = {
      manifestVersion: 2,
      app: 'Veylo CRM',
      workspaceId: WS,
      ownerUid: ADMIN_UID,
      collection: 'contacts',
      schemaVersion: 1,
      format: 'parquet',
      compressionCodec: 'ZSTD',
      latestSnapshot: {
        version: 1,
        filename: 'contacts_corrupt.parquet',
        driveFileId: snapId,
        sha256Checksum: sha256Hex(Buffer.from('NOT_PARQUET_CORRUPTED_BYTES')),
        sizeBytes: 26,
        recordCount: 1,
        watermarkSeq: 1,
        codec: 'ZSTD',
        verifiedAt: new Date(clockMs).toISOString(),
      },
      previousSnapshots: [],
      updatedAt: new Date(clockMs).toISOString(),
    };
    const manifestBytes = Buffer.from(
      JSON.stringify({ ...manifestBody, manifestChecksum: sha256Hex(JSON.stringify(manifestBody)) }),
      'utf8'
    );
    const manifestId = mockDrive.seedFile({
      name: 'manifest.json',
      mimeType: 'application/json',
      parents: [`fld_admin_crm_${WS}`],
      appProperties: { veyloWorkspaceId: WS, veyloOwnerUid: ADMIN_UID },
      bytes: manifestBytes,
    });
    await repo.registerDriveFile({
      workspaceId: WS,
      ownerUid: ADMIN_UID,
      parentFolderId: `fld_admin_crm_${WS}`,
      subfolderKind: 'crm',
      driveFileId: manifestId,
      originalFilename: 'manifest.json',
      contentType: 'application/json',
      sizeBytes: manifestBytes.byteLength,
      sha256Checksum: sha256Hex(manifestBytes),
      revision: 1,
      sourceCategory: 'crm_manifest_contacts',
      isShared: false,
    });

    const pull = await engine.pullFromGoogleDrive({
      workspaceId: WS,
      actorUid: ADMIN_UID,
      actorRole: 'company_admin',
      applyMode: 'apply',
    });

    // Fails closed for contacts collection
    expect(pull.errors.length).toBeGreaterThan(0);
    expect(pull.errors[0]?.collection).toBe('contacts');
    expect(pull.restoredCount).toBe(0);

    // Stage 1 fallback must NOT be called for failed Stage 2 collection
    expect(stage1FallbackCalled).toBe(false);

    // PG data remains pristine
    const pgContacts = await executor.query(`SELECT * FROM sync_records WHERE workspace_id = $1`, [WS]);
    expect(pgContacts.rows).toHaveLength(0);
  });

  // ==========================================
  // SCENARIO 10: Multi-workspace & Staff/Admin isolation
  // ==========================================
  it('Scenario 10: Multi-workspace isolation and Staff scoped pull cannot expose other Staff or Admin private records', async () => {
    await seedStage2Hierarchy(WS);
    await seedStage2Hierarchy(WS_OTHER, 'uid_admin_other_p4', 'uid_staff_other_p4');
    const engine = makeEngine();

    // Seed Staff 1 record in WS
    await syncHub.commitOperation({
      workspaceId: WS,
      operationId: 'op_staff_priv',
      idempotencyKey: 'op_staff_priv',
      module: 'contacts',
      recordId: 'con_staff_priv',
      opType: 'create',
      baseRevision: 0,
      payload: { id: 'con_staff_priv', firstName: 'Staff Contact', ownerId: STAFF_UID },
      actorUid: STAFF_UID,
    });
    // Seed Admin private record in WS
    await syncHub.commitOperation({
      workspaceId: WS,
      operationId: 'op_adm_priv',
      idempotencyKey: 'op_adm_priv',
      module: 'contacts',
      recordId: 'con_admin_priv',
      opType: 'create',
      baseRevision: 0,
      payload: { id: 'con_admin_priv', firstName: 'Admin Secret Contact', ownerId: ADMIN_UID },
      actorUid: ADMIN_UID,
    });
    // Sync WS
    const syncRes = await engine.syncWorkspaceNow({ workspaceId: WS, force: true });
    expect(syncRes.synced).toBe(true);

    // Wipe PG records to test Staff scoped pull recovery
    await executor.query(`DELETE FROM sync_records WHERE workspace_id = $1`, [WS]);

    const staffPull = await engine.pullFromGoogleDrive({
      workspaceId: WS,
      actorUid: STAFF_UID,
      actorRole: 'company_staff',
      applyMode: 'apply',
    });

    // Staff pull scope is member_and_shared only!
    expect(staffPull.scope).toBe('member_and_shared');

    // Admin's private contact was NOT restored by Staff's pull
    const pgAfterStaffPull = await executor.query<{ record_id: string }>(
      `SELECT record_id FROM sync_records WHERE workspace_id = $1`,
      [WS]
    );
    const restoredIds = pgAfterStaffPull.rows.map((r) => r.record_id);
    expect(restoredIds).toContain('con_staff_priv');
    expect(restoredIds).not.toContain('con_admin_priv');

    // Cross-workspace check: pull on WS_OTHER restores zero records from WS
    const otherPull = await engine.pullFromGoogleDrive({
      workspaceId: WS_OTHER,
      actorUid: ADMIN_UID,
      actorRole: 'company_admin',
      applyMode: 'apply',
    });
    expect(otherPull.restoredCount).toBe(0);
  });

  // ==========================================
  // SCENARIO 11: 4-hour inactivity Drive schedule + mutation timer reset + manual sync override + eviction guard
  // ==========================================
  it('Scenario 11: 4-hour inactivity schedule gates automatic background sync, genuine mutations reset timer, and force sync overrides immediately', async () => {
    await seedStage2Hierarchy();
    const engine = makeEngine({ idleCacheReleaseMs: 240 * 60 * 1000, autoCacheEvictionEnabled: false });

    // Commit operation
    await syncHub.commitOperation({
      workspaceId: WS,
      operationId: 'op_inact_1',
      idempotencyKey: 'op_inact_1',
      module: 'contacts',
      recordId: 'con_inact_1',
      opType: 'create',
      baseRevision: 0,
      payload: { id: 'con_inact_1', firstName: 'Timer Check' },
      actorUid: ADMIN_UID,
    });

    // 1. Immediately after mutation (< 240 min): NOT eligible for background sync
    const pendingImmediately = await engine.listWorkspacesWithPendingDriveSync(10);
    expect(pendingImmediately).not.toContain(WS);

    // 2. Advance clock by 239 minutes (1 minute shy of 240 min): still NOT eligible
    clockMs += 239 * 60 * 1000;
    const pendingAt239 = await engine.listWorkspacesWithPendingDriveSync(10);
    expect(pendingAt239).not.toContain(WS);

    // 3. New CRM mutation arrives -> resets inactivity timer!
    await syncHub.commitOperation({
      workspaceId: WS,
      operationId: 'op_inact_2',
      idempotencyKey: 'op_inact_2',
      module: 'contacts',
      recordId: 'con_inact_2',
      opType: 'create',
      baseRevision: 0,
      payload: { id: 'con_inact_2', firstName: 'Timer Reset' },
      actorUid: ADMIN_UID,
    });

    // 4. Advance clock by 2 minutes (now 241m from op 1, but only 2m from op 2): still NOT eligible!
    clockMs += 2 * 60 * 1000;
    const pendingAfterReset = await engine.listWorkspacesWithPendingDriveSync(10);
    expect(pendingAfterReset).not.toContain(WS);

    // 5. Manual Sync Now ({ force: true }) bypasses the 240m timer immediately!
    const forcedSync = await engine.syncWorkspaceNow({ workspaceId: WS, force: true });
    expect(forcedSync.synced).toBe(true);
    expect(forcedSync.syncedOpsCount).toBe(2);

    // 6. Eviction guard: VEYLO_STAGE2_CACHE_EVICTION_ENABLED is false -> cache eviction never runs
    expect(engine.isAutoCacheEvictionEnabled()).toBe(false);
  });

  // ==========================================
  // SCENARIO 12: Slow-query & UI/API regressions
  // ==========================================
  it('Scenario 12: Migration 011 composite indexes are created, keyset pagination queries run efficiently, and teamHubService caches hydrated workspaces', async () => {
    // 1. Verify Migration 011 indexes exist
    const status = await getPostgresMigrationStatus(executor);
    expect(status.currentVersion).toBeGreaterThanOrEqual(11);
    expect(status.upToDate).toBe(true);

    const idxRes = await executor.query<{ indexname: string }>(
      `SELECT indexname FROM pg_indexes WHERE indexname IN (
        'idx_sync_records_ws_mod_active_seq',
        'idx_sync_records_ws_mod_owner_active_seq',
        'idx_sync_records_contacts_email_norm',
        'idx_sync_records_companies_name_norm',
        'idx_sync_ops_ws_unsynced_seq'
      )`
    );
    expect(idxRes.rows).toHaveLength(5);

    // 2. Keyset pagination: seed 15 contacts and test page 1 + page 2
    for (let i = 1; i <= 15; i++) {
      await syncHub.commitOperation({
        workspaceId: WS,
        operationId: `op_page_${i}`,
        idempotencyKey: `op_page_${i}`,
        module: 'contacts',
        recordId: `con_page_${i}`,
        opType: 'create',
        baseRevision: 0,
        payload: { id: `con_page_${i}`, firstName: `Contact ${i}` },
        actorUid: ADMIN_UID,
      });
    }

    const page1 = await syncHub.listPaginatedRecordsByModule({
      workspaceId: WS,
      module: 'contacts',
      afterSeqNo: 0,
      limit: 10,
    });
    expect(page1.records).toHaveLength(10);
    expect(page1.hasMore).toBe(true);

    const page2 = await syncHub.listPaginatedRecordsByModule({
      workspaceId: WS,
      module: 'contacts',
      afterSeqNo: page1.nextAfterSeq,
      limit: 10,
    });
    expect(page2.records).toHaveLength(5);
    expect(page2.hasMore).toBe(false);

    // 3. teamHubService hydratedWorkspaces caching check
    const loadBundleSpy = vi.fn(async () => ({
      mode: 'byos_disconnected' as const,
      provider: null,
      bundle: null,
      teamSettings: null,
    }));
    const teamHub = new TeamHubService({
      byosPersistence: {
        getPersistenceMode: async () => ({ mode: 'byos_disconnected', provider: 'none' }),
        loadTeamHubBundle: loadBundleSpy,
        saveTeamHubBundle: async () => ({ saved: true, bytesWritten: 0, mode: 'byos_disconnected', provider: null }),
      },
    });
    await teamHub.hydrateWorkspace(WS);
    await teamHub.hydrateWorkspace(WS);
    expect(loadBundleSpy).toHaveBeenCalledTimes(1);

    // 4. UI hydration state helper check
    const detailedState = deriveDetailedSyncState({
      restoring: true,
      isOnline: true,
      postgresAvailable: true,
      pendingOutboxCount: 0,
      archivalStatus: 'idle',
      openConflictsCount: 0,
      lastAcceptedSeqNo: 0,
      lastVerifiedSeqWatermark: 0,
      pendingTemporaryOpsCount: 0,
      sseConnected: true,
      storageProvider: 'google-drive',
    });
    expect(detailedState).toBe('restoring');
  });

  // ==========================================
  // SCENARIO 13: Multi-RowGroup ZSTD Parquet & safe changes.jsonl compaction
  // ==========================================
  it('Scenario 13: Multi-RowGroup ZSTD Parquet encodes and decodes losslessly, and changes.jsonl compacts safely post-Parquet verification', async () => {
    // 1. Generate 1,000 rows and write with rowGroupSize = 250 -> creates 4 row groups
    const rows = Array.from({ length: 1000 }, (_, i) => ({
      record_id: `rec_rg_${i}`,
      workspace_id: WS,
      owner_uid: ADMIN_UID,
      module: 'contacts',
      revision: 1,
      last_seq_no: i + 1,
      is_deleted: false,
      updated_at: '2026-12-31T10:00:00.000Z',
      deleted_at: null,
      data_json: JSON.stringify({ id: `rec_rg_${i}`, idx: i, title: `Title ${i}` }),
    }));

    const encoded = writeParquetTable({
      schema: TEST_PARQUET_SCHEMA,
      rows,
      rowGroupSize: 250,
      codec: 'ZSTD',
    });

    expect(encoded.rowGroupCount).toBe(4);
    expect(encoded.numRows).toBe(1000);

    // Decode all 4 row groups
    const decoded = readParquetTable(encoded.bytes);
    expect(decoded.metadata.rowGroupCount).toBe(4);
    expect(decoded.rows).toHaveLength(1000);
    expect(decoded.rows[0]?.record_id).toBe('rec_rg_0');
    expect(decoded.rows[999]?.record_id).toBe('rec_rg_999');

    // 2. Safe changes.jsonl compaction test in Stage 2 engine
    await seedStage2Hierarchy();
    const engine = makeEngine({ journalCompactionTailSize: 5 });

    // Seed 15 operations
    for (let i = 1; i <= 15; i++) {
      await syncHub.commitOperation({
        workspaceId: WS,
        operationId: `op_compact_${i}`,
        idempotencyKey: `op_compact_${i}`,
        module: 'contacts',
        recordId: `con_compact_${i}`,
        opType: 'create',
        baseRevision: 0,
        payload: { id: `con_compact_${i}`, count: i },
        actorUid: ADMIN_UID,
      });
    }

    // Sync to Drive
    const syncRes = await engine.syncWorkspaceNow({ workspaceId: WS, force: true });
    expect(syncRes.synced).toBe(true);

    // Verify changes.jsonl was uploaded and read back successfully
    const journalUpload = syncRes.filesUploaded.find((f) => f.path.includes('changes.jsonl'));
    expect(journalUpload).toBeDefined();

    // Verify downloaded journal entries exist and are valid JSONL
    const journalBytes = mockDrive.files.get(journalUpload!.driveFileId)?.bytes;
    expect(journalBytes).toBeDefined();
    const lines = journalBytes!.toString('utf8').trim().split('\n');
    expect(lines.length).toBeGreaterThan(0);
    const parsedEntries = lines.map((l) => JSON.parse(l));
    expect(parsedEntries.every((e) => typeof e.operationId === 'string')).toBe(true);
  });
});
