import crypto from 'node:crypto';
import { PGlite } from '@electric-sql/pglite';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { writeParquetTable } from '../../src/lib/parquetCodec.ts';
import { runPostgresSyncMigrations } from '../../src/lib/postgresMigrations.ts';
import { createPgliteExecutor, type PostgresExecutor } from '../../src/lib/postgresPool.ts';
import { createPostgresSyncHub } from '../../src/lib/postgresSyncHub.ts';
import {
  createStage2DriveSyncEngine,
  getCollectionSchemaSpec,
  type Stage2CollectionManifest,
} from '../../src/lib/stage2DriveSyncEngine.ts';
import { WorkspaceDriveRepository } from '../../src/lib/workspaceDriveRepository.ts';

const sha256Hex = (data: Buffer | string) =>
  crypto.createHash('sha256').update(data).digest('hex');

interface MockFile {
  id: string;
  name: string;
  mimeType: string;
  parents: string[];
  appProperties: Record<string, string>;
  trashed: boolean;
  bytes?: Buffer;
}

function buildContactParquet(params: {
  workspaceId: string;
  ownerUid: string;
  snapshotVersion: number;
  watermarkSeq: number;
  rows: Array<{
    recordId: string;
    ownerUid?: string;
    revision: number;
    seqNo: number;
    isDeleted?: boolean;
    deletedAt?: string | null;
    email?: string;
    firstName?: string;
    lastName?: string;
  }>;
}): { bytes: Buffer; sha256: string; sizeBytes: number } {
  const spec = getCollectionSchemaSpec('contacts');
  const pqRows = params.rows.map((r) => {
    const data: Record<string, unknown> = {
      id: r.recordId,
      firstName: r.firstName ?? 'Test',
      lastName: r.lastName ?? r.recordId,
      email: r.email ?? `${r.recordId}@example.test`,
      ownerId: r.ownerUid ?? params.ownerUid,
      ...(r.isDeleted ? { deletedAt: r.deletedAt ?? '2026-12-20T00:00:00.000Z' } : {}),
    };
    return {
      record_id: r.recordId,
      workspace_id: params.workspaceId,
      owner_uid: r.ownerUid ?? params.ownerUid,
      module: 'contacts',
      revision: r.revision,
      last_seq_no: r.seqNo,
      is_deleted: Boolean(r.isDeleted),
      created_at: '2026-12-01T00:00:00.000Z',
      updated_at: '2026-12-20T00:00:00.000Z',
      deleted_at: r.isDeleted ? (r.deletedAt ?? '2026-12-20T00:00:00.000Z') : null,
      first_name: r.firstName ?? 'Test',
      last_name: r.lastName ?? r.recordId,
      email: r.email ?? `${r.recordId}@example.test`,
      phone: null,
      company_id: null,
      lifecycle_stage: 'lead',
      lead_status: 'new',
      lead_score: null,
      data_json: JSON.stringify(data),
    };
  });

  const pq = writeParquetTable({
    schema: spec.columns,
    rows: pqRows,
    codec: 'UNCOMPRESSED',
    keyValueMetadata: {
      veylo_workspace_id: params.workspaceId,
      veylo_owner_uid: params.ownerUid,
      veylo_collection: 'contacts',
      veylo_schema_version: String(spec.schemaVersion),
      veylo_snapshot_version: String(params.snapshotVersion),
      veylo_watermark_seq: String(params.watermarkSeq),
    },
  });
  return { bytes: pq.bytes, sha256: pq.sha256, sizeBytes: pq.sizeBytes };
}

function createMockDriveFetch(files: Map<string, MockFile>): typeof fetch {
  return async (input, init) => {
    const url = String(input);
    const method = String(init?.method || 'GET').toUpperCase();

    if (url.startsWith('https://www.googleapis.com/drive/v3/files?') && method === 'GET') {
      const parsed = new URL(url);
      const q = parsed.searchParams.get('q') || '';
      const matched = Array.from(files.values()).filter((f) => {
        if (f.trashed) return false;
        if (q.includes("mimeType = 'application/vnd.google-apps.folder'")) {
          if (f.mimeType !== 'application/vnd.google-apps.folder') return false;
        }
        if (q.includes("mimeType != 'application/vnd.google-apps.folder'")) {
          if (f.mimeType === 'application/vnd.google-apps.folder') return false;
        }
        const parentMatch = q.match(/'([^']+)' in parents/);
        if (parentMatch && !f.parents.includes(parentMatch[1])) return false;
        const propRegex = /appProperties has \{ key='([^']+)' and value='([^']+)' \}/g;
        let m: RegExpExecArray | null;
        while ((m = propRegex.exec(q)) !== null) {
          if (f.appProperties[m[1]] !== m[2]) return false;
        }
        return true;
      });
      return new Response(
        JSON.stringify({
          files: matched.map((f) => ({
            id: f.id,
            name: f.name,
            mimeType: f.mimeType,
            trashed: f.trashed,
            parents: f.parents,
            appProperties: f.appProperties,
            size: String(f.bytes?.byteLength ?? 0),
          })),
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } }
      );
    }

    const mediaMatch = url.match(/\/drive\/v3\/files\/([^/?]+)\?alt=media/);
    if (mediaMatch && method === 'GET') {
      const id = decodeURIComponent(mediaMatch[1]);
      const f = files.get(id);
      if (!f || f.trashed || !f.bytes) return new Response('Not found', { status: 404 });
      return new Response(new Uint8Array(f.bytes), { status: 200 });
    }

    const metaMatch = url.match(/\/drive\/v3\/files\/([^/?]+)(\?|$)/);
    if (metaMatch && method === 'GET') {
      const id = decodeURIComponent(metaMatch[1]);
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
          size: String(f.bytes?.byteLength ?? 0),
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } }
      );
    }

    return new Response(`Unhandled mock Drive request: ${method} ${url}`, { status: 500 });
  };
}

describe('Multi-file Parquet contacts restore & hydration diagnostics', () => {
  const WS_ID = 'ws_multifile_restore';
  const OTHER_WS_ID = 'ws_other_tenant';
  const ADMIN_UID = 'uid_admin_restore';
  const OTHER_UID = 'uid_other_member';

  let pg: PGlite;
  let executor: PostgresExecutor;
  let repo: WorkspaceDriveRepository;
  let syncHub: ReturnType<typeof createPostgresSyncHub>;

  beforeAll(async () => {
    pg = new PGlite();
    executor = createPgliteExecutor(pg);
    await runPostgresSyncMigrations(executor);
    repo = new WorkspaceDriveRepository(executor);
    syncHub = createPostgresSyncHub(executor);
  });

  afterAll(async () => {
    await pg.close();
  });

  beforeEach(async () => {
    await executor.query(`DELETE FROM workspace_drive_restoration_tasks`);
    await executor.query(`DELETE FROM workspace_drive_collection_sync`);
    await executor.query(`DELETE FROM workspace_drive_files`);
    await executor.query(`DELETE FROM workspace_member_drive_folders`);
    await executor.query(`DELETE FROM workspace_drive_connections`);
    await executor.query(`DELETE FROM sync_conflicts`);
    await executor.query(`DELETE FROM sync_operations`);
    await executor.query(`DELETE FROM sync_records`);
    await executor.query(`DELETE FROM sync_workspace_state`);
  });

  async function seedMultiFileDriveFixture() {
    const files = new Map<string, MockFile>();

    // Folder tree
    files.set('fld_ws', {
      id: 'fld_ws',
      name: 'Veylo',
      mimeType: 'application/vnd.google-apps.folder',
      parents: ['root'],
      appProperties: { veyloWorkspaceId: WS_ID, veyloNodeKey: 'workspace_root' },
      trashed: false,
    });
    files.set('fld_members', {
      id: 'fld_members',
      name: 'Members',
      mimeType: 'application/vnd.google-apps.folder',
      parents: ['fld_ws'],
      appProperties: { veyloWorkspaceId: WS_ID, veyloNodeKey: 'members_root' },
      trashed: false,
    });
    files.set('fld_adm', {
      id: 'fld_adm',
      name: ADMIN_UID,
      mimeType: 'application/vnd.google-apps.folder',
      parents: ['fld_members'],
      appProperties: { veyloWorkspaceId: WS_ID, veyloUserId: ADMIN_UID, veyloNodeKey: `member:${ADMIN_UID}` },
      trashed: false,
    });
    files.set('fld_adm_crm', {
      id: 'fld_adm_crm',
      name: 'CRM',
      mimeType: 'application/vnd.google-apps.folder',
      parents: ['fld_adm'],
      appProperties: { veyloWorkspaceId: WS_ID, veyloUserId: ADMIN_UID, veyloNodeKey: `member:${ADMIN_UID}:crm` },
      trashed: false,
    });
    files.set('fld_contacts', {
      id: 'fld_contacts',
      name: 'Contacts',
      mimeType: 'application/vnd.google-apps.folder',
      parents: ['fld_adm_crm'],
      appProperties: {
        veyloWorkspaceId: WS_ID,
        veyloUserId: ADMIN_UID,
        veyloNodeKey: `member:${ADMIN_UID}:crm:contacts`,
      },
      trashed: false,
    });
    files.set('fld_snaps', {
      id: 'fld_snaps',
      name: 'snapshots',
      mimeType: 'application/vnd.google-apps.folder',
      parents: ['fld_contacts'],
      appProperties: {
        veyloWorkspaceId: WS_ID,
        veyloOwnerUid: ADMIN_UID,
        veyloNodeKey: `member:${ADMIN_UID}:crm:contacts:snapshots`,
      },
      trashed: false,
    });
    files.set('fld_journal', {
      id: 'fld_journal',
      name: 'journal',
      mimeType: 'application/vnd.google-apps.folder',
      parents: ['fld_contacts'],
      appProperties: {
        veyloWorkspaceId: WS_ID,
        veyloOwnerUid: ADMIN_UID,
        veyloNodeKey: `member:${ADMIN_UID}:crm:contacts:journal`,
      },
      trashed: false,
    });

    // 4 valid Parquet files containing 6 unique active contacts + 1 tombstone across history
    const part7 = buildContactParquet({
      workspaceId: WS_ID,
      ownerUid: ADMIN_UID,
      snapshotVersion: 7,
      watermarkSeq: 12,
      rows: [
        { recordId: 'c_1', revision: 1, seqNo: 1, firstName: 'Alice', email: 'shared@example.test' },
        { recordId: 'c_2', revision: 1, seqNo: 2, firstName: 'BobOldDrive', email: 'bob@example.test' },
        { recordId: 'c_3', revision: 2, seqNo: 12, firstName: 'CarolNew', email: 'carol@example.test' },
      ],
    });
    const part6 = buildContactParquet({
      workspaceId: WS_ID,
      ownerUid: ADMIN_UID,
      snapshotVersion: 6,
      watermarkSeq: 9,
      rows: [
        // Shares email with c_1 but MUST NOT merge by email
        { recordId: 'c_4', revision: 1, seqNo: 8, firstName: 'DaveSameEmail', email: 'shared@example.test' },
        // Older revision of c_3 MUST NOT overwrite rev 2 from part_0007
        { recordId: 'c_3', revision: 1, seqNo: 5, firstName: 'CarolStale', email: 'carol@example.test' },
      ],
    });
    const part5 = buildContactParquet({
      workspaceId: WS_ID,
      ownerUid: ADMIN_UID,
      snapshotVersion: 5,
      watermarkSeq: 7,
      rows: [
        { recordId: 'c_5', revision: 1, seqNo: 6, firstName: 'Eve', email: 'eve@example.test' },
        // Tombstone at rev 2 MUST stay deleted
        {
          recordId: 'c_deleted',
          revision: 2,
          seqNo: 7,
          isDeleted: true,
          deletedAt: '2026-12-19T00:00:00.000Z',
          firstName: 'DeletedUser',
          email: 'deleted@example.test',
        },
      ],
    });
    const part4 = buildContactParquet({
      workspaceId: WS_ID,
      ownerUid: ADMIN_UID,
      snapshotVersion: 4,
      watermarkSeq: 4,
      rows: [
        // Unlisted in manifest (only discovered via snapshots/ folder scan)
        { recordId: 'c_6', revision: 1, seqNo: 4, firstName: 'Frank', email: 'frank@example.test' },
        // Older active version of deleted user MUST NOT resurrect rev 2 tombstone
        { recordId: 'c_deleted', revision: 1, seqNo: 3, isDeleted: false, firstName: 'DeletedUser', email: 'deleted@example.test' },
      ],
    });

    // Unauthorized files placed inside snapshots/ MUST be strictly ignored
    const foreignWs = buildContactParquet({
      workspaceId: OTHER_WS_ID,
      ownerUid: ADMIN_UID,
      snapshotVersion: 1,
      watermarkSeq: 1,
      rows: [{ recordId: 'c_foreign_ws', revision: 1, seqNo: 1, firstName: 'Foreign', email: 'f@evil.test' }],
    });
    const wrongOwner = buildContactParquet({
      workspaceId: WS_ID,
      ownerUid: OTHER_UID,
      snapshotVersion: 1,
      watermarkSeq: 1,
      rows: [{ recordId: 'c_wrong_owner', revision: 1, seqNo: 1, firstName: 'WrongOwner', email: 'o@evil.test' }],
    });

    files.set('file_part_7', {
      id: 'file_part_7',
      name: 'contacts_part_0007.parquet',
      mimeType: 'application/vnd.apache.parquet',
      parents: ['fld_snaps'],
      appProperties: { veyloWorkspaceId: WS_ID, veyloOwnerUid: ADMIN_UID, veyloArtifact: 'snapshot:contacts:v7' },
      trashed: false,
      bytes: part7.bytes,
    });
    files.set('file_part_6', {
      id: 'file_part_6',
      name: 'contacts_part_0006.parquet',
      mimeType: 'application/vnd.apache.parquet',
      parents: ['fld_snaps'],
      appProperties: { veyloWorkspaceId: WS_ID, veyloOwnerUid: ADMIN_UID, veyloArtifact: 'snapshot:contacts:v6' },
      trashed: false,
      bytes: part6.bytes,
    });
    files.set('file_part_5', {
      id: 'file_part_5',
      name: 'contacts_part_0005.parquet',
      mimeType: 'application/vnd.apache.parquet',
      parents: ['fld_snaps'],
      appProperties: { veyloWorkspaceId: WS_ID, veyloOwnerUid: ADMIN_UID, veyloArtifact: 'snapshot:contacts:v5' },
      trashed: false,
      bytes: part5.bytes,
    });
    files.set('file_part_4', {
      id: 'file_part_4',
      name: 'contacts_part_0004.parquet',
      mimeType: 'application/vnd.apache.parquet',
      parents: ['fld_snaps'],
      appProperties: { veyloWorkspaceId: WS_ID, veyloOwnerUid: ADMIN_UID, veyloArtifact: 'snapshot:contacts:v4' },
      trashed: false,
      bytes: part4.bytes,
    });
    files.set('file_foreign_ws', {
      id: 'file_foreign_ws',
      name: 'contacts_foreign_ws.parquet',
      mimeType: 'application/vnd.apache.parquet',
      parents: ['fld_snaps'],
      appProperties: { veyloWorkspaceId: OTHER_WS_ID, veyloOwnerUid: ADMIN_UID },
      trashed: false,
      bytes: foreignWs.bytes,
    });
    files.set('file_wrong_owner', {
      id: 'file_wrong_owner',
      name: 'contacts_wrong_owner.parquet',
      mimeType: 'application/vnd.apache.parquet',
      parents: ['fld_snaps'],
      appProperties: { veyloWorkspaceId: WS_ID, veyloOwnerUid: OTHER_UID },
      trashed: false,
      bytes: wrongOwner.bytes,
    });

    const schemaBytes = Buffer.from(
      JSON.stringify({ collection: 'contacts', schemaVersion: 2 }),
      'utf8'
    );
    const journalBytes = Buffer.from('', 'utf8');
    files.set('file_schema', {
      id: 'file_schema',
      name: 'schema.json',
      mimeType: 'application/json',
      parents: ['fld_contacts'],
      appProperties: {
        veyloWorkspaceId: WS_ID,
        veyloOwnerUid: ADMIN_UID,
        veyloArtifact: 'schema:contacts',
      },
      trashed: false,
      bytes: schemaBytes,
    });
    files.set('file_journal', {
      id: 'file_journal',
      name: 'changes.jsonl',
      mimeType: 'application/x-ndjson',
      parents: ['fld_journal'],
      appProperties: {
        veyloWorkspaceId: WS_ID,
        veyloOwnerUid: ADMIN_UID,
        veyloArtifact: 'journal:contacts',
      },
      trashed: false,
      bytes: journalBytes,
    });

    const manifestBody = {
      manifestVersion: 2 as const,
      app: 'Veylo CRM' as const,
      workspaceId: WS_ID,
      ownerUid: ADMIN_UID,
      collection: 'contacts',
      schemaVersion: 2,
      format: 'parquet' as const,
      compressionCodec: 'UNCOMPRESSED' as const,
      schemaFile: {
        driveFileId: 'file_schema',
        filename: 'schema.json' as const,
        sha256Checksum: sha256Hex(schemaBytes),
      },
      latestSnapshot: {
        version: 7,
        filename: 'contacts_part_0007.parquet',
        driveFileId: 'file_part_7',
        sha256Checksum: part7.sha256,
        sizeBytes: part7.sizeBytes,
        recordCount: 3,
        watermarkSeq: 12,
        codec: 'UNCOMPRESSED' as const,
        verifiedAt: '2026-12-20T00:00:00.000Z',
      },
      previousSnapshots: [
        {
          version: 6,
          filename: 'contacts_part_0006.parquet',
          driveFileId: 'file_part_6',
          sha256Checksum: part6.sha256,
          watermarkSeq: 9,
          recordCount: 2,
          verifiedAt: '2026-12-19T12:00:00.000Z',
        },
        {
          version: 5,
          filename: 'contacts_part_0005.parquet',
          driveFileId: 'file_part_5',
          sha256Checksum: part5.sha256,
          watermarkSeq: 7,
          recordCount: 2,
          verifiedAt: '2026-12-19T00:00:00.000Z',
        },
      ],
      journal: {
        filename: 'changes.jsonl' as const,
        driveFileId: 'file_journal',
        sha256Checksum: sha256Hex(journalBytes),
        entryCount: 0,
        lastSeqNo: 12,
      },
      updatedAt: '2026-12-20T00:00:00.000Z',
    };
    const manifestChecksum = sha256Hex(JSON.stringify(manifestBody));
    const fullManifest: Stage2CollectionManifest = { ...manifestBody, manifestChecksum };
    files.set('file_manifest', {
      id: 'file_manifest',
      name: 'manifest.json',
      mimeType: 'application/json',
      parents: ['fld_contacts'],
      appProperties: {
        veyloWorkspaceId: WS_ID,
        veyloOwnerUid: ADMIN_UID,
        veyloArtifact: 'manifest:contacts',
      },
      trashed: false,
      bytes: Buffer.from(JSON.stringify(fullManifest), 'utf8'),
    });

    await repo.upsertConnection({
      workspaceId: WS_ID,
      googleAccountId: 'owner@acme.test',
      rootFolderId: 'fld_ws',
      workspaceRootFolderId: 'fld_ws',
      membersFolderId: 'fld_members',
      connectionStatus: 'ready',
      verifiedAt: '2026-12-20T00:00:00.000Z',
    });
    await repo.upsertMemberFolder({
      workspaceId: WS_ID,
      userId: ADMIN_UID,
      memberRole: 'company_admin',
      memberRootFolderId: 'fld_adm',
      crmFolderId: 'fld_adm_crm',
      provisionStatus: 'completed',
      verifiedAt: '2026-12-20T00:00:00.000Z',
    });
    await repo.upsertCollectionSync({
      workspaceId: WS_ID,
      ownerUid: ADMIN_UID,
      collectionName: 'contacts',
      collectionFolderId: 'fld_contacts',
      snapshotsFolderId: 'fld_snaps',
      journalFolderId: 'fld_journal',
      manifestFileId: 'file_manifest',
      latestSnapshotFileId: 'file_part_7',
      latestSnapshotFilename: 'contacts_part_0007.parquet',
      latestSnapshotVersion: 7,
      latestSnapshotSha256: part7.sha256,
      latestRecordCount: 3,
      previousSnapshots: manifestBody.previousSnapshots,
      lastSyncedSeq: 12,
      syncStatus: 'synced',
      lastVerifiedAt: '2026-12-20T00:00:00.000Z',
    });

    // Seed PostgreSQL with ONLY 2 contacts:
    // - c_1 rev 1 (identical to Drive)
    // - c_2 rev 3 (NEWER than Drive rev 1)
    await executor.query(
      `INSERT INTO sync_workspace_state (
         workspace_id, next_seq_no, last_accepted_seq_no, drive_last_synced_seq,
         drive_sync_status, archival_status, hydration_status, updated_at
       ) VALUES ($1, 10, 9, 9, 'synced', 'idle', 'complete', NOW())`,
      [WS_ID]
    );
    await executor.query(
      `INSERT INTO sync_records (
         workspace_id, module, record_id, current_revision, owner_uid,
         data_json, field_revisions_json, is_deleted, last_seq_no, last_operation_id, updated_at
       ) VALUES
         ($1, 'contacts', 'c_1', 1, $2, $3::jsonb, '{}'::jsonb, false, 1, 'op_c1', NOW()),
         ($1, 'contacts', 'c_2', 3, $2, $4::jsonb, '{}'::jsonb, false, 9, 'op_c2', NOW())`,
      [
        WS_ID,
        ADMIN_UID,
        JSON.stringify({ id: 'c_1', firstName: 'Alice', lastName: 'c_1', email: 'shared@example.test', ownerId: ADMIN_UID }),
        JSON.stringify({ id: 'c_2', firstName: 'BobNewerPg', lastName: 'c_2', email: 'bob@example.test', ownerId: ADMIN_UID }),
      ]
    );

    return files;
  }

  it('restores all 6 unique contacts across latest, previousSnapshots, and folder scan while enforcing ownership, revisions, and tombstones', async () => {
    const files = await seedMultiFileDriveFixture();
    const infoSpy = vi.spyOn(console, 'info').mockImplementation(() => {});

    try {
      const engine = createStage2DriveSyncEngine({
        executor,
        repository: repo,
        syncHub,
        fetchImpl: createMockDriveFetch(files),
        getAccessToken: async () => ({ accessToken: 'tok_test', email: 'owner@acme.test' }),
      });

      const pull = await engine.pullFromGoogleDrive({
        workspaceId: WS_ID,
        actorUid: ADMIN_UID,
        actorRole: 'company_admin',
        applyMode: 'apply',
        includeLegacyStage1: false,
      });

      expect(pull.errors).toEqual([]);
      expect(pull.collections).toHaveLength(1);
      const col = pull.collections[0]!;
      expect(col.collection).toBe('contacts');
      expect(col.diagnostics).toBeDefined();
      expect(col.diagnostics!.filesDiscovered).toHaveLength(4);
      expect(col.diagnostics!.filesDownloaded).toHaveLength(4);
      expect(col.diagnostics!.filesDecoded).toHaveLength(4);
      expect(col.diagnostics!.insertedCount).toBe(4); // c_3, c_4, c_5, c_6
      expect(col.diagnostics!.skipReasons.identical).toBe(1); // c_1
      expect(col.diagnostics!.skipReasons.pg_newer).toBe(1); // c_2
      expect(col.diagnostics!.skipReasons.tombstone_preserved).toBe(1); // c_deleted
      expect(col.diagnostics!.finalPgRecordCount).toBe(7); // 6 active + 1 tombstone

      const recsRes = await executor.query<{
        record_id: string;
        current_revision: number;
        is_deleted: boolean;
        data_json: Record<string, unknown>;
      }>(
        `SELECT record_id, current_revision, is_deleted, data_json
         FROM sync_records
         WHERE workspace_id = $1 AND module = 'contacts'
         ORDER BY record_id ASC`,
        [WS_ID]
      );

      const byId = new Map(recsRes.rows.map((r) => [r.record_id, r]));
      const activeIds = recsRes.rows.filter((r) => !r.is_deleted).map((r) => r.record_id);

      expect(activeIds).toEqual(['c_1', 'c_2', 'c_3', 'c_4', 'c_5', 'c_6']);
      expect(byId.has('c_foreign_ws')).toBe(false);
      expect(byId.has('c_wrong_owner')).toBe(false);

      // PG newer revision preserved
      expect(byId.get('c_2')!.current_revision).toBe(3);
      expect(byId.get('c_2')!.data_json.firstName).toBe('BobNewerPg');

      // Newer Drive snapshot (part_0007 rev 2) beats older snapshot (part_0006 rev 1)
      expect(byId.get('c_3')!.current_revision).toBe(2);
      expect(byId.get('c_3')!.data_json.firstName).toBe('CarolNew');

      // Same email does NOT merge distinct record IDs
      expect(byId.get('c_1')!.data_json.email).toBe('shared@example.test');
      expect(byId.get('c_4')!.data_json.email).toBe('shared@example.test');

      // Rev 2 tombstone preserved; older rev 1 active row in part_0004 did NOT resurrect it
      expect(byId.get('c_deleted')!.is_deleted).toBe(true);
      expect(byId.get('c_deleted')!.current_revision).toBe(2);

      // Structured diagnostic logs emitted
      expect(infoSpy.mock.calls.some((args) => args[0] === '[stage2-drive-pull]')).toBe(true);
      expect(infoSpy.mock.calls.some((args) => args[0] === '[stage2-drive-pull-summary]')).toBe(true);
    } finally {
      infoSpy.mockRestore();
    }
  });

  it('skips Drive on default ensureWorkspaceHydratedFromDrive when idle/complete, but restores when forceRefresh is true without corrupting archival_status', async () => {
    const files = await seedMultiFileDriveFixture();
    let driveCalls = 0;
    const baseFetch = createMockDriveFetch(files);
    let failDrive = false;
    const countingFetch: typeof fetch = async (input, init) => {
      driveCalls += 1;
      if (failDrive) {
        return new Response(JSON.stringify({ error: { message: 'boom' } }), { status: 500 });
      }
      return baseFetch(input, init);
    };

    const engine = createStage2DriveSyncEngine({
      executor,
      repository: repo,
      syncHub,
      fetchImpl: countingFetch,
      getAccessToken: async () => ({ accessToken: 'tok_test', email: 'owner@acme.test' }),
    });

    // Default call skips Drive when archival_status='idle' and hydration_status='complete'
    const skipped = await engine.ensureWorkspaceHydratedFromDrive({
      workspaceId: WS_ID,
      actorUid: ADMIN_UID,
      actorRole: 'company_admin',
    });
    expect(skipped.hydrated).toBe(false);
    expect(skipped.wasCacheReleased).toBe(false);
    expect(driveCalls).toBe(0);

    // forceRefresh triggers full multi-file reconciliation
    const forced = await engine.ensureWorkspaceHydratedFromDrive({
      workspaceId: WS_ID,
      actorUid: ADMIN_UID,
      actorRole: 'company_admin',
      forceRefresh: true,
    });
    expect(forced.hydrated).toBe(true);
    expect(forced.workspaceHydrationComplete).toBe(true);
    expect(forced.hydrationStatus).toBe('complete');
    expect(forced.restoredCount).toBe(4);
    expect(driveCalls).toBeGreaterThan(0);

    // If forceRefresh fails when cache was NOT released, archival_status stays 'idle'
    failDrive = true;
    const failedForced = await engine.ensureWorkspaceHydratedFromDrive({
      workspaceId: WS_ID,
      actorUid: ADMIN_UID,
      actorRole: 'company_admin',
      forceRefresh: true,
    });
    expect(failedForced.hydrated).toBe(false);
    expect(failedForced.wasCacheReleased).toBe(false);
    expect(failedForced.hydrationStatus).toBe('failed');

    const wsState = await executor.query<{ archival_status: string; hydration_status: string }>(
      `SELECT archival_status, hydration_status FROM sync_workspace_state WHERE workspace_id = $1`,
      [WS_ID]
    );
    expect(wsState.rows[0]!.archival_status).toBe('idle');
    expect(wsState.rows[0]!.hydration_status).toBe('failed');
  });
});
