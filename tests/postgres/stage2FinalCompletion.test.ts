import { PGlite } from '@electric-sql/pglite';
import request from 'supertest';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { createApp } from '../../server.ts';
import { createByosWorkspaceCoordinator } from '../../src/lib/byosExclusivity.ts';
import {
  relinkCrmAttachmentRemote,
  setWorkspaceByosStage,
  uploadCrmAttachment,
} from '../../src/lib/byosFiles.ts';
import {
  createDriveIdentityRegistry,
  createInMemoryDriveIdentityFirestore,
} from '../../src/lib/driveIdentityRegistry.ts';
import {
  createGoogleByosTokenStore,
  type DurableCredentialBackend,
  type EncryptedCredentialEnvelope,
} from '../../src/lib/googleByosTokens.ts';
import { runPostgresSyncMigrations } from '../../src/lib/postgresMigrations.ts';
import { createPgliteExecutor, type PostgresExecutor } from '../../src/lib/postgresPool.ts';
import { createPostgresSyncHub, type SyncOperationRecord } from '../../src/lib/postgresSyncHub.ts';
import {
  createGoogleCalendarTokenStore,
  GOOGLE_CALENDAR_OAUTH_SCOPES,
} from '../../src/lib/googleCalendarService.ts';
import { createServerByosBroker } from '../../src/lib/serverByosBroker.ts';
import { createSyncSseBroker } from '../../src/lib/syncSseBroker.ts';
import { WorkspaceDriveRepository } from '../../src/lib/workspaceDriveRepository.ts';

function createMemoryTokenBackend(): DurableCredentialBackend {
  const map = new Map<string, EncryptedCredentialEnvelope>();
  return {
    name: 'test-memory',
    async put(storageKey, envelope) {
      map.set(storageKey, envelope);
    },
    async get(storageKey) {
      return map.get(storageKey) ?? null;
    },
    async delete(storageKey) {
      map.delete(storageKey);
    },
    async deleteByWorkspace(workspaceId) {
      for (const [k, v] of map.entries()) {
        if (v.workspaceId === workspaceId) {
          map.delete(k);
        }
      }
    },
  };
}

interface MockDriveNode {
  id: string;
  name: string;
  mimeType: string;
  parents: string[];
  appProperties: Record<string, string>;
  trashed: boolean;
  bytes: Buffer;
}

function createBinaryMockDrive() {
  let seq = 1;
  const nodes = new Map<string, MockDriveNode>();

  const handleFetch: typeof fetch = async (input, init) => {
    const url = String(input);
    const method = String(init?.method || 'GET').toUpperCase();

    if (url === 'https://oauth2.googleapis.com/token') {
      return new Response(
        JSON.stringify({
          access_token: 'mock-access-token',
          refresh_token: 'mock-refresh-token',
          expires_in: 3600,
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } }
      );
    }

    if (url.includes('googleapis.com/drive/v3/about')) {
      return new Response(
        JSON.stringify({ user: { emailAddress: 'owner@acme.test' } }),
        { status: 200, headers: { 'Content-Type': 'application/json' } }
      );
    }

    // List / query files
    if (url.startsWith('https://www.googleapis.com/drive/v3/files?') && method === 'GET') {
      const parsed = new URL(url);
      const q = parsed.searchParams.get('q') || '';
      const filtered = Array.from(nodes.values()).filter((n) => {
        if (n.trashed) return false;
        if (
          q.includes("mimeType = 'application/vnd.google-apps.folder'") ||
          q.includes("mimeType='application/vnd.google-apps.folder'")
        ) {
          if (n.mimeType !== 'application/vnd.google-apps.folder') return false;
        }
        const parentMatch = q.match(/'([^']+)' in parents/);
        if (parentMatch && !n.parents.includes(parentMatch[1])) return false;
        const nameMatch = q.match(/name\s*=\s*'([^']+)'/);
        if (nameMatch && n.name !== nameMatch[1]) return false;
        return true;
      });
      return new Response(
        JSON.stringify({
          files: filtered.map((f) => ({
            id: f.id,
            name: f.name,
            mimeType: f.mimeType,
            trashed: f.trashed,
            parents: f.parents,
            appProperties: f.appProperties,
            size: String(f.bytes.byteLength),
            modifiedTime: '2026-12-30T00:00:00.000Z',
          })),
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } }
      );
    }

    // Multipart upload
    if (
      url.startsWith('https://www.googleapis.com/upload/drive/v3/files') &&
      method === 'POST'
    ) {
      const bodyBuf =
        init?.body instanceof Uint8Array
          ? Buffer.from(init.body)
          : Buffer.from(String(init?.body || ''), 'utf8');
      const rawText = bodyBuf.toString('latin1');
      const jsonMatch = rawText.match(/\{[^\r\n]*"name"[^\r\n]*\}/);
      const meta = jsonMatch
        ? (JSON.parse(jsonMatch[0]) as {
            name: string;
            parents?: string[];
            mimeType?: string;
            appProperties?: Record<string, string>;
          })
        : { name: 'uploaded.bin' };
      const id = `drv_file_${seq++}`;
      const node: MockDriveNode = {
        id,
        name: meta.name,
        mimeType: meta.mimeType || 'application/octet-stream',
        parents: meta.parents || [],
        appProperties: meta.appProperties || {},
        trashed: false,
        bytes: bodyBuf,
      };
      nodes.set(id, node);
      return new Response(
        JSON.stringify({
          id,
          name: node.name,
          mimeType: node.mimeType,
          parents: node.parents,
          appProperties: node.appProperties,
          size: String(bodyBuf.byteLength),
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } }
      );
    }

    // Delete or download single file
    const fileMatch = url.match(/googleapis\.com\/drive\/v3\/files\/([^/?]+)(\?.*)?$/);
    if (fileMatch) {
      const id = decodeURIComponent(fileMatch[1]);
      const node = nodes.get(id);
      if (method === 'DELETE') {
        if (node) node.trashed = true;
        return new Response(null, { status: 204 });
      }
      if (method === 'GET' && node && !node.trashed) {
        if (url.includes('alt=media')) {
          return new Response(new Uint8Array(node.bytes), {
            status: 200,
            headers: { 'Content-Type': node.mimeType },
          });
        }
        return new Response(
          JSON.stringify({
            id: node.id,
            name: node.name,
            mimeType: node.mimeType,
            parents: node.parents,
            appProperties: node.appProperties,
            trashed: node.trashed,
            size: String(node.bytes.byteLength),
          }),
          { status: 200, headers: { 'Content-Type': 'application/json' } }
        );
      }
      return new Response(JSON.stringify({ error: { message: 'Not found' } }), { status: 404 });
    }

    return new Response(JSON.stringify({ error: { message: `Unhandled URL: ${url}` } }), {
      status: 404,
    });
  };

  return { fetch: handleFetch, nodes };
}

describe('Stage 2 Final Completion & Verification Regressions', () => {
  let db: PGlite;
  let executor: PostgresExecutor;
  let repo: WorkspaceDriveRepository;

  beforeAll(async () => {
    db = new PGlite();
    executor = createPgliteExecutor(db);
    await runPostgresSyncMigrations(executor);
    repo = new WorkspaceDriveRepository(executor);
  }, 30000);

  afterAll(async () => {
    await db.close();
  });

  beforeEach(async () => {
    await db.exec(`
      TRUNCATE TABLE
        workspace_drive_files,
        workspace_drive_collection_sync,
        workspace_member_drive_folders,
        workspace_shared_drive_folders,
        workspace_drive_connections,
        sync_conflicts,
        sync_records,
        sync_operations,
        sync_workspace_state
      CASCADE;
    `);
  });

  it('routes frontend relinkCrmAttachmentRemote and uploadCrmAttachment correctly for Stage 2 vs Stage 1', async () => {
    const fetchSpy = vi.spyOn(globalThis, 'fetch').mockImplementation(async (input) => {
      const url = String(input);
      if (url.includes('/api/byos/')) {
        return new Response(
          JSON.stringify({
            ok: true,
            fileLink: {
              id: 'att_local_1',
              driveFileId: 'drv_file_99',
              externalId: 'drv_file_99',
              name: 'proposal.pdf',
              mimeType: 'application/pdf',
              sizeBytes: 120,
              provider: 'google-drive',
              relativePath: 'attachments/proposal.pdf',
              uploadedAt: new Date().toISOString(),
              linkedEntityType: 'deal',
              byosStage: 2,
            },
            manifestVersionToken: null,
          }),
          { status: 200, headers: { 'Content-Type': 'application/json' } }
        );
      }
      return new Response(
        JSON.stringify({
          ok: true,
          fileLink: {
            id: 'att_local_1',
            externalId: 'legacy_1',
            name: 'proposal.pdf',
            mimeType: 'application/pdf',
            sizeBytes: 120,
            provider: 'google-drive',
            relativePath: 'attachments/proposal.pdf',
            uploadedAt: new Date().toISOString(),
            linkedEntityType: 'deal',
          },
          manifestVersionToken: 'v1',
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } }
      );
    });

    // Mock auth header helper via local window/auth fallback? relinkCrmAttachmentRemote skips without Authorization header.
    // Verify via direct module mock of authHeaders.
    const authMod = await import('../../src/lib/authHeaders.ts');
    const authSpy = vi
      .spyOn(authMod, 'getAuthRequestHeaders')
      .mockResolvedValue({ Authorization: 'Bearer test-token', 'Content-Type': 'application/json' });

    try {
      setWorkspaceByosStage('ws_stage2', 2);
      await relinkCrmAttachmentRemote({
        attachmentId: 'att_local_1',
        driveFileId: 'drv_file_99',
        byosStage: 2,
        workspaceId: 'ws_stage2',
        linkedEntityType: 'deal',
        linkedEntityId: 'deal_1',
        provider: 'google-drive',
      });
      expect(String(fetchSpy.mock.calls[0]?.[0])).toBe(
        '/api/byos/ws_stage2/drive/files/drv_file_99'
      );

      setWorkspaceByosStage('ws_stage1', 1);
      await relinkCrmAttachmentRemote({
        attachmentId: 'att_local_1',
        byosStage: 1,
        workspaceId: 'ws_stage1',
        linkedEntityType: 'deal',
        linkedEntityId: 'deal_1',
        provider: 'google-drive',
      });
      expect(String(fetchSpy.mock.calls[1]?.[0])).toBe(
        '/api/workspaces/ws_stage1/byos/files/att_local_1'
      );

      const file = new File(['%PDF-1.4 test'], 'proposal.pdf', { type: 'application/pdf' });
      await uploadCrmAttachment({
        file,
        activeProviderId: 'google-drive',
        workspaceId: 'ws_stage2',
        serverBrokerConnected: true,
        serverBrokerProvider: 'google-drive',
        sourceCategory: 'attachment',
      });
      expect(String(fetchSpy.mock.calls[2]?.[0])).toBe(
        '/api/byos/ws_stage2/drive/upload?subfolder=attachments&category=attachment'
      );

      await uploadCrmAttachment({
        file,
        activeProviderId: 'google-drive',
        workspaceId: 'ws_stage1',
        serverBrokerConnected: true,
        serverBrokerProvider: 'google-drive',
        sourceCategory: 'attachment',
      });
      expect(String(fetchSpy.mock.calls[3]?.[0])).toBe(
        '/api/workspaces/ws_stage1/byos/files/upload'
      );
    } finally {
      authSpy.mockRestore();
      fetchSpy.mockRestore();
    }
  });

  it('saveTeamHubBundle recognizes Stage 2 connectionStatus ready/connected and skips legacy JSON writes', async () => {
    const tokenStore = createGoogleByosTokenStore({
      backend: createMemoryTokenBackend(),
      encryptionSecret: '0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef',
    });
    const coordinator = createByosWorkspaceCoordinator({ tokenStore });
    const transportWriteSpy = vi.fn();

    const broker = createServerByosBroker({
      tokenStore,
      getStage2DriveRepository: () => repo,
      transportFactory: async () => ({
        providerId: 'google-drive',
        readFile: async () => null,
        writeFileConditional: transportWriteSpy,
        deleteFile: async () => undefined,
        listFiles: async () => [],
        uploadBinaryStream: async () => ({ externalId: 'x', sizeBytes: 0, relativePath: '' }),
        downloadBinaryStream: async () => ({
          bytes: new Uint8Array(),
          contentType: 'application/octet-stream',
          sizeBytes: 0,
        }),
        deleteBinaryFile: async () => undefined,
      }),
    });

    await repo.upsertConnection({
      workspaceId: 'ws_th_1',
      rootFolderId: 'drv_root',
      workspaceRootFolderId: 'drv_ws',
      membersFolderId: 'drv_members',
      connectionStatus: 'ready',
      encryptedRefreshTokenReference: 'ref_1',
      connectedByUserId: 'owner_1',
    });

    const res = await broker.teamHubAdapter.saveTeamHubBundle(
      'ws_th_1',
      {
        schemaVersion: 2,
        workspaceId: 'ws_th_1',
        customRoles: [],
        memberCustomRoleAssignments: {},
        leadAssignments: [],
        roundRobinCursor: 0,
        teamNotifications: [],
        attestations: [],
        completedShareHistory: [],
        pendingShares: [],
        completedTransferHistory: [],
        pendingTransfers: [],
        updatedAt: new Date().toISOString(),
      },
      {
        roundRobinEnabled: true,
        allowMemberShares: true,
        allowMemberTransfers: false,
        requireSharePreviewBeforeAccept: true,
        notifyOnInvite: true,
        notifyOnShare: true,
        notifyOnTransfer: true,
        attributionRule: 'Closed-Won Deal Value',
        updatedAt: new Date().toISOString(),
      }
    );

    expect(res).toEqual({
      saved: true,
      mode: 'cloud_byos_server_brokered',
      provider: 'google-drive',
    });
    expect(transportWriteSpy).not.toHaveBeenCalled();
  });

  it('runs Stage 2 attachment upload/dedup/relink/reassign/delete, Team Hub sync, and scheduler booking sync end-to-end on PGlite', async () => {
    const wsId = 'ws_e2e_s2';
    const ownerUid = 'owner_e2e';
    const staffUid = 'staff_e2e_1';
    const staff2Uid = 'staff_e2e_2';

    const mockDrive = createBinaryMockDrive();
    const tokenStore = createGoogleByosTokenStore({
      backend: createMemoryTokenBackend(),
      encryptionSecret: '0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef',
    });
    await tokenStore.saveToken({
      workspaceId: wsId,
      uid: ownerUid,
      email: 'owner@acme.test',
      refreshToken: 'mock-refresh-token',
    });

    const coordinator = createByosWorkspaceCoordinator({ tokenStore });
    await coordinator.commitConnection(wsId, 'google-drive', {
      email: 'owner@acme.test',
    });

    await executor.transaction(async (tx) => {
      for (const [uid, role, email] of [
        [ownerUid, 'company_admin', 'owner@acme.test'],
        [staffUid, 'company_staff', 'staff1@acme.test'],
        [staff2Uid, 'company_staff', 'staff2@acme.test'],
      ] as const) {
        await tx.query(
          `INSERT INTO workspace_accounts (uid, email, display_name, account_type)
           VALUES ($1, $2, $1, $3)
           ON CONFLICT (uid) DO NOTHING`,
          [uid, email, role === 'company_admin' ? 'company_admin' : 'company_member']
        );
      }
      await tx.query(
        `INSERT INTO workspace_records (workspace_id, name, company_admin_uid, plan_key, subscription_status, seat_limit)
         VALUES ($1, 'Stage 2 E2E Co', $2, 'business', 'active', 10)
         ON CONFLICT (workspace_id) DO NOTHING`,
        [wsId, ownerUid]
      );
      for (const [uid, role, email] of [
        [ownerUid, 'company_admin', 'owner@acme.test'],
        [staffUid, 'company_staff', 'staff1@acme.test'],
        [staff2Uid, 'company_staff', 'staff2@acme.test'],
      ] as const) {
        await tx.query(
          `INSERT INTO workspace_memberships (workspace_id, user_id, role, status, email, display_name)
           VALUES ($1, $2, $3, 'active', $4, $2)
           ON CONFLICT (workspace_id, user_id) DO NOTHING`,
          [wsId, uid, role, email]
        );
      }
    });

    await repo.upsertConnection({
      workspaceId: wsId,
      rootFolderId: 'drv_root',
      workspaceRootFolderId: 'drv_ws',
      membersFolderId: 'drv_members',
      connectionStatus: 'ready',
      encryptedRefreshTokenReference: 'ref_e2e',
      connectedByUserId: ownerUid,
    });
    await repo.upsertMemberFolder({
      workspaceId: wsId,
      userId: ownerUid,
      memberRole: 'company_admin',
      memberRootFolderId: 'drv_owner_root',
      crmFolderId: 'drv_owner_crm',
      otherCollectionsFolderId: 'drv_owner_other',
      importsFolderId: 'drv_owner_imports',
      attachmentsFolderId: 'drv_owner_att',
      exportsFolderId: 'drv_owner_exp',
      documentsFolderId: 'drv_owner_docs',
      provisionStatus: 'completed',
      accessStatus: 'active',
    });
    await repo.upsertMemberFolder({
      workspaceId: wsId,
      userId: staffUid,
      memberRole: 'company_staff',
      memberRootFolderId: 'drv_staff_root',
      crmFolderId: 'drv_staff_crm',
      otherCollectionsFolderId: 'drv_staff_other',
      importsFolderId: 'drv_staff_imports',
      attachmentsFolderId: 'drv_staff_att',
      exportsFolderId: 'drv_staff_exp',
      documentsFolderId: 'drv_staff_docs',
      provisionStatus: 'completed',
      accessStatus: 'active',
    });
    await repo.upsertMemberFolder({
      workspaceId: wsId,
      userId: staff2Uid,
      memberRole: 'company_staff',
      memberRootFolderId: 'drv_staff2_root',
      crmFolderId: 'drv_staff2_crm',
      otherCollectionsFolderId: 'drv_staff2_other',
      importsFolderId: 'drv_staff2_imports',
      attachmentsFolderId: 'drv_staff2_att',
      exportsFolderId: 'drv_staff2_exp',
      documentsFolderId: 'drv_staff2_docs',
      provisionStatus: 'completed',
      accessStatus: 'active',
    });

    const seedFolder = (
      id: string,
      name: string,
      parentId: string,
      appProperties: Record<string, string>
    ) => {
      mockDrive.nodes.set(id, {
        id,
        name,
        mimeType: 'application/vnd.google-apps.folder',
        parents: [parentId],
        trashed: false,
        bytes: Buffer.from(''),
        appProperties,
      });
    };

    seedFolder('drv_root', 'Veylo CRM', 'root', {
      veyloScope: 'veylo_global_root',
      veyloNodeKey: 'veylo_root',
    });
    seedFolder('drv_ws', `Workspace_${wsId}`, 'drv_root', {
      veyloWorkspaceId: wsId,
      veyloNodeKey: `workspace:${wsId}`,
    });
    seedFolder('drv_members', 'Members', 'drv_ws', {
      veyloWorkspaceId: wsId,
      veyloNodeKey: `workspace:${wsId}:members`,
    });

    for (const m of [
      { prefix: 'drv_owner', uid: ownerUid, label: `Admin_${ownerUid}` },
      { prefix: 'drv_staff', uid: staffUid, label: `Staff_${staffUid}` },
      { prefix: 'drv_staff2', uid: staff2Uid, label: `Staff_${staff2Uid}` },
    ]) {
      seedFolder(`${m.prefix}_root`, m.label, 'drv_members', {
        veyloWorkspaceId: wsId,
        veyloUserId: m.uid,
        veyloNodeKey: `member:${m.uid}`,
      });
      seedFolder(`${m.prefix}_crm`, 'CRM', `${m.prefix}_root`, {
        veyloWorkspaceId: wsId,
        veyloUserId: m.uid,
        veyloNodeKey: `member:${m.uid}:crm`,
        veyloSubfolder: 'crm',
      });
      seedFolder(`${m.prefix}_other`, 'OtherCollections', `${m.prefix}_crm`, {
        veyloWorkspaceId: wsId,
        veyloUserId: m.uid,
        veyloNodeKey: `member:${m.uid}:crm:OtherCollections`,
      });
      seedFolder(`${m.prefix}_imports`, 'Imports', `${m.prefix}_root`, {
        veyloWorkspaceId: wsId,
        veyloUserId: m.uid,
        veyloNodeKey: `member:${m.uid}:imports`,
        veyloSubfolder: 'imports',
      });
      seedFolder(`${m.prefix}_att`, 'Attachments', `${m.prefix}_root`, {
        veyloWorkspaceId: wsId,
        veyloUserId: m.uid,
        veyloNodeKey: `member:${m.uid}:attachments`,
        veyloSubfolder: 'attachments',
      });
      seedFolder(`${m.prefix}_exp`, 'Exports', `${m.prefix}_root`, {
        veyloWorkspaceId: wsId,
        veyloUserId: m.uid,
        veyloNodeKey: `member:${m.uid}:exports`,
        veyloSubfolder: 'exports',
      });
      seedFolder(`${m.prefix}_docs`, 'Documents', `${m.prefix}_root`, {
        veyloWorkspaceId: wsId,
        veyloUserId: m.uid,
        veyloNodeKey: `member:${m.uid}:documents`,
        veyloSubfolder: 'documents',
      });
    }

    const syncHub = createPostgresSyncHub(executor);
    const baseSse = createSyncSseBroker();
    const publishedOps: SyncOperationRecord[] = [];
    const origPublish = baseSse.publishOperation.bind(baseSse);
    baseSse.publishOperation = (op, mode) => {
      publishedOps.push(op);
      return origPublish(op, mode);
    };

    const calendarTokenStore = createGoogleCalendarTokenStore({
      encryptionSecret: '0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef',
      postgresExecutor: executor,
    });
    await calendarTokenStore.saveToken({
      workspaceId: wsId,
      uid: ownerUid,
      email: 'owner@acme.test',
      refreshToken: 'mock-cal-refresh',
      selectedCalendarId: 'primary',
      selectedCalendarSummary: 'Primary',
      grantedScopes: [...GOOGLE_CALENDAR_OAUTH_SCOPES],
    });

    const calendarMockFetch: typeof fetch = async (input) => {
      const url = String(input);
      if (url === 'https://oauth2.googleapis.com/token') {
        return new Response(
          JSON.stringify({ access_token: 'mock-cal-access', expires_in: 3600 }),
          { status: 200, headers: { 'Content-Type': 'application/json' } }
        );
      }
      if (url.includes('/freeBusy')) {
        return new Response(
          JSON.stringify({ calendars: { primary: { busy: [] } } }),
          { status: 200, headers: { 'Content-Type': 'application/json' } }
        );
      }
      if (url.includes('/calendars/') && url.includes('/events')) {
        return new Response(
          JSON.stringify({
            id: 'evt_sched_1',
            htmlLink: 'https://calendar.google.com/event?eid=evt_sched_1',
            hangoutLink: 'https://meet.google.com/abc-defg-hij',
          }),
          { status: 200, headers: { 'Content-Type': 'application/json' } }
        );
      }
      return new Response(JSON.stringify({ error: { message: `Unhandled cal URL: ${url}` } }), {
        status: 404,
      });
    };

    const driveIdentityFirestore = createInMemoryDriveIdentityFirestore();
    const driveIdentityRegistry = createDriveIdentityRegistry(() => driveIdentityFirestore);
    const app = await createApp({
      enableVite: false,
      postgresExecutor: executor,
      driveIdentityRegistry,
      syncSseBroker: baseSse,
      firestoreApi: {
        isWorkspacePassActive: async () => true,
        isWorkspaceSuspended: async () => false,
        transport: async ({ method, url }) => {
          if (method === 'GET' && url.endsWith(`workspaces/${wsId}`)) {
            return {
              ok: true,
              status: 200,
              data: {
                fields: {
                  ownerId: { stringValue: ownerUid },
                  subscriptionStatus: { stringValue: 'active' },
                },
              },
            };
          }
          return { ok: true, status: 404, data: {} };
        },
      },
      googleByosTokenStore: tokenStore,
      googleCalendarTokenStore: calendarTokenStore,
      calendarFetch: calendarMockFetch,
      byosCoordinator: coordinator,
      oauthFetch: mockDrive.fetch,
      oauthCredentials: {
        googleClientId: 'cid',
        googleClientSecret: 'csecret',
      },
      appBaseUrl: 'https://veylo.example.test',
      verifyMasterToken: async (tok) => {
        if (tok === 'owner-tok') {
          return {
            uid: ownerUid,
            email: 'owner@acme.test',
            name: 'Owner Admin',
            emailVerified: true,
            status: 'active',
            role: 'company_admin',
            companyId: wsId,
          };
        }
        if (tok === 'staff1-tok') {
          return {
            uid: staffUid,
            email: 'staff1@acme.test',
            name: 'Staff One',
            emailVerified: true,
            status: 'active',
            role: 'company_staff',
            companyId: wsId,
          };
        }
        if (tok === 'staff2-tok') {
          return {
            uid: staff2Uid,
            email: 'staff2@acme.test',
            name: 'Staff Two',
            emailVerified: true,
            status: 'active',
            role: 'company_staff',
            companyId: wsId,
          };
        }
        return null;
      },
      checkWorkspaceMember: async (targetWs, uid) => {
        if (targetWs !== wsId) return 'none';
        if (uid === ownerUid) return 'owner';
        if (uid === staffUid || uid === staff2Uid) return 'active';
        return 'none';
      },
    });

    // 1. Upload validation rejects unsupported file format cleanly (no ReferenceError!)
    const badRes = await request(app)
      .post(`/api/byos/${wsId}/drive/upload?subfolder=attachments&category=attachment`)
      .set('Authorization', 'Bearer staff1-tok')
      .set('Content-Type', 'application/octet-stream')
      .set('x-attachment-filename', 'malware.exe')
      .set('x-attachment-mime', 'application/octet-stream')
      .send(Buffer.from('MZ'));
    expect(badRes.status).toBe(400);
    expect(badRes.body.code).toBe('UNSUPPORTED_FORMAT');

    // 2. Valid Stage 2 upload commits fileLinks with real seqNo > 0 and publishes SSE op
    const pdfBytes = Buffer.from('%PDF-1.4\nhello stage 2');
    const upRes = await request(app)
      .post(`/api/byos/${wsId}/drive/upload?subfolder=attachments&category=attachment`)
      .set('Authorization', 'Bearer staff1-tok')
      .set('Content-Type', 'application/octet-stream')
      .set('x-attachment-filename', 'quote.pdf')
      .set('x-attachment-mime', 'application/pdf')
      .set('x-attachment-id', 'att_quote_1')
      .set('x-linked-entity-type', 'deal')
      .set('x-linked-entity-id', 'deal_99')
      .send(pdfBytes);
    expect(upRes.status).toBe(201);
    expect(upRes.body.fileLink.byosStage).toBe(2);
    expect(upRes.body.fileLink.driveFileId).toBeTruthy();
    expect(upRes.body.fileLink.sourceCategory).toBe('attachment');
    const driveFileId = String(upRes.body.fileLink.driveFileId);
    const regFile = await driveIdentityRegistry.getCanonicalFile(driveFileId);
    expect(regFile?.driveFileId).toBe(driveFileId);
    expect(regFile?.workspaceId).toBe(wsId);

    const fileLinkHead = await syncHub.getRecordByKey(wsId, 'fileLinks', driveFileId);
    expect(fileLinkHead).not.toBeNull();
    expect(fileLinkHead?.currentRevision).toBe(1);
    const sseUploadOp = publishedOps.find(
      (o) => o.module === 'fileLinks' && o.recordId === driveFileId && o.opType === 'create'
    );
    expect(sseUploadOp?.seqNo).toBeGreaterThan(0);

    // 3. Deduplicated re-upload does NOT create a duplicate sync op
    const opsCountBeforeDedup = (await syncHub.listOperationsSince(wsId, 0, 500)).length;
    const dupRes = await request(app)
      .post(`/api/byos/${wsId}/drive/upload?subfolder=attachments&category=attachment`)
      .set('Authorization', 'Bearer staff1-tok')
      .set('Content-Type', 'application/octet-stream')
      .set('x-attachment-filename', 'quote.pdf')
      .set('x-attachment-mime', 'application/pdf')
      .send(pdfBytes);
    expect(dupRes.status).toBe(201);
    expect(dupRes.body.deduplicated).toBe(true);
    expect((await syncHub.listOperationsSince(wsId, 0, 500)).length).toBe(opsCountBeforeDedup);

    // 4. Cross-member access denied on PATCH; owner cannot reassign ownership
    const crossPatch = await request(app)
      .patch(`/api/byos/${wsId}/drive/files/${driveFileId}`)
      .set('Authorization', 'Bearer staff2-tok')
      .send({ linkedEntityType: 'contact', linkedEntityId: 'c_1' });
    expect(crossPatch.status).toBe(403);

    const staffReassign = await request(app)
      .patch(`/api/byos/${wsId}/drive/files/${driveFileId}`)
      .set('Authorization', 'Bearer staff1-tok')
      .send({ ownerId: staff2Uid, ownerName: 'Staff Two' });
    expect(staffReassign.status).toBe(403);

    // 5. Admin reassigns ownership -> syncs BOTH fileLinks and workspace_drive_files.owner_uid
    const adminReassign = await request(app)
      .patch(`/api/byos/${wsId}/drive/files/${driveFileId}`)
      .set('Authorization', 'Bearer owner-tok')
      .send({
        ownerId: staff2Uid,
        ownerName: 'Staff Two',
        linkedEntityType: 'contact',
        linkedEntityId: 'c_42',
      });
    expect(adminReassign.status).toBe(200);
    expect(adminReassign.body.fileLink.byosStage).toBe(2);
    expect(adminReassign.body.fileLink.driveFileId).toBe(driveFileId);
    expect(adminReassign.body.fileLink.ownerId).toBe(staff2Uid);
    expect(adminReassign.body.fileLink.uploadedByUid).toBe(staffUid);

    const updatedFileMeta = await repo.getDriveFileById(wsId, driveFileId);
    expect(updatedFileMeta?.ownerUid).toBe(staff2Uid);

    // 6. By default (VEYLO_DRIVE_ALLOW_CUSTOMER_DELETE unset/false), Drive DELETE is blocked
    const getProt = await request(app)
      .get(`/api/byos/${wsId}/drive/protection`)
      .set('Authorization', 'Bearer staff2-tok');
    expect(getProt.status).toBe(200);
    expect(getProt.body.effectiveAllowCustomerDelete).toBe(false);

    const blockedDelRes = await request(app)
      .delete(`/api/byos/${wsId}/drive/files/${driveFileId}`)
      .set('Authorization', 'Bearer staff2-tok');
    expect(blockedDelRes.status).toBe(403);
    expect(blockedDelRes.body.code).toBe('DRIVE_DELETE_DISABLED');
    const stillPresentHead = await syncHub.getRecordByKey(wsId, 'fileLinks', driveFileId);
    expect(stillPresentHead?.isDeleted).toBe(false);

    // Staff cannot modify workspace Google Drive Protection policy
    const staffPutProt = await request(app)
      .put(`/api/byos/${wsId}/drive/protection`)
      .set('Authorization', 'Bearer staff2-tok')
      .send({ allowCustomerDriveDelete: true });
    expect(staffPutProt.status).toBe(403);

    // Company Admin enables customer delete via persisted PG workspace override
    const adminPutProt = await request(app)
      .put(`/api/byos/${wsId}/drive/protection`)
      .set('Authorization', 'Bearer owner-tok')
      .send({ allowCustomerDriveDelete: true });
    expect(adminPutProt.status).toBe(200);
    expect(adminPutProt.body.effectiveAllowCustomerDelete).toBe(true);
    expect(adminPutProt.body.effectiveSource).toBe('workspace_override');

    // Now authorized delete removes Drive entry, commits delete op, and publishes SSE
    const delRes = await request(app)
      .delete(`/api/byos/${wsId}/drive/files/${driveFileId}`)
      .set('Authorization', 'Bearer staff2-tok');
    expect(delRes.status).toBe(200);
    const deletedHead = await syncHub.getRecordByKey(wsId, 'fileLinks', driveFileId);
    expect(deletedHead?.isDeleted).toBe(true);
    expect(
      publishedOps.some(
        (o) => o.module === 'fileLinks' && o.recordId === driveFileId && o.opType === 'delete'
      )
    ).toBe(true);

    // 7. Team Hub: custom role create/update + full merged teamSettings + assignment + attestation
    const roleCreate = await request(app)
      .post(`/api/workspaces/${wsId}/team/custom-roles`)
      .set('Authorization', 'Bearer owner-tok')
      .send({
        id: 'role_ae_1',
        name: 'Account Exec',
        permissions: ['create_contacts'],
      });
    expect(roleCreate.status).toBe(201);

    const roleUpdate = await request(app)
      .post(`/api/workspaces/${wsId}/team/custom-roles`)
      .set('Authorization', 'Bearer owner-tok')
      .send({
        id: 'role_ae_1',
        name: 'Senior Account Exec',
        permissions: ['create_contacts', 'export_reports'],
      });
    expect(roleUpdate.status).toBe(201);

    const roleHead = await syncHub.getRecordByKey(wsId, 'customRoles', 'role_ae_1');
    expect(roleHead?.currentRevision).toBe(2);
    expect(roleHead?.data.name).toBe('Senior Account Exec');

    const settingsPut = await request(app)
      .put(`/api/workspaces/${wsId}/team/settings`)
      .set('Authorization', 'Bearer owner-tok')
      .send({
        roundRobinEnabled: false,
        allowMemberShares: true,
        allowMemberTransfers: false,
      });
    expect(settingsPut.status).toBe(200);

    const settingsPatch = await request(app)
      .patch(`/api/workspaces/${wsId}/team/assignments/settings`)
      .set('Authorization', 'Bearer owner-tok')
      .send({ roundRobinEnabled: true });
    expect(settingsPatch.status).toBe(200);

    const settingsHead = await syncHub.getRecordByKey(wsId, 'teamSettings', 'team_settings');
    expect(settingsHead?.data.roundRobinEnabled).toBe(true);
    expect(settingsHead?.data.allowMemberShares).toBe(true);
    expect(settingsHead?.data.allowMemberTransfers).toBe(false);

    // Seed a contact so assignment updates its assigneeUid using currentRevision
    await syncHub.commitOperation({
      workspaceId: wsId,
      operationId: 'op_seed_contact_1',
      actorUid: ownerUid,
      actorName: 'Owner Admin',
      module: 'contacts',
      recordId: 'lead_1',
      opType: 'create',
      baseRevision: 0,
      payload: { id: 'lead_1', firstName: 'Jane', lastName: 'Doe', email: 'jane@example.com' },
    });

    const inviteRes = await request(app)
      .post(`/api/workspaces/${wsId}/team/invites`)
      .set('Authorization', 'Bearer owner-tok')
      .send({ email: 'staff1@acme.test' });
    expect(inviteRes.status).toBe(201);
    const redeemRes = await request(app)
      .post(`/api/workspaces/${wsId}/team/invites/redeem`)
      .set('Authorization', 'Bearer staff1-tok')
      .send({ code: inviteRes.body.invite.code, displayName: 'Staff One' });
    expect(redeemRes.status).toBe(200);

    const assignRes = await request(app)
      .post(`/api/workspaces/${wsId}/team/assignments`)
      .set('Authorization', 'Bearer owner-tok')
      .send({
        leadId: 'lead_1',
        leadName: 'Jane Doe',
        leadEmail: 'jane@example.com',
        mode: 'manager_selected',
        assigneeUid: staffUid,
      });
    expect(assignRes.status).toBe(201);
    const assignedContact = await syncHub.getRecordByKey(wsId, 'contacts', 'lead_1');
    expect(assignedContact?.data.assigneeUid).toBe(staffUid);
    expect(assignedContact?.currentRevision).toBe(2);

    const shareCreateRes = await request(app)
      .post(`/api/workspaces/${wsId}/team/shares`)
      .set('Authorization', 'Bearer owner-tok')
      .send({
        entityType: 'contact',
        entityId: 'lead_1',
        entityLabel: 'Jane Doe',
        scope: 'single',
        permission: 'view',
        recipientUids: [staffUid],
        recordPayload: { id: 'lead_1', firstName: 'Jane', lastName: 'Doe', email: 'jane@example.com' },
      });
    expect(shareCreateRes.status).toBe(201);
    const createdShareId = String(shareCreateRes.body.shares[0].id);

    const shareAcceptRes = await request(app)
      .post(`/api/workspaces/${wsId}/team/shares/${createdShareId}/action`)
      .set('Authorization', 'Bearer staff1-tok')
      .send({ action: 'accept' });
    expect(shareAcceptRes.status).toBe(200);
    const shareHead = await syncHub.getRecordByKey(wsId, 'teamShares', createdShareId);
    expect(shareHead?.currentRevision).toBe(2);
    expect(shareHead?.data.status).toBe('accepted');
    const sharedContactHead = await syncHub.getRecordByKey(wsId, 'contacts', 'lead_1');
    expect(sharedContactHead?.data.sharedWithUids).toContain(staffUid);
    expect(sharedContactHead?.currentRevision).toBe(3);

    const attestRes = await request(app)
      .post(`/api/workspaces/${wsId}/team/performance/attest`)
      .set('Authorization', 'Bearer staff1-tok')
      .send({
        closedWonValue: 1000,
        closedWonCount: 1,
        openPipelineValue: 2000,
        openDealsCount: 2,
        contactsCount: 5,
        activitiesCompletedCount: 3,
      });
    expect(attestRes.status).toBe(200);
    const allOps = await syncHub.listOperationsSince(wsId, 0, 500);
    const attestOp = allOps.find((o) => o.module === 'teamAttestations');
    expect(attestOp?.payload.ownerUid).toBe(staffUid);

    // 8. Public scheduler link + booking syncs bookingLinks bookingsCount AND creates Stage 2 CRM batch atomically
    const linkRes = await request(app)
      .post('/api/calendar/links')
      .set('Authorization', 'Bearer owner-tok')
      .set('x-workspace-id', wsId)
      .send({
        title: 'Discovery Call',
        durationMinutes: 30,
        timezone: 'UTC',
        availableDays: ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun'],
        startHour: 8,
        endHour: 20,
        createLeadDeal: true,
      });
    expect(linkRes.status).toBe(201);
    const publicToken = String(linkRes.body.link.publicToken);
    const linkId = String(linkRes.body.link.id);

    const patchLink = await request(app)
      .patch(`/api/calendar/links/${linkId}`)
      .set('Authorization', 'Bearer owner-tok')
      .set('x-workspace-id', wsId)
      .send({ title: 'Updated Discovery Call' });
    expect(patchLink.status).toBe(200);

    const linkHeadAfterPatch = await syncHub.getRecordByKey(wsId, 'bookingLinks', linkId);
    expect(linkHeadAfterPatch?.currentRevision).toBe(2);

    const bookDate = new Date(Date.now() + 2 * 24 * 60 * 60 * 1000);
    bookDate.setUTCHours(12, 0, 0, 0);
    const bookEnd = new Date(bookDate.getTime() + 30 * 60 * 1000);
    const bookRes = await request(app)
      .post(`/api/public/scheduler/${encodeURIComponent(publicToken)}/book`)
      .send({
        startIso: bookDate.toISOString(),
        endIso: bookEnd.toISOString(),
        guestName: 'Ada Lovelace',
        guestEmail: 'ada@analytical.test',
        guestCompany: 'Analytical Engines Ltd',
        timezone: 'UTC',
      });
    expect(bookRes.status).toBe(201);
    expect(bookRes.body.booking.crmSyncState).toBe('verified_byos');
    expect(bookRes.body.booking.linkedContactId).toBeTruthy();
    expect(bookRes.body.booking.linkedDealId).toBeTruthy();
    expect(bookRes.body.booking.linkedActivityId).toBeTruthy();

    const finalLinkHead = await syncHub.getRecordByKey(wsId, 'bookingLinks', linkId);
    expect(finalLinkHead?.data.bookingsCount).toBe(1);
    expect(finalLinkHead?.currentRevision).toBe(3);

    const bookedContact = await syncHub.getRecordByKey(
      wsId,
      'contacts',
      String(bookRes.body.booking.linkedContactId)
    );
    expect(bookedContact?.ownerUid).toBe(ownerUid);
    const bookedDeal = await syncHub.getRecordByKey(
      wsId,
      'deals',
      String(bookRes.body.booking.linkedDealId)
    );
    expect(bookedDeal?.ownerUid).toBe(ownerUid);
    const bookedActivity = await syncHub.getRecordByKey(
      wsId,
      'activities',
      String(bookRes.body.booking.linkedActivityId)
    );
    expect(bookedActivity?.ownerUid).toBe(ownerUid);
  });
});
