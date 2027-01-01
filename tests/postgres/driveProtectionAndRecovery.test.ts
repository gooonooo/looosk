import crypto from 'node:crypto';
import { PGlite } from '@electric-sql/pglite';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import {
  assertDriveDeleteAllowed,
  classifyDriveHttpStatus,
  classifyDriveResourceType,
  DRIVE_ALLOW_CUSTOMER_DELETE_ENV_KEY,
  DRIVE_PROTECTION_EXPLANATION,
  DriveDeleteProtectedError,
  inspectGoogleDrivePermissionCapabilities,
  PROTECTED_DRIVE_RESOURCE_TYPES,
  resolveDriveAllowCustomerDelete,
  resolveEffectiveDriveDeletePolicy,
} from '../../src/lib/driveProtectionPolicy.ts';
import { resolveStage2CacheEvictionEnabled } from '../../src/lib/drivePersistenceConfig.ts';
import { runPostgresSyncMigrations } from '../../src/lib/postgresMigrations.ts';
import { createPgliteExecutor, type PostgresExecutor } from '../../src/lib/postgresPool.ts';
import { createPostgresSyncHub } from '../../src/lib/postgresSyncHub.ts';
import { createFullServerCloudByosTransport } from '../../src/lib/serverByosBroker.ts';
import {
  createStage2DriveSyncEngine,
  Stage2DriveHttpError,
} from '../../src/lib/stage2DriveSyncEngine.ts';
import {
  createWorkspaceDriveProvisioner,
  WorkspaceDriveAccessError,
} from '../../src/lib/workspaceDriveProvisioner.ts';
import { WorkspaceDriveRepository } from '../../src/lib/workspaceDriveRepository.ts';

interface MockDriveNode {
  id: string;
  name: string;
  mimeType: string;
  parents: string[];
  appProperties: Record<string, string>;
  trashed: boolean;
  bytes?: Buffer;
}

const FOLDER_MIME = 'application/vnd.google-apps.folder';

function createInMemoryDriveFetch(
  nodes: Map<string, MockDriveNode>,
  options?: {
    overrideStatusById?: Map<string, number>;
    failUpload?: boolean;
    deletedIds?: string[];
  }
): typeof fetch {
  let seq = 1;
  return async (input, init) => {
    const url = String(input);
    const method = String(init?.method || 'GET').toUpperCase();

    // DELETE file
    const delMatch = url.match(/https:\/\/www\.googleapis\.com\/drive\/v3\/files\/([^?]+)/);
    if (delMatch && method === 'DELETE') {
      const id = decodeURIComponent(delMatch[1]);
      options?.deletedIds?.push(id);
      nodes.delete(id);
      return new Response(null, { status: 204 });
    }

    // List files
    if (url.startsWith('https://www.googleapis.com/drive/v3/files?') && method === 'GET') {
      const parsed = new URL(url);
      const q = parsed.searchParams.get('q') || '';
      const matched = Array.from(nodes.values()).filter((f) => {
        if (f.trashed) return false;
        if (/mimeType\s*=\s*'application\/vnd\.google-apps\.folder'/.test(q) && f.mimeType !== FOLDER_MIME) return false;
        if (/mimeType\s*!=\s*'application\/vnd\.google-apps\.folder'/.test(q) && f.mimeType === FOLDER_MIME) return false;
        const parentMatch = q.match(/'([^']+)' in parents/);
        if (parentMatch && !f.parents.includes(parentMatch[1])) return false;
        const nameMatch = q.match(/name\s*=\s*'([^']+)'/);
        if (nameMatch && f.name !== nameMatch[1]) return false;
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
            parents: f.parents,
            appProperties: f.appProperties,
            trashed: f.trashed,
            size: f.bytes ? String(f.bytes.byteLength) : undefined,
          })),
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } }
      );
    }

    // Get metadata or alt=media
    const getMatch = url.match(/^https:\/\/www\.googleapis\.com\/drive\/v3\/files\/([^?]+)(\?.*)?$/);
    if (getMatch && method === 'GET') {
      const id = decodeURIComponent(getMatch[1]);
      const override = options?.overrideStatusById?.get(id);
      if (override) {
        return new Response(JSON.stringify({ error: { code: override } }), {
          status: override,
          headers: { 'Content-Type': 'application/json' },
        });
      }
      const node = nodes.get(id);
      if (!node) {
        return new Response(JSON.stringify({ error: { code: 404, message: 'Not Found' } }), {
          status: 404,
          headers: { 'Content-Type': 'application/json' },
        });
      }
      if (url.includes('alt=media')) {
        return new Response(node.bytes ? new Uint8Array(node.bytes) : new Uint8Array(), {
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
          size: node.bytes ? String(node.bytes.byteLength) : undefined,
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } }
      );
    }

    // Create folder
    if (url.startsWith('https://www.googleapis.com/drive/v3/files') && method === 'POST') {
      const body = JSON.parse(String(init?.body || '{}')) as {
        name?: string;
        mimeType?: string;
        parents?: string[];
        appProperties?: Record<string, string>;
      };
      const id = `created_${seq++}_${body.name || 'node'}`;
      const node: MockDriveNode = {
        id,
        name: body.name || id,
        mimeType: body.mimeType || FOLDER_MIME,
        parents: body.parents || [],
        appProperties: body.appProperties || {},
        trashed: false,
      };
      nodes.set(id, node);
      return new Response(JSON.stringify(node), {
        status: 200,
        headers: { 'Content-Type': 'application/json' },
      });
    }

    // Multipart upload / patch
    if (url.startsWith('https://www.googleapis.com/upload/drive/v3/files')) {
      if (options?.failUpload) {
        return new Response(JSON.stringify({ error: { code: 500, message: 'Upload failed' } }), {
          status: 500,
          headers: { 'Content-Type': 'application/json' },
        });
      }
      const patchMatch = url.match(/\/upload\/drive\/v3\/files\/([^?]+)/);
      const rawBody = init?.body;
      let bytes = Buffer.alloc(0);
      let meta: {
        name?: string;
        mimeType?: string;
        parents?: string[];
        appProperties?: Record<string, string>;
      } = {};
      if (typeof rawBody === 'string' || Buffer.isBuffer(rawBody) || rawBody instanceof Uint8Array) {
        const buf = Buffer.isBuffer(rawBody) ? rawBody : Buffer.from(rawBody);
        const contentType = String(
          (init?.headers as Record<string, string> | undefined)?.['Content-Type'] ||
            (init?.headers as Record<string, string> | undefined)?.['content-type'] ||
            ''
        );
        const boundaryMatch = contentType.match(/boundary=([^;\s]+)/i);
        if (boundaryMatch) {
          const delim = Buffer.from(`--${boundaryMatch[1]}`);
          const parts: Buffer[] = [];
          let pos = buf.indexOf(delim);
          while (pos !== -1) {
            const next = buf.indexOf(delim, pos + delim.length);
            if (next === -1) break;
            let part = buf.subarray(pos + delim.length, next);
            if (part.subarray(0, 2).toString() === '\r\n') part = part.subarray(2);
            if (part.subarray(part.length - 2).toString() === '\r\n') {
              part = part.subarray(0, part.length - 2);
            }
            parts.push(part);
            pos = next;
          }
          if (parts.length >= 2) {
            const hdrEnd0 = parts[0].indexOf('\r\n\r\n');
            if (hdrEnd0 >= 0) {
              try {
                meta = JSON.parse(parts[0].subarray(hdrEnd0 + 4).toString('utf8'));
              } catch {
                // ignore
              }
            }
            const hdrEnd1 = parts[1].indexOf('\r\n\r\n');
            if (hdrEnd1 >= 0) {
              bytes = Buffer.from(parts[1].subarray(hdrEnd1 + 4));
            }
          }
        } else {
          bytes = Buffer.from(buf);
        }
      }
      const id = patchMatch
        ? decodeURIComponent(patchMatch[1])
        : `uploaded_${seq++}_${meta.name || 'file'}`;
      const existing = nodes.get(id);
      const node: MockDriveNode = {
        id,
        name: meta.name || existing?.name || id,
        mimeType: meta.mimeType || existing?.mimeType || 'application/octet-stream',
        parents: meta.parents || existing?.parents || [],
        appProperties: meta.appProperties || existing?.appProperties || {},
        trashed: false,
        bytes,
      };
      nodes.set(id, node);
      return new Response(
        JSON.stringify({
          id: node.id,
          name: node.name,
          mimeType: node.mimeType,
          parents: node.parents,
          appProperties: node.appProperties,
          size: String(bytes.byteLength),
          md5Checksum: crypto.createHash('md5').update(bytes).digest('hex'),
        }),
        { status: 200, headers: { 'Content-Type': 'application/json' } }
      );
    }

    return new Response(JSON.stringify({ error: `Unhandled mock URL: ${method} ${url}` }), {
      status: 500,
    });
  };
}

describe('Google Drive Protection, Customer Delete Permission & Automatic Folder Recovery', () => {
  let db: PGlite;
  let executor: PostgresExecutor;
  let repo: WorkspaceDriveRepository;

  beforeAll(async () => {
    db = new PGlite();
    executor = createPgliteExecutor(db);
    await runPostgresSyncMigrations(executor);
    repo = new WorkspaceDriveRepository(executor);
  });

  afterAll(async () => {
    await db.close();
  });

  beforeEach(() => {
    vi.restoreAllMocks();
  });

  it('strictly parses VEYLO_DRIVE_ALLOW_CUSTOMER_DELETE (unset, false, true, invalid)', () => {
    expect(resolveDriveAllowCustomerDelete({})).toEqual({
      allow: false,
      source: 'default',
      invalidEnvValue: false,
    });
    expect(resolveDriveAllowCustomerDelete({ [DRIVE_ALLOW_CUSTOMER_DELETE_ENV_KEY]: 'false' })).toEqual({
      allow: false,
      source: 'env',
      invalidEnvValue: false,
    });
    expect(resolveDriveAllowCustomerDelete({ [DRIVE_ALLOW_CUSTOMER_DELETE_ENV_KEY]: 'true' })).toEqual({
      allow: true,
      source: 'env',
      invalidEnvValue: false,
    });
    expect(resolveDriveAllowCustomerDelete({ [DRIVE_ALLOW_CUSTOMER_DELETE_ENV_KEY]: '  TRUE ' })).toEqual({
      allow: true,
      source: 'env',
      invalidEnvValue: false,
    });

    const warnSpy = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const infoSpy = vi.spyOn(console, 'info').mockImplementation(() => {});
    for (const bad of ['yes', '1', 'on', 'allow', 'true1', 'nope']) {
      const parsed = resolveDriveAllowCustomerDelete({ [DRIVE_ALLOW_CUSTOMER_DELETE_ENV_KEY]: bad });
      expect(parsed).toEqual({
        allow: false,
        source: 'invalid_env_fallback',
        invalidEnvValue: true,
      });
    }
    expect(infoSpy.mock.calls.some((c) => String(c[0]).includes('[stage2-drive-protection]'))).toBe(true);
    warnSpy.mockRestore();
    infoSpy.mockRestore();
  });

  it('resolves workspace overrides cleanly and preserves exact explanation text', () => {
    expect(DRIVE_PROTECTION_EXPLANATION).toBe(
      'When disabled, Veylo protects canonical CRM storage files and folders from deletion through the application. Your Google Drive account owner may still have the ability to delete their own files directly in Google Drive.'
    );

    expect(
      resolveEffectiveDriveDeletePolicy({
        workspaceOverride: false,
        env: { [DRIVE_ALLOW_CUSTOMER_DELETE_ENV_KEY]: 'true' },
      })
    ).toMatchObject({
      envDefaultAllowCustomerDelete: true,
      workspaceOverrideAllowCustomerDelete: false,
      effectiveAllowCustomerDelete: false,
      effectiveSource: 'workspace_override',
    });

    expect(
      resolveEffectiveDriveDeletePolicy({
        workspaceOverride: true,
        env: { [DRIVE_ALLOW_CUSTOMER_DELETE_ENV_KEY]: 'false' },
      })
    ).toMatchObject({
      envDefaultAllowCustomerDelete: false,
      workspaceOverrideAllowCustomerDelete: true,
      effectiveAllowCustomerDelete: true,
      effectiveSource: 'workspace_override',
    });

    expect(
      resolveEffectiveDriveDeletePolicy({
        workspaceOverride: null,
        env: { [DRIVE_ALLOW_CUSTOMER_DELETE_ENV_KEY]: 'true' },
      })
    ).toMatchObject({
      effectiveAllowCustomerDelete: true,
      effectiveSource: 'env',
    });
  });

  it('blocks customer deletes across all protected resources and allows internal rotation except lastRecoverableCopy', () => {
    const warnSpy = vi.spyOn(console, 'warn').mockImplementation(() => {});
    const infoSpy = vi.spyOn(console, 'info').mockImplementation(() => {});
    const disabledPolicy = resolveEffectiveDriveDeletePolicy({ env: {} });
    const enabledPolicy = resolveEffectiveDriveDeletePolicy({
      env: { [DRIVE_ALLOW_CUSTOMER_DELETE_ENV_KEY]: 'true' },
    });

    for (const resourceType of PROTECTED_DRIVE_RESOURCE_TYPES) {
      expect(() =>
        assertDriveDeleteAllowed({
          workspaceId: 'ws_prot_1',
          resourceType,
          resourceId: `res_${resourceType}`,
          operation: 'test_customer_delete',
          initiateKind: 'customer',
          policy: disabledPolicy,
        })
      ).toThrowError(DriveDeleteProtectedError);
    }

    expect(warnSpy.mock.calls.some((c) => String(c[0]).includes('[stage2-drive-delete-blocked]'))).toBe(true);

    // Internal rotation / atomic replace allowed when NOT last recoverable copy
    expect(() =>
      assertDriveDeleteAllowed({
        workspaceId: 'ws_prot_1',
        resourceType: 'parquet_snapshot',
        resourceId: 'old_snap',
        operation: 'snapshot_rotation',
        initiateKind: 'internal_rotation',
        policy: disabledPolicy,
        lastRecoverableCopy: false,
      })
    ).not.toThrow();

    expect(() =>
      assertDriveDeleteAllowed({
        workspaceId: 'ws_prot_1',
        resourceType: 'manifest',
        resourceId: 'old_manifest',
        operation: 'atomic_replace',
        initiateKind: 'internal_atomic_replace',
        policy: disabledPolicy,
      })
    ).not.toThrow();

    // Last recoverable copy is ALWAYS protected (even for internal or enabled customer delete)
    for (const initiateKind of ['customer', 'internal_rotation', 'internal_atomic_replace'] as const) {
      let caught: unknown;
      try {
        assertDriveDeleteAllowed({
          workspaceId: 'ws_prot_1',
          resourceType: 'parquet_snapshot',
          resourceId: 'only_copy',
          operation: 'attempt_last_copy_delete',
          initiateKind,
          policy: enabledPolicy,
          lastRecoverableCopy: true,
        });
      } catch (err) {
        caught = err;
      }
      expect(caught).toBeInstanceOf(DriveDeleteProtectedError);
      expect((caught as DriveDeleteProtectedError).status).toBe(409);
      expect((caught as DriveDeleteProtectedError).code).toBe('DRIVE_LAST_COPY_PROTECTED');
    }

    expect(classifyDriveResourceType({ filename: 'contacts_part_0007.parquet' })).toBe('parquet_snapshot');
    expect(classifyDriveResourceType({ filename: 'changes.jsonl' })).toBe('jsonl_journal');
    expect(classifyDriveResourceType({ filename: 'manifest.json' })).toBe('manifest');
    expect(classifyDriveResourceType({ filename: 'CRM', isFolder: true })).toBe('crm_folder');

    warnSpy.mockRestore();
    infoSpy.mockRestore();
  });

  it('blocks workspaceDriveProvisioner.deleteAuthorizedFile without calling Drive DELETE or removing PG mapping', async () => {
    const wsId = 'ws_del_guard_1';
    const uid = 'uid_admin_1';
    const fileId = 'drive_file_protected_1';
    const deletedIds: string[] = [];
    const nodes = new Map<string, MockDriveNode>([
      [
        fileId,
        {
          id: fileId,
          name: 'contract.pdf',
          mimeType: 'application/pdf',
          parents: ['folder_docs_1'],
          appProperties: { veyloWorkspaceId: wsId },
          trashed: false,
        },
      ],
    ]);

    await repo.upsertConnection({
      workspaceId: wsId,
      rootFolderId: 'root_1',
      workspaceRootFolderId: 'wsroot_1',
      membersFolderId: 'mem_1',
      connectionStatus: 'ready',
    });
    await repo.upsertMemberFolder({
      workspaceId: wsId,
      userId: uid,
      memberRole: 'company_admin',
      memberRootFolderId: 'mroot_1',
      crmFolderId: 'crm_1',
      documentsFolderId: 'folder_docs_1',
      provisionStatus: 'completed',
      accessStatus: 'active',
    });
    await repo.registerDriveFile({
      workspaceId: wsId,
      ownerUid: uid,
      driveFileId: fileId,
      parentFolderId: 'folder_docs_1',
      subfolderKind: 'documents',
      sourceCategory: 'crm_document',
      originalFilename: 'contract.pdf',
      contentType: 'application/pdf',
      sizeBytes: 128,
      isShared: false,
    });

    const provisionerBlocked = createWorkspaceDriveProvisioner({
      repository: repo,
      fetchImpl: createInMemoryDriveFetch(nodes, { deletedIds }),
      checkDeletePolicy: async () => resolveEffectiveDriveDeletePolicy({ workspaceOverride: false }),
    });

    await expect(
      provisionerBlocked.deleteAuthorizedFile({
        workspaceId: wsId,
        authenticatedUserId: uid,
        isWorkspaceAdmin: true,
        driveFileId: fileId,
        accessToken: 'tok_test',
      })
    ).rejects.toMatchObject({ status: 403, code: 'DRIVE_DELETE_DISABLED' });

    expect(deletedIds).toHaveLength(0);
    expect(await repo.getDriveFileById(wsId, fileId)).not.toBeNull();

    // When explicitly allowed, delete succeeds
    const provisionerAllowed = createWorkspaceDriveProvisioner({
      repository: repo,
      fetchImpl: createInMemoryDriveFetch(nodes, { deletedIds }),
      checkDeletePolicy: async () => resolveEffectiveDriveDeletePolicy({ workspaceOverride: true }),
    });
    const res = await provisionerAllowed.deleteAuthorizedFile({
      workspaceId: wsId,
      authenticatedUserId: uid,
      isWorkspaceAdmin: true,
      driveFileId: fileId,
      accessToken: 'tok_test',
    });
    expect(res.deleted).toBe(true);
    expect(deletedIds).toEqual([fileId]);
    expect(await repo.getDriveFileById(wsId, fileId)).toBeNull();
  });

  it('guards serverByosBroker transport deleteFile for Stage 2 canonical files and deleteBinaryFile for attachments while permitting Stage 1 orphan JSON cleanup', async () => {
    const wsId = 'ws_transport_guard';
    const deletedIds: string[] = [];
    const nodes = new Map<string, MockDriveNode>([
      ['root_t', { id: 'root_t', name: 'Veylo CRM', mimeType: FOLDER_MIME, parents: [], appProperties: { veyloWorkspaceId: wsId }, trashed: false }],
      ['f_manifest', { id: 'f_manifest', name: 'manifest.json', mimeType: 'application/json', parents: ['root_t'], appProperties: {}, trashed: false, bytes: Buffer.from('{}') }],
      ['f_attach', { id: 'f_attach', name: 'quote.pdf', mimeType: 'application/pdf', parents: ['root_t'], appProperties: {}, trashed: false, bytes: Buffer.from('pdf') }],
      ['f_orphan', { id: 'f_orphan', name: 'contacts_old.json', mimeType: 'application/json', parents: ['col_t'], appProperties: {}, trashed: false, bytes: Buffer.from('{}') }],
      ['col_t', { id: 'col_t', name: 'collections', mimeType: FOLDER_MIME, parents: ['root_t'], appProperties: {}, trashed: false }],
    ]);

    const transport = createFullServerCloudByosTransport({
      workspaceId: wsId,
      provider: 'google-drive',
      accessToken: 'tok_test',
      fetchImpl: createInMemoryDriveFetch(nodes, { deletedIds }),
      stage2RootFolderId: 'root_t',
      checkDeletePolicy: async () => resolveEffectiveDriveDeletePolicy({ workspaceOverride: false }),
    });

    await expect(transport.deleteFile('manifest.json')).rejects.toMatchObject({
      status: 403,
      code: 'DRIVE_DELETE_DISABLED',
    });
    await expect(transport.deleteFile('snapshots/contacts_001.parquet')).rejects.toMatchObject({
      status: 403,
      code: 'DRIVE_DELETE_DISABLED',
    });
    await expect(
      transport.deleteBinaryFile({ externalId: 'f_attach', relativePath: 'attachments/quote.pdf' })
    ).rejects.toMatchObject({
      status: 403,
      code: 'DRIVE_DELETE_DISABLED',
    });
    expect(deletedIds).toHaveLength(0);

    // Stage 1 internal orphan JSON cleanup remains unblocked (Stage 1 transport resolves nested collections/)
    const stage1Transport = createFullServerCloudByosTransport({
      workspaceId: wsId,
      provider: 'google-drive',
      accessToken: 'tok_test',
      fetchImpl: createInMemoryDriveFetch(nodes, { deletedIds }),
      hierarchyMode: 'legacy_three_level',
      checkDeletePolicy: async () => resolveEffectiveDriveDeletePolicy({ workspaceOverride: false }),
    });
    nodes.set('ws_legacy', {
      id: 'ws_legacy',
      name: `ws_${wsId}`,
      mimeType: FOLDER_MIME,
      parents: ['root_t'],
      appProperties: { veyloWorkspaceId: wsId },
      trashed: false,
    });
    nodes.set('col_t', {
      id: 'col_t',
      name: 'collections',
      mimeType: FOLDER_MIME,
      parents: ['ws_legacy'],
      appProperties: {},
      trashed: false,
    });
    await stage1Transport.deleteFile('collections/contacts_old.json');
    expect(deletedIds).toEqual(['f_orphan']);
  });

  it('distinguishes 401/403/429 from 404 missing folders during verification and repair', async () => {
    expect(classifyDriveHttpStatus(404)).toBe('missing');
    expect(classifyDriveHttpStatus(401)).toBe('auth_expired');
    expect(classifyDriveHttpStatus(403)).toBe('permission_denied');
    expect(classifyDriveHttpStatus(429)).toBe('rate_limited');
    expect(classifyDriveHttpStatus(503)).toBe('network_or_transient');

    const wsId = 'ws_http_class';
    const uid = 'uid_http_admin';
    await repo.upsertConnection({
      workspaceId: wsId,
      rootFolderId: 'root_http',
      workspaceRootFolderId: 'wsroot_http',
      membersFolderId: 'mem_http',
      connectionStatus: 'ready',
    });
    await repo.upsertMemberFolder({
      workspaceId: wsId,
      userId: uid,
      memberRole: 'company_admin',
      memberRootFolderId: 'mroot_http',
      crmFolderId: 'crm_http',
      provisionStatus: 'completed',
      accessStatus: 'active',
    });

    for (const [status, expectedCode] of [
      [403, 'DRIVE_PERMISSION_DENIED'],
      [429, 'DRIVE_RATE_LIMITED'],
      [401, 'DRIVE_RECONNECT_REQUIRED'],
    ] as const) {
      const nodes = new Map<string, MockDriveNode>([
        ['root_http', { id: 'root_http', name: 'Veylo CRM', mimeType: FOLDER_MIME, parents: [], appProperties: {}, trashed: false }],
        ['wsroot_http', { id: 'wsroot_http', name: `Workspace_${wsId}`, mimeType: FOLDER_MIME, parents: ['root_http'], appProperties: {}, trashed: false }],
        ['mem_http', { id: 'mem_http', name: 'Members', mimeType: FOLDER_MIME, parents: ['wsroot_http'], appProperties: {}, trashed: false }],
      ]);
      const override = new Map<string, number>([['root_http', status]]);
      const provisioner = createWorkspaceDriveProvisioner({
        repository: repo,
        fetchImpl: createInMemoryDriveFetch(nodes, { overrideStatusById: override }),
      });

      await expect(
        provisioner.repairWorkspaceFolders({ workspaceId: wsId, accessToken: 'tok_test' })
      ).rejects.toMatchObject({ status, code: expectedCode });

      // Sanity: WorkspaceDriveAccessError carries the exact HTTP status
      expect(new WorkspaceDriveAccessError(status, expectedCode, 'err').status).toBe(status);
    }
  });

  it('automatically recovers missing canonical workspace, Members, member, CRM, collection, snapshots, and journal folders without duplicates and preserves missing-root fail-closed safety', async () => {
    const wsId = 'ws_auto_repair';
    const uid = 'uid_repair_admin';
    const infoSpy = vi.spyOn(console, 'info').mockImplementation(() => {});
    const warnSpy = vi.spyOn(console, 'warn').mockImplementation(() => {});

    const syncHub = createPostgresSyncHub(executor);
    await repo.upsertConnection({
      workspaceId: wsId,
      rootFolderId: 'root_rep',
      workspaceRootFolderId: 'wsroot_rep_deleted',
      membersFolderId: 'mem_rep_deleted',
      connectionStatus: 'ready',
    });
    await repo.upsertMemberFolder({
      workspaceId: wsId,
      userId: uid,
      memberRole: 'company_admin',
      memberRootFolderId: 'mroot_rep_deleted',
      crmFolderId: 'crm_rep_deleted',
      provisionStatus: 'completed',
      accessStatus: 'active',
    });

    // Seed a real PostgreSQL contact
    await syncHub.commitOperation({
      workspaceId: wsId,
      operationId: 'op_seed_rep_1',
      actorUid: uid,
      actorName: 'Admin',
      module: 'contacts',
      recordId: 'c_rep_1',
      opType: 'create',
      baseRevision: 0,
      payload: { id: 'c_rep_1', firstName: 'Ada', lastName: 'Lovelace', email: 'ada@example.test', ownerId: uid },
    });

    // Drive has ONLY the canonical top-level root — workspace container, Members, member, CRM, collection, snapshots, journal are ALL 404!
    const nodes = new Map<string, MockDriveNode>([
      [
        'root_rep',
        {
          id: 'root_rep',
          name: 'Veylo CRM',
          mimeType: FOLDER_MIME,
          parents: [],
          appProperties: { veyloWorkspaceId: wsId },
          trashed: false,
        },
      ],
    ]);

    const engine = createStage2DriveSyncEngine({
      executor,
      repository: repo,
      syncHub,
      fetchImpl: createInMemoryDriveFetch(nodes),
      getAccessToken: async () => ({ accessToken: 'tok_test', email: 'admin@example.test' }),
    });

    const syncRes = await engine.syncWorkspaceNow({ workspaceId: wsId, force: true });
    expect(syncRes.synced).toBe(true);
    expect(syncRes.collectionsUpdated).toContain(`${uid}:contacts`);
    expect((syncRes.repairedFolders ?? []).length).toBeGreaterThanOrEqual(2);

    // No duplicate Workspace_<wsId> or Members folders
    const wsFolders = Array.from(nodes.values()).filter((n) => n.name === `Workspace_${wsId}` && n.mimeType === FOLDER_MIME);
    const memFolders = Array.from(nodes.values()).filter((n) => n.name === 'Members' && n.mimeType === FOLDER_MIME);
    const crmFolders = Array.from(nodes.values()).filter((n) => n.name === 'CRM' && n.mimeType === FOLDER_MIME);
    expect(wsFolders).toHaveLength(1);
    expect(memFolders).toHaveLength(1);
    expect(crmFolders).toHaveLength(1);

    const updatedConn = await repo.getConnection(wsId);
    expect(updatedConn?.workspaceRootFolderId).toBe(wsFolders[0].id);
    expect(updatedConn?.membersFolderId).toBe(memFolders[0].id);

    // Running force sync again does NOT create duplicate folders
    const nodeCountAfterFirst = nodes.size;
    const syncRes2 = await engine.syncWorkspaceNow({ workspaceId: wsId, force: true });
    expect(syncRes2.synced).toBe(true);
    expect(nodes.size).toBe(nodeCountAfterFirst);

    // Audit tags emitted
    const allLogs = [...infoSpy.mock.calls, ...warnSpy.mock.calls].map((c) => String(c[0]));
    expect(allLogs.some((l) => l.includes('[stage2-drive-folder-missing]'))).toBe(true);
    expect(allLogs.some((l) => l.includes('[stage2-drive-folder-repaired]'))).toBe(true);

    // Delete a Parquet snapshot file (simulate 404) -> rebuild from PG verified
    const colSync = (await repo.listCollectionSyncsForWorkspace(wsId)).find((c) => c.collectionName === 'contacts');
    expect(colSync?.latestSnapshotFileId).toBeTruthy();
    nodes.delete(colSync!.latestSnapshotFileId!);

    const rebuildRes = await engine.syncWorkspaceNow({ workspaceId: wsId, force: true });
    expect(rebuildRes, JSON.stringify(rebuildRes)).toMatchObject({ synced: true });
    const logsAfterRebuild = [...infoSpy.mock.calls, ...warnSpy.mock.calls].map((c) => String(c[0]));
    expect(logsAfterRebuild.some((l) => l.includes('[stage2-drive-file-missing]'))).toBe(true);
    expect(logsAfterRebuild.some((l) => l.includes('[stage2-drive-recovery]'))).toBe(true);

    // Missing top-level canonical root MUST stay fail-closed (never silently create a second Veylo CRM root!)
    nodes.delete('root_rep');
    const missingRootRes = await engine.syncWorkspaceNow({ workspaceId: wsId, force: true });
    expect(missingRootRes.synced).toBe(false);
    expect(missingRootRes.errorCode).toBe('DRIVE_FOLDER_REPAIR_REQUIRED');
    const extraRoots = Array.from(nodes.values()).filter((n) => n.name === 'Veylo CRM');
    expect(extraRoots).toHaveLength(0);

    infoSpy.mockRestore();
    warnSpy.mockRestore();
  });

  it('never advances watermark or allows cache eviction when upload fails, and keeps CRM soft-delete working', async () => {
    expect(resolveStage2CacheEvictionEnabled({})).toBe(false);

    const wsId = 'ws_fail_upload';
    const uid = 'uid_fail_admin';
    const syncHub = createPostgresSyncHub(executor);

    await repo.upsertConnection({
      workspaceId: wsId,
      rootFolderId: 'root_fu',
      workspaceRootFolderId: 'root_fu',
      membersFolderId: 'root_fu',
      connectionStatus: 'ready',
    });
    await repo.upsertMemberFolder({
      workspaceId: wsId,
      userId: uid,
      memberRole: 'company_admin',
      memberRootFolderId: 'mroot_fu',
      crmFolderId: 'crm_fu',
      provisionStatus: 'completed',
      accessStatus: 'active',
    });

    await syncHub.commitOperation({
      workspaceId: wsId,
      operationId: 'op_fu_1',
      actorUid: uid,
      actorName: 'Admin',
      module: 'contacts',
      recordId: 'c_fu_1',
      opType: 'create',
      baseRevision: 0,
      payload: { id: 'c_fu_1', firstName: 'Grace', lastName: 'Hopper', ownerId: uid },
    });

    // Soft-delete / Recycle Bin works independently of Drive delete protection
    const softDel = await syncHub.commitOperation({
      workspaceId: wsId,
      operationId: 'op_fu_del',
      actorUid: uid,
      actorName: 'Admin',
      module: 'contacts',
      recordId: 'c_fu_1',
      opType: 'delete',
      baseRevision: 1,
      payload: { id: 'c_fu_1', deletedAt: new Date().toISOString() },
    });
    expect(softDel.status).toBe('accepted');

    const nodes = new Map<string, MockDriveNode>([
      ['root_fu', { id: 'root_fu', name: 'Veylo CRM', mimeType: FOLDER_MIME, parents: [], appProperties: { veyloWorkspaceId: wsId }, trashed: false }],
      ['mroot_fu', { id: 'mroot_fu', name: `Admin_${uid}`, mimeType: FOLDER_MIME, parents: ['root_fu'], appProperties: { veyloWorkspaceId: wsId, veyloUserId: uid, veyloNodeKey: `member:${uid}` }, trashed: false }],
      ['crm_fu', { id: 'crm_fu', name: 'CRM', mimeType: FOLDER_MIME, parents: ['mroot_fu'], appProperties: { veyloWorkspaceId: wsId, veyloUserId: uid, veyloNodeKey: `member:${uid}:crm` }, trashed: false }],
    ]);

    const engine = createStage2DriveSyncEngine({
      executor,
      repository: repo,
      syncHub,
      fetchImpl: createInMemoryDriveFetch(nodes, { failUpload: true }),
      getAccessToken: async () => ({ accessToken: 'tok_test', email: 'admin@example.test' }),
    });

    const res = await engine.syncWorkspaceNow({ workspaceId: wsId, force: true });
    expect(res.synced).toBe(false);
    expect(res.lastSyncedSeqNo).toBe(0);

    // Stage2DriveHttpError preserves kind cleanly
    const rateErr = new Stage2DriveHttpError(429, 'rate_limited', 'limit');
    expect(rateErr.kind).toBe('rate_limited');
  });

  it('accurately inspects Google Drive native permission capabilities for My Drive vs Shared Drive', async () => {
    const myDriveRes = await inspectGoogleDrivePermissionCapabilities({
      accessToken: 'tok',
      folderId: 'f1',
      effectiveAllowCustomerDelete: false,
      fetchImpl: async () =>
        new Response(
          JSON.stringify({ id: 'f1', name: 'Veylo CRM', ownedByMe: true, capabilities: { canDelete: true, canTrash: true } }),
          { status: 200 }
        ),
    });
    expect(myDriveRes.storageKind).toBe('my_drive');
    expect(myDriveRes.veyloDeletionBlocked).toBe(true);
    expect(myDriveRes.ownerCanDeleteDirectly).toBe(true);
    expect(myDriveRes.nativeDeleteRestrictionAvailable).toBe(false);

    const sharedManagerRes = await inspectGoogleDrivePermissionCapabilities({
      accessToken: 'tok',
      folderId: 'f2',
      effectiveAllowCustomerDelete: false,
      fetchImpl: async () =>
        new Response(
          JSON.stringify({
            id: 'f2',
            driveId: 'sd_1',
            capabilities: { canDelete: true, canTrash: true, canDeleteChildren: true },
          }),
          { status: 200 }
        ),
    });
    expect(sharedManagerRes.storageKind).toBe('shared_drive');
    expect(sharedManagerRes.nativeDeleteRestrictionAvailable).toBe(true);
    expect(sharedManagerRes.requiresCustomerAction).toBe(true);

    const sharedContributorRes = await inspectGoogleDrivePermissionCapabilities({
      accessToken: 'tok',
      folderId: 'f3',
      effectiveAllowCustomerDelete: false,
      fetchImpl: async () =>
        new Response(
          JSON.stringify({
            id: 'f3',
            driveId: 'sd_1',
            capabilities: { canDelete: false, canTrash: false, canDeleteChildren: false },
          }),
          { status: 200 }
        ),
    });
    expect(sharedContributorRes.storageKind).toBe('shared_drive');
    expect(sharedContributorRes.ownerCanDeleteDirectly).toBe(false);
    expect(sharedContributorRes.requiresCustomerAction).toBe(false);
  });
});
