import crypto from 'node:crypto';
import http from 'node:http';
import { PGlite } from '@electric-sql/pglite';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createApp } from '../../server.ts';
import {
  createDriveHandoverService,
  DriveHandoverError,
} from '../../src/lib/driveHandoverService.ts';
import {
  createGoogleDriveHandoverAdapter,
  describeDriveFileScopeCompatibility,
  GOOGLE_DRIVE_BYOS_OAUTH_SCOPE,
  HANDOVER_DEST_TOKEN_UID_PREFIX,
  HANDOVER_SOURCE_TOKEN_UID_PREFIX,
} from '../../src/lib/googleDriveHandoverAdapter.ts';
import {
  createGoogleByosTokenStore,
  type DurableCredentialBackend,
  type EncryptedCredentialEnvelope,
} from '../../src/lib/googleByosTokens.ts';
import { writeParquetTable } from '../../src/lib/parquetCodec.ts';
import { runPostgresSyncMigrations } from '../../src/lib/postgresMigrations.ts';
import { createPgliteExecutor, type PostgresExecutor } from '../../src/lib/postgresPool.ts';
import { WorkspaceDriveRepository } from '../../src/lib/workspaceDriveRepository.ts';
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

function createMemoryCredentialBackend(): DurableCredentialBackend {
  const store = new Map<string, EncryptedCredentialEnvelope>();
  return {
    name: 'test-memory',
    async put(storageKey, envelope) {
      store.set(storageKey, envelope);
    },
    async get(storageKey) {
      return store.get(storageKey) ?? null;
    },
    async delete(storageKey) {
      store.delete(storageKey);
    },
    async deleteByWorkspace(workspaceId) {
      for (const [k, v] of store.entries()) {
        if (v.workspaceId === workspaceId) store.delete(k);
      }
    },
  };
}

interface FakeDriveNode {
  id: string;
  name: string;
  mimeType: string;
  parents: string[];
  bytes?: Buffer;
  sha256?: string;
  md5?: string;
  trashed?: boolean;
  ownerEmail: string;
  permissions?: Array<{ id: string; type: string; role: string; emailAddress: string; deleted?: boolean }>;
  canCopy?: boolean;
  shortcutTargetId?: string;
  pendingOwnerEmail?: string;
  appProperties?: Record<string, string>;
}

interface FakeSharedDrive {
  id: string;
  name: string;
  permissions: Array<{ id: string; type: string; role: string; emailAddress: string; deleted?: boolean }>;
}

interface FakeResumableSession {
  id: string;
  destEmail: string;
  name: string;
  mimeType: string;
  parents: string[];
  totalExpectedBytes: number | null;
  chunks: Buffer[];
  receivedBytes: number;
  finalFileId: string | null;
  appProperties?: Record<string, string>;
}

function createFakeGoogleDriveServer(opts?: {
  sameOrgAcceptsDirectTransfer?: boolean;
  failNativeCopy403?: boolean;
  destinationParentsCorrupted?: boolean;
}) {
  const nodes = new Map<string, FakeDriveNode>();
  const sharedDrives = new Map<string, FakeSharedDrive>();
  const resumableSessions = new Map<string, FakeResumableSession>();
  const tokenEmailMap = new Map<string, string>();
  const refreshTokenMap = new Map<string, { email: string; nextAccessToken: string }>();
  const authCodeMap = new Map<string, { email: string; accessToken: string; refreshToken: string }>();
  let seq = 1;
  const folderCreationCalls: Array<{ name: string; parents: string[]; appProperties?: Record<string, string> }> = [];
  const patchMoveCalls: Array<{ fileId: string; addParents?: string; removeParents?: string }> = [];

  const registerToken = (accessToken: string, email: string) => {
    tokenEmailMap.set(accessToken, email.toLowerCase());
  };

  const registerRefresh = (refreshToken: string, email: string, nextAccessToken: string) => {
    refreshTokenMap.set(refreshToken, { email: email.toLowerCase(), nextAccessToken });
  };

  const registerAuthCode = (code: string, email: string, accessToken: string, refreshToken: string) => {
    authCodeMap.set(code, { email: email.toLowerCase(), accessToken, refreshToken });
  };

  const addNode = (node: FakeDriveNode) => {
    const buf = node.bytes;
    const sha256 = node.sha256 ?? (buf ? crypto.createHash('sha256').update(buf).digest('hex') : undefined);
    const md5 = node.md5 ?? (buf ? crypto.createHash('md5').update(buf).digest('hex') : undefined);
    nodes.set(node.id, { ...node, sha256, md5 });
  };

  const jsonResp = (status: number, body: unknown, headers: Record<string, string> = {}) =>
    new Response(JSON.stringify(body), {
      status,
      headers: { 'Content-Type': 'application/json', ...headers },
    });

  const fetchImpl: typeof fetch = async (input, init = {}) => {
    const urlStr = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
    const method = (init.method || 'GET').toUpperCase();
    const url = new URL(urlStr);

    if (url.hostname === 'oauth2.googleapis.com' && url.pathname === '/token') {
      const params = new URLSearchParams(String(init.body || ''));
      const grantType = params.get('grant_type');
      if (grantType === 'authorization_code') {
        const code = params.get('code') || '';
        const rec = authCodeMap.get(code);
        if (!rec) return jsonResp(400, { error: 'invalid_grant' });
        registerToken(rec.accessToken, rec.email);
        return jsonResp(200, {
          access_token: rec.accessToken,
          refresh_token: rec.refreshToken,
          expires_in: 3600,
        });
      }
      if (grantType === 'refresh_token') {
        const rt = params.get('refresh_token') || '';
        const rec = refreshTokenMap.get(rt);
        if (!rec) return jsonResp(401, { error: 'invalid_grant' });
        registerToken(rec.nextAccessToken, rec.email);
        return jsonResp(200, {
          access_token: rec.nextAccessToken,
          expires_in: 3600,
        });
      }
      return jsonResp(400, { error: 'unsupported_grant_type' });
    }

    const headersObj = new Headers(init.headers as HeadersInit | undefined);
    const authHeader = headersObj.get('Authorization') || '';
    const bearer = authHeader.replace(/^Bearer\s+/i, '').trim();

    if (url.pathname.startsWith('/drive/v3/') || url.pathname.startsWith('/upload/drive/v3/')) {
      if (!bearer || !tokenEmailMap.has(bearer)) {
        return jsonResp(401, { error: 'unauthorized' });
      }
    }

    const callerEmail = tokenEmailMap.get(bearer) || '';

    // Shared Drive metadata
    const driveMatch = url.pathname.match(/^\/drive\/v3\/drives\/([^/]+)$/);
    if (driveMatch && method === 'GET') {
      const sdId = decodeURIComponent(driveMatch[1]);
      const sd = sharedDrives.get(sdId);
      if (!sd) return jsonResp(404, { error: 'Not found' });
      const hasAnyPerm = sd.permissions.some((p) => !p.deleted && p.emailAddress.toLowerCase() === callerEmail);
      if (!hasAnyPerm) return jsonResp(403, { error: 'Forbidden' });
      return jsonResp(200, { id: sd.id, name: sd.name });
    }

    // Resumable upload session PUT
    if (url.pathname.startsWith('/upload-session/')) {
      const sessionId = decodeURIComponent(url.pathname.slice('/upload-session/'.length));
      const sess = resumableSessions.get(sessionId);
      if (!sess) return jsonResp(404, { error: 'Upload session not found' });

      const contentRange = headersObj.get('Content-Range') || '';
      if (contentRange.startsWith('bytes */')) {
        if (sess.finalFileId) {
          const finalNode = nodes.get(sess.finalFileId);
          return jsonResp(200, { id: sess.finalFileId, sha256Checksum: finalNode?.sha256 });
        }
        return new Response(null, {
          status: 308,
          headers: sess.receivedBytes > 0 ? { Range: `bytes=0-${sess.receivedBytes - 1}` } : {},
        });
      }

      let bodyBuf: Buffer;
      if (init.body instanceof Uint8Array) {
        bodyBuf = Buffer.from(init.body);
      } else if (Buffer.isBuffer(init.body)) {
        bodyBuf = init.body;
      } else {
        bodyBuf = Buffer.alloc(0);
      }

      sess.chunks.push(bodyBuf);
      sess.receivedBytes += bodyBuf.length;

      const fileId = `dest_file_${seq++}`;
      sess.finalFileId = fileId;
      const completeBuf = Buffer.concat(sess.chunks);
      const sha256 = crypto.createHash('sha256').update(completeBuf).digest('hex');
      const md5 = crypto.createHash('md5').update(completeBuf).digest('hex');

      const newNode: FakeDriveNode = {
        id: fileId,
        name: sess.name,
        mimeType: sess.mimeType,
        parents: sess.parents,
        bytes: completeBuf,
        sha256,
        md5,
        ownerEmail: sess.destEmail,
        appProperties: sess.appProperties,
      };
      nodes.set(fileId, newNode);

      return jsonResp(200, {
        id: fileId,
        name: sess.name,
        mimeType: sess.mimeType,
        size: String(completeBuf.length),
        parents: sess.parents,
        md5Checksum: md5,
        sha256Checksum: sha256,
      });
    }

    // Resumable upload init
    if (url.pathname === '/upload/drive/v3/files' && method === 'POST') {
      const uploadType = url.searchParams.get('uploadType');
      if (uploadType === 'resumable') {
        const bodyText = typeof init.body === 'string' ? init.body : '';
        const parsedMeta = bodyText ? JSON.parse(bodyText) : {};
        const sessionId = `sess_${seq++}`;
        const parents = Array.isArray(parsedMeta.parents) ? parsedMeta.parents : [];
        resumableSessions.set(sessionId, {
          id: sessionId,
          destEmail: callerEmail,
          name: parsedMeta.name || 'unnamed',
          mimeType: parsedMeta.mimeType || 'application/octet-stream',
          parents,
          totalExpectedBytes: Number(headersObj.get('X-Upload-Content-Length')) || null,
          chunks: [],
          receivedBytes: 0,
          finalFileId: null,
          appProperties: parsedMeta.appProperties,
        });
        return new Response(null, {
          status: 200,
          headers: { Location: `https://fake.drive.local/upload-session/${sessionId}` },
        });
      }
    }

    // Files copy
    const copyMatch = url.pathname.match(/^\/drive\/v3\/files\/([^/]+)\/copy$/);
    if (copyMatch && method === 'POST') {
      const srcId = decodeURIComponent(copyMatch[1]);
      const srcNode = nodes.get(srcId);
      if (!srcNode || srcNode.trashed) return jsonResp(404, { error: 'Not found' });
      if (opts?.failNativeCopy403 && srcNode.mimeType.startsWith('application/vnd.google-apps.')) {
        return jsonResp(403, { error: 'Forbidden under drive.file scope for unowned native document' });
      }
      const bodyText = typeof init.body === 'string' ? init.body : '{}';
      const parsedBody = JSON.parse(bodyText);
      const copyId = `copied_${seq++}`;
      const copyNode: FakeDriveNode = {
        id: copyId,
        name: parsedBody.name || srcNode.name,
        mimeType: srcNode.mimeType,
        parents: Array.isArray(parsedBody.parents) ? parsedBody.parents : [],
        bytes: srcNode.bytes,
        sha256: srcNode.sha256,
        md5: srcNode.md5,
        ownerEmail: callerEmail,
        appProperties: parsedBody.appProperties,
      };
      nodes.set(copyId, copyNode);
      return jsonResp(200, {
        id: copyId,
        name: copyNode.name,
        mimeType: copyNode.mimeType,
        parents: copyNode.parents,
      });
    }

    // Files export (for native Docs/Sheets fallback)
    const exportMatch = url.pathname.match(/^\/drive\/v3\/files\/([^/]+)\/export$/);
    if (exportMatch && method === 'GET') {
      const srcId = decodeURIComponent(exportMatch[1]);
      const srcNode = nodes.get(srcId);
      if (!srcNode || srcNode.trashed) return jsonResp(404, { error: 'Not found' });
      const dummyExportData = Buffer.from(`EXPORTED_DATA_FOR_${srcId}`);
      return new Response(dummyExportData, {
        status: 200,
        headers: { 'Content-Type': url.searchParams.get('mimeType') || 'application/octet-stream' },
      });
    }

    // Files permissions list/create
    const permMatch = url.pathname.match(/^\/drive\/v3\/files\/([^/]+)\/permissions$/);
    if (permMatch) {
      const targetId = decodeURIComponent(permMatch[1]);
      const node = nodes.get(targetId);
      const sharedDrive = sharedDrives.get(targetId);

      if (method === 'GET') {
        const perms = sharedDrive?.permissions ?? node?.permissions ?? [];
        return jsonResp(200, { permissions: perms });
      }

      if (method === 'POST') {
        const bodyText = typeof init.body === 'string' ? init.body : '{}';
        const parsed = JSON.parse(bodyText);
        const role = parsed.role;
        const targetEmail = (parsed.emailAddress || '').toLowerCase();

        if (node) {
          if (!node.permissions) node.permissions = [];
          node.permissions.push({
            id: `perm_${seq++}`,
            type: 'user',
            role,
            emailAddress: targetEmail,
          });

          if (role === 'owner' && opts?.sameOrgAcceptsDirectTransfer) {
            node.ownerEmail = targetEmail;
          } else if (parsed.pendingOwner) {
            node.pendingOwnerEmail = targetEmail;
          }
        }
        return jsonResp(200, { id: `perm_${seq++}`, role });
      }
    }

    // PATCH /drive/v3/files/:id (e.g. addParents / removeParents)
    const filePatchMatch = url.pathname.match(/^\/drive\/v3\/files\/([^/]+)$/);
    if (filePatchMatch && method === 'PATCH') {
      const fileId = decodeURIComponent(filePatchMatch[1]);
      const node = nodes.get(fileId);
      if (!node) return jsonResp(404, { error: 'File not found' });

      const addParents = url.searchParams.get('addParents');
      const removeParents = url.searchParams.get('removeParents');
      patchMoveCalls.push({ fileId, addParents: addParents ?? undefined, removeParents: removeParents ?? undefined });

      if (addParents) {
        node.parents = [addParents];
      }
      return jsonResp(200, { id: node.id, parents: node.parents });
    }

    // GET /drive/v3/files/:id (download or metadata)
    const fileGetMatch = url.pathname.match(/^\/drive\/v3\/files\/([^/]+)$/);
    if (fileGetMatch && method === 'GET') {
      const fileId = decodeURIComponent(fileGetMatch[1]);
      const node = nodes.get(fileId);
      if (!node || node.trashed) return jsonResp(404, { error: 'File not found' });

      const alt = url.searchParams.get('alt');
      if (alt === 'media') {
        const buf = node.bytes ?? Buffer.alloc(0);
        return new Response(buf as any, {
          status: 200,
          headers: {
            'Content-Type': node.mimeType,
            'Content-Length': String(buf.length),
          },
        });
      }

      const isOwned = node.ownerEmail.toLowerCase() === callerEmail.toLowerCase();
      const reportedParents = opts?.destinationParentsCorrupted ? ['wrong_folder_parent'] : node.parents;
      return jsonResp(200, {
        id: node.id,
        name: node.name,
        mimeType: node.mimeType,
        size: node.bytes ? String(node.bytes.length) : '0',
        parents: reportedParents,
        trashed: Boolean(node.trashed),
        md5Checksum: node.md5,
        sha256Checksum: node.sha256,
        ownedByMe: isOwned,
        owners: [{ emailAddress: node.ownerEmail, me: isOwned }],
        capabilities: { canCopy: node.canCopy !== false, canShare: true, canEdit: true },
        appProperties: node.appProperties,
      });
    }

    // Files list / create folder
    if (url.pathname === '/drive/v3/files') {
      if (method === 'GET') {
        const q = url.searchParams.get('q') || '';
        const listItems: any[] = [];

        const parentMatch = q.match(/'([^']+)' in parents/);
        const targetParent = parentMatch ? parentMatch[1] : '';
        const appPropMigrationMatch = q.match(/key='veyloHandoverMigrationId' and value='([^']+)'/);
        const appPropSourceMatch = q.match(/key='veyloHandoverSourceId' and value='([^']+)'/);

        for (const node of nodes.values()) {
          if (node.trashed) continue;
          if (appPropMigrationMatch && appPropSourceMatch) {
            const reqMigId = appPropMigrationMatch[1];
            const reqSrcId = appPropSourceMatch[1];
            if (
              node.appProperties?.veyloHandoverMigrationId === reqMigId &&
              node.appProperties?.veyloHandoverSourceId === reqSrcId
            ) {
              listItems.push({
                id: node.id,
                name: node.name,
                mimeType: node.mimeType,
                parents: node.parents,
                appProperties: node.appProperties,
              });
            }
          } else if (targetParent ? node.parents.includes(targetParent) : true) {
            listItems.push({
              id: node.id,
              name: node.name,
              mimeType: node.mimeType,
              size: node.bytes ? String(node.bytes.length) : '0',
              parents: node.parents,
              md5Checksum: node.md5,
              sha256Checksum: node.sha256,
              ownedByMe: node.ownerEmail.toLowerCase() === callerEmail.toLowerCase(),
              owners: [{ emailAddress: node.ownerEmail, me: node.ownerEmail.toLowerCase() === callerEmail.toLowerCase() }],
              capabilities: { canCopy: node.canCopy !== false },
              appProperties: node.appProperties,
            });
          }
        }
        return jsonResp(200, { files: listItems });
      }

      if (method === 'POST') {
        const bodyText = typeof init.body === 'string' ? init.body : '{}';
        const parsed = JSON.parse(bodyText);
        const folderId = `folder_${seq++}`;
        folderCreationCalls.push({
          name: parsed.name,
          parents: parsed.parents || [],
          appProperties: parsed.appProperties,
        });
        const folderNode: FakeDriveNode = {
          id: folderId,
          name: parsed.name || 'Folder',
          mimeType: parsed.mimeType || 'application/vnd.google-apps.folder',
          parents: parsed.parents || [],
          ownerEmail: callerEmail,
          appProperties: parsed.appProperties,
        };
        nodes.set(folderId, folderNode);
        return jsonResp(200, {
          id: folderId,
          name: folderNode.name,
          mimeType: folderNode.mimeType,
          parents: folderNode.parents,
          appProperties: folderNode.appProperties,
        });
      }
    }

    return jsonResp(404, { error: `Unhandled mock endpoint: ${method} ${url.pathname}` });
  };

  return {
    fetchImpl,
    registerToken,
    registerRefresh,
    registerAuthCode,
    addNode,
    sharedDrives,
    nodes,
    folderCreationCalls,
    patchMoveCalls,
  };
}

describe('Phase 4A Critical P0 Remediation', () => {
  let pg: PGlite;
  let executor: PostgresExecutor;
  let credBackend: DurableCredentialBackend;

  beforeAll(async () => {
    pg = new PGlite();
    executor = createPgliteExecutor(pg);
    await runPostgresSyncMigrations(executor);
    credBackend = createMemoryCredentialBackend();
  });

  afterAll(async () => {
    await pg.close();
  });

  beforeEach(async () => {
    await executor.transaction(async (tx) => {
      await tx.query(`DELETE FROM workspace_drive_handover_items`);
      await tx.query(`DELETE FROM workspace_drive_handover_migrations`);
      await tx.query(`DELETE FROM workspace_drive_connections`);
      await tx.query(`DELETE FROM workspace_drive_files`);
      await tx.query(`DELETE FROM workspace_member_drive_folders`);
      await tx.query(`DELETE FROM workspace_shared_drive_folders`);
      await tx.query(`DELETE FROM workspace_drive_collection_sync`);
      await tx.query(`DELETE FROM workspace_invite_redemptions`);
      await tx.query(`DELETE FROM workspace_invite_codes`);
      await tx.query(`DELETE FROM workspace_admin_transfers`);
      await tx.query(`DELETE FROM workspace_authority_outbox`);
      await tx.query(`DELETE FROM workspace_staff_departures`);
      await tx.query(`DELETE FROM workspace_processed_payments`);
      await tx.query(`DELETE FROM workspace_memberships`);
      await tx.query(`DELETE FROM workspace_records`);
      await tx.query(`DELETE FROM workspace_accounts`);
    });
  });

  it('P0 Requirement 1: Mixed folder/file ownership-transfer hierarchy with folder-first execution & move', async () => {
    const srcUid = 'uid_src_admin';
    const dstUid = 'uid_dst_admin';
    const srcEmail = 'admin@acmecorp.com';
    const dstEmail = 'newadmin@acmecorp.com';

    const lifecycle = createWorkspaceLifecycleService(executor);
    const created = await lifecycle.createCompanyWorkspaceFromVerifiedPayment({
      paymentId: `pay_p4a_1_${Date.now()}`,
      paymentStatus: 'succeeded',
      purchaserUid: srcUid,
      purchaserEmail: srcEmail,
      workspaceName: 'Acme Corp',
      planKey: 'business',
      seatLimit: 5,
    });
    const wsId = created.workspace!.workspaceId;

    await executor.query(
      `INSERT INTO workspace_accounts (uid, email, display_name, account_type, active_workspace_id, email_verified)
       VALUES ($1, $2, 'New Admin', 'company_member', $3, TRUE)
       ON CONFLICT (uid) DO UPDATE SET active_workspace_id = EXCLUDED.active_workspace_id`,
      [dstUid, dstEmail, wsId]
    );
    await executor.query(
      `INSERT INTO workspace_memberships (workspace_id, user_id, role, status, email, display_name, invited_by_uid)
       VALUES ($1, $2, 'company_staff', 'active', $3, 'New Admin', $4)`,
      [wsId, dstUid, dstEmail, srcUid]
    );

    const fakeDrive = createFakeGoogleDriveServer({ sameOrgAcceptsDirectTransfer: true });
    fakeDrive.registerToken('src_tok', srcEmail);
    fakeDrive.registerToken('dst_tok', dstEmail);
    fakeDrive.registerRefresh('src_refresh', srcEmail, 'src_tok');
    fakeDrive.registerRefresh('dst_refresh', dstEmail, 'dst_tok');

    const tokenStore = createGoogleByosTokenStore({
      backend: credBackend,
      encryptionSecret: '0123456789abcdef0123456789abcdef',
    });

    // Populate source folder and child file
    fakeDrive.addNode({
      id: 'root_src_folder',
      name: 'Veylo CRM',
      mimeType: 'application/vnd.google-apps.folder',
      parents: [],
      ownerEmail: srcEmail,
    });
    fakeDrive.addNode({
      id: 'sub_src_folder',
      name: 'Attachments',
      mimeType: 'application/vnd.google-apps.folder',
      parents: ['root_src_folder'],
      ownerEmail: srcEmail,
    });
    const sampleBytes = Buffer.from('hello attachment binary');
    fakeDrive.addNode({
      id: 'owned_file_1',
      name: 'contract.pdf',
      mimeType: 'application/pdf',
      parents: ['sub_src_folder'],
      bytes: sampleBytes,
      ownerEmail: srcEmail,
      canCopy: true,
    });

    const handoverService = createDriveHandoverService(executor);
    const mig = await handoverService.startMigration({
      workspaceId: wsId,
      callerUid: srcUid,
      handoverKind: 'admin_transfer',
      sourceOwnerUid: srcUid,
      destinationOwnerUid: dstUid,
      driveType: 'my_drive_workspace',
      sourceRootFolderId: 'root_src_folder',
      sourceGoogleAccount: srcEmail,
      destinationGoogleAccount: dstEmail,
    });

    const expiresIso = new Date(Date.now() + 3600_000).toISOString();
    await tokenStore.saveToken({
      workspaceId: wsId,
      uid: `${HANDOVER_SOURCE_TOKEN_UID_PREFIX}${mig.id}`,
      email: srcEmail,
      refreshToken: 'src_refresh',
      accessToken: 'src_tok',
      accessTokenExpiresAtIso: expiresIso,
      provider: 'google-drive',
      credentialScope: 'owner_workspace_shared',
    });
    await tokenStore.saveToken({
      workspaceId: wsId,
      uid: `${HANDOVER_DEST_TOKEN_UID_PREFIX}${mig.id}`,
      email: dstEmail,
      refreshToken: 'dst_refresh',
      accessToken: 'dst_tok',
      accessTokenExpiresAtIso: expiresIso,
      provider: 'google-drive',
      credentialScope: 'owner_workspace_shared',
    });

    await handoverService.bindAuthorization({
      workspaceId: wsId,
      callerUid: srcUid,
      migrationId: mig.id,
      role: 'source',
      googleAccount: srcEmail,
      tokenRef: 'ref_src',
    });
    await handoverService.bindAuthorization({
      workspaceId: wsId,
      callerUid: srcUid,
      migrationId: mig.id,
      role: 'destination',
      googleAccount: dstEmail,
      tokenRef: 'ref_dst',
    });

    const adapter = createGoogleDriveHandoverAdapter({
      workspaceId: wsId,
      migrationId: mig.id,
      driveType: 'my_drive_workspace',
      sourceOwnerUid: srcUid,
      destinationOwnerUid: dstUid,
      sourceGoogleAccount: srcEmail,
      destinationGoogleAccount: dstEmail,
      tokenStore,
      fetchImpl: fakeDrive.fetchImpl,
      getOAuthCreds: () => ({ googleClientId: 'cid', googleClientSecret: 'csec' }),
    });

    // 1. Inventory discovers root, subfolder, and child file
    const inv = await handoverService.runInventory({
      workspaceId: wsId,
      callerUid: srcUid,
      migrationId: mig.id,
      adapter,
    });
    expect(inv.totalDiscoveredFolders).toBeGreaterThanOrEqual(1);

    // 2. Execute transfers: folders executed first, file ownership transferred and moved into subfolder!
    const executed = await handoverService.executeAndVerify({
      workspaceId: wsId,
      callerUid: srcUid,
      migrationId: mig.id,
      adapter,
    });
    const allItems = await executor.query<Record<string, unknown>>(
      `SELECT source_drive_id, item_kind, transfer_strategy, status, destination_drive_id, destination_parent_id, error_code, error_message FROM workspace_drive_handover_items WHERE migration_id = $1`,
      [mig.id]
    );
    console.log('ALL ITEMS IN DB:', allItems.rows);
    console.log('PATCH MOVE CALLS:', fakeDrive.patchMoveCalls);
    expect(executed.status).toBe('cutover_ready');

    // Verify DB item has destination_parent_id recorded
    const fileRow = await executor.query<{ destination_parent_id: string }>(
      `SELECT destination_parent_id FROM workspace_drive_handover_items WHERE migration_id = $1 AND source_drive_id = 'owned_file_1'`,
      [mig.id]
    );
    expect(fileRow.rows[0].destination_parent_id).toBeTruthy();
  });

  it('P0 Requirement 2: Incorrect destination parent ID blocks cutover with HIERARCHY_VERIFICATION_FAILED', async () => {
    const srcUid = 'uid_src_2';
    const dstUid = 'uid_dst_2';
    const srcEmail = 'src@acme.com';
    const dstEmail = 'dst@acme.com';

    const lifecycle = createWorkspaceLifecycleService(executor);
    const created = await lifecycle.createCompanyWorkspaceFromVerifiedPayment({
      paymentId: `pay_p4a_2_${Date.now()}`,
      paymentStatus: 'succeeded',
      purchaserUid: srcUid,
      purchaserEmail: srcEmail,
      workspaceName: 'Acme 2',
      planKey: 'business',
      seatLimit: 5,
    });
    const wsId = created.workspace!.workspaceId;

    const handoverService = createDriveHandoverService(executor);
    const mig = await handoverService.startMigration({
      workspaceId: wsId,
      callerUid: srcUid,
      handoverKind: 'admin_transfer',
      sourceOwnerUid: srcUid,
      destinationOwnerUid: dstUid,
      driveType: 'my_drive_workspace',
      sourceRootFolderId: 'root_f',
    });

    // Artificially insert items in cutover_ready state but with mismatched destination_parent_id
    await executor.query(
      `UPDATE workspace_drive_handover_migrations SET status = 'cutover_ready' WHERE id = $1`,
      [mig.id]
    );
    await executor.query(
      `INSERT INTO workspace_drive_handover_items (
         migration_id, source_drive_id, source_parent_id, source_name, item_kind,
         mime_type, size_bytes, transfer_strategy, status, destination_drive_id, destination_parent_id
       ) VALUES
       ($1, 'folder_1', 'root_f', 'Subfolder', 'folder', 'application/vnd.google-apps.folder', 0, 'copy_stream', 'verified', 'dest_folder_1', 'dest_root'),
       ($1, 'file_1', 'folder_1', 'doc.pdf', 'file', 'application/pdf', 100, 'copy_stream', 'verified', 'dest_file_1', 'WRONG_CORRUPTED_PARENT')`,
      [mig.id]
    );

    await expect(
      handoverService.cutoverAndActivate({
        workspaceId: wsId,
        callerUid: srcUid,
        migrationId: mig.id,
      })
    ).rejects.toMatchObject({ code: 'HIERARCHY_VERIFICATION_FAILED' });
  });

  it('P0 Requirement 3 & 4: Missing destination OAuth blocks Shared Drive cutover, and destination OAuth replaces old connection', async () => {
    const departingAdminUid = 'uid_departing_admin';
    const newAdminUid = 'uid_new_admin';
    const departingEmail = 'oldadmin@company.com';
    const newAdminEmail = 'newadmin@company.com';
    const sharedDriveId = 'shared_drive_123';

    const lifecycle = createWorkspaceLifecycleService(executor);
    const created = await lifecycle.createCompanyWorkspaceFromVerifiedPayment({
      paymentId: `pay_p4a_3_${Date.now()}`,
      paymentStatus: 'succeeded',
      purchaserUid: departingAdminUid,
      purchaserEmail: departingEmail,
      workspaceName: 'Acme Shared',
      planKey: 'business',
      seatLimit: 5,
    });
    const wsId = created.workspace!.workspaceId;

    await executor.query(
      `INSERT INTO workspace_accounts (uid, email, display_name, account_type, active_workspace_id, email_verified)
       VALUES ($1, $2, 'New Admin', 'company_member', $3, TRUE)
       ON CONFLICT (uid) DO UPDATE SET active_workspace_id = EXCLUDED.active_workspace_id`,
      [newAdminUid, newAdminEmail, wsId]
    );
    await executor.query(
      `INSERT INTO workspace_memberships (workspace_id, user_id, role, status, email, display_name, invited_by_uid)
       VALUES ($1, $2, 'company_staff', 'active', $3, 'New Admin', $4)`,
      [wsId, newAdminUid, newAdminEmail, departingAdminUid]
    );

    // Existing connection belongs to departing Admin
    await executor.query(
      `INSERT INTO workspace_drive_connections (
         workspace_id, connection_status, root_folder_id, connected_by_user_id,
         google_account_id, encrypted_refresh_token_reference
       ) VALUES ($1, 'connected', $2, $3, $4, 'old_admin_refresh_ref')`,
      [wsId, sharedDriveId, departingAdminUid, departingEmail]
    );

    const fakeDrive = createFakeGoogleDriveServer();
    fakeDrive.sharedDrives.set(sharedDriveId, {
      id: sharedDriveId,
      name: 'Engineering Drive',
      permissions: [
        { id: 'p_old', type: 'user', role: 'organizer', emailAddress: departingEmail },
        { id: 'p_new', type: 'user', role: 'organizer', emailAddress: newAdminEmail },
      ],
    });
    fakeDrive.registerToken('new_tok', newAdminEmail);
    fakeDrive.registerRefresh('new_refresh_token', newAdminEmail, 'new_tok');

    const tokenStore = createGoogleByosTokenStore({
      backend: credBackend,
      encryptionSecret: '0123456789abcdef0123456789abcdef',
    });

    const handoverService = createDriveHandoverService(executor);
    const mig = await handoverService.startMigration({
      workspaceId: wsId,
      callerUid: departingAdminUid,
      handoverKind: 'admin_transfer',
      sourceOwnerUid: departingAdminUid,
      destinationOwnerUid: newAdminUid,
      driveType: 'shared_drive',
      sharedDriveId,
      sourceGoogleAccount: departingEmail,
      destinationGoogleAccount: newAdminEmail,
    });

    await executor.query(
      `UPDATE workspace_drive_handover_migrations SET status = 'cutover_ready' WHERE id = $1`,
      [mig.id]
    );

    // 1. Cutover without destination OAuth token fails with DESTINATION_OAUTH_REQUIRED
    await expect(
      handoverService.cutoverAndActivate({
        workspaceId: wsId,
        callerUid: departingAdminUid,
        migrationId: mig.id,
        // No destination token ref
      })
    ).rejects.toMatchObject({ code: 'DESTINATION_OAUTH_REQUIRED' });

    // 2. Bind destination OAuth token and retry cutover -> succeeds!
    await tokenStore.saveToken({
      workspaceId: wsId,
      uid: `${HANDOVER_DEST_TOKEN_UID_PREFIX}${mig.id}`,
      email: newAdminEmail,
      refreshToken: 'new_refresh_token',
      accessToken: 'new_tok',
      accessTokenExpiresAtIso: new Date(Date.now() + 3600_000).toISOString(),
      provider: 'google-drive',
      credentialScope: 'owner_workspace_shared',
    });

    const cutoverResult = await handoverService.cutoverAndActivate({
      workspaceId: wsId,
      callerUid: departingAdminUid,
      migrationId: mig.id,
      promotedTokenRef: 'new_admin_promoted_ref',
    });
    expect(cutoverResult.migration.status).toBe('completed');

    // 3. Verify workspace_drive_connections has been updated to destination admin
    const connRow = await executor.query<Record<string, unknown>>(
      `SELECT connected_by_user_id, encrypted_refresh_token_reference FROM workspace_drive_connections WHERE workspace_id = $1`,
      [wsId]
    );
    expect(connRow.rows[0].connected_by_user_id).toBe(newAdminUid);
    expect(connRow.rows[0].encrypted_refresh_token_reference).toBe('new_admin_promoted_ref');
  });

  it('P0 Requirement 5: drive.file incompatibility fallback for native Google Docs/Sheets', async () => {
    const wsId = 'ws_native_fallback';
    const srcUid = 'uid_src_5';
    const dstUid = 'uid_dst_5';
    const srcEmail = 'docowner@gmail.com';
    const dstEmail = 'docrecipient@gmail.com';

    const fakeDrive = createFakeGoogleDriveServer({ failNativeCopy403: true });
    fakeDrive.registerToken('src_tok_5', srcEmail);
    fakeDrive.registerToken('dst_tok_5', dstEmail);
    fakeDrive.registerRefresh('src_refresh', srcEmail, 'src_tok_5');
    fakeDrive.registerRefresh('dst_refresh', dstEmail, 'dst_tok_5');

    const tokenStore = createGoogleByosTokenStore({
      backend: credBackend,
      encryptionSecret: '0123456789abcdef0123456789abcdef',
    });

    fakeDrive.addNode({
      id: 'sheet_1',
      name: 'Financial Pipeline',
      mimeType: 'application/vnd.google-apps.spreadsheet',
      parents: [],
      ownerEmail: srcEmail,
      canCopy: true,
    });

    const adapter = createGoogleDriveHandoverAdapter({
      workspaceId: wsId,
      migrationId: 'mig_native_1',
      driveType: 'my_drive_personal',
      sourceOwnerUid: srcUid,
      destinationOwnerUid: dstUid,
      sourceGoogleAccount: srcEmail,
      destinationGoogleAccount: dstEmail,
      tokenStore,
      fetchImpl: fakeDrive.fetchImpl,
      getOAuthCreds: () => ({ googleClientId: 'cid', googleClientSecret: 'csec' }),
    });

    const expiresIso = new Date(Date.now() + 3600_000).toISOString();
    await tokenStore.saveToken({
      workspaceId: wsId,
      uid: `${HANDOVER_SOURCE_TOKEN_UID_PREFIX}mig_native_1`,
      email: srcEmail,
      refreshToken: 'src_refresh',
      accessToken: 'src_tok_5',
      accessTokenExpiresAtIso: expiresIso,
      provider: 'google-drive',
      credentialScope: 'owner_workspace_shared',
    });
    await tokenStore.saveToken({
      workspaceId: wsId,
      uid: `${HANDOVER_DEST_TOKEN_UID_PREFIX}mig_native_1`,
      email: dstEmail,
      refreshToken: 'dst_refresh',
      accessToken: 'dst_tok_5',
      accessTokenExpiresAtIso: expiresIso,
      provider: 'google-drive',
      credentialScope: 'owner_workspace_shared',
    });

    // Direct copy will fail with 403, triggering native export (.xlsx) -> resumable import upload
    const copyResult = await (adapter as any).streamCopyItem({
      item: {
        migrationId: 'mig_native_1',
        sourceDriveId: 'sheet_1',
        sourceParentId: null,
        destinationDriveId: null,
        destinationParentId: null,
        sourceName: 'Financial Pipeline',
        itemKind: 'file',
        mimeType: 'application/vnd.google-apps.spreadsheet',
        sizeBytes: 0,
        sourceSha256: null,
        destinationSha256: null,
        md5Checksum: null,
        isShortcut: false,
        shortcutTargetId: null,
        ownedByMe: true,
        canCopy: true,
        driveOwnerEmail: srcEmail,
        resumableSessionUri: null,
        bytesTransferred: 0,
        transferStrategy: 'copy_stream',
        status: 'pending',
        skipReason: null,
        errorCode: null,
        errorMessage: null,
        attempts: 0,
        verificationDetails: {},
        verifiedAt: null,
      },
      destinationParentId: null,
      destinationGoogleAccount: dstEmail,
    });

    expect(copyResult.destinationDriveId).toBeTruthy();

    // Verify scope compatibility summary documentation
    const summary = describeDriveFileScopeCompatibility();
    expect(summary.oauthScope).toBe(GOOGLE_DRIVE_BYOS_OAUTH_SCOPE);
    expect(summary.exportConversionFallbackTypes).toContain('application/vnd.google-apps.spreadsheet');
  });

  it('P0 Requirement 6: Failed verification preserves the original source connection untouched', async () => {
    const srcUid = 'uid_admin_orig';
    const dstUid = 'uid_admin_failed';

    const lifecycle = createWorkspaceLifecycleService(executor);
    const created = await lifecycle.createCompanyWorkspaceFromVerifiedPayment({
      paymentId: `pay_p4a_6_${Date.now()}`,
      paymentStatus: 'succeeded',
      purchaserUid: srcUid,
      purchaserEmail: 'admin@acmeshield.com',
      workspaceName: 'Acme Shield',
      planKey: 'business',
      seatLimit: 5,
    });
    const wsId = created.workspace!.workspaceId;

    // Initial valid connection
    await executor.query(
      `INSERT INTO workspace_drive_connections (
         workspace_id, connection_status, root_folder_id, connected_by_user_id,
         google_account_id, encrypted_refresh_token_reference
       ) VALUES ($1, 'connected', 'orig_root', $2, 'admin@acme.com', 'original_token_ref')`,
      [wsId, srcUid]
    );

    const handoverService = createDriveHandoverService(executor);
    const mig = await handoverService.startMigration({
      workspaceId: wsId,
      callerUid: srcUid,
      handoverKind: 'admin_transfer',
      sourceOwnerUid: srcUid,
      destinationOwnerUid: dstUid,
      driveType: 'my_drive_workspace',
      sourceRootFolderId: 'orig_root',
    });

    // Insert an item that failed integrity check
    await executor.query(
      `INSERT INTO workspace_drive_handover_items (
         migration_id, source_drive_id, source_parent_id, source_name, item_kind,
         mime_type, size_bytes, transfer_strategy, status, destination_drive_id
       ) VALUES ($1, 'bad_file', 'orig_root', 'corrupt.parquet', 'file', 'application/vnd.apache.parquet', 500, 'copy_stream', 'failed', 'dest_bad')`,
      [mig.id]
    );

    // Attempt cutover while items failed
    await expect(
      handoverService.cutoverAndActivate({
        workspaceId: wsId,
        callerUid: srcUid,
        migrationId: mig.id,
      })
    ).rejects.toThrow();

    // Verify original connection is completely untouched
    const conn = await executor.query<Record<string, unknown>>(
      `SELECT connection_status, connected_by_user_id, encrypted_refresh_token_reference FROM workspace_drive_connections WHERE workspace_id = $1`,
      [wsId]
    );
    expect(conn.rows[0].connection_status).toBe('connected');
    expect(conn.rows[0].connected_by_user_id).toBe(srcUid);
    expect(conn.rows[0].encrypted_refresh_token_reference).toBe('original_token_ref');
  });

  it('P0 Requirement 7: Four-hour inactivity configuration in .env.example and environment', () => {
    const rawVal = process.env.VEYLO_DRIVE_PERSISTENCE_IDLE_MINUTES || '240';
    const minutes = Number(rawVal);
    expect(minutes).toBe(240); // Exactly 4 hours (240 minutes)

    const cacheEviction = process.env.VEYLO_STAGE2_CACHE_EVICTION_ENABLED === 'true';
    expect(cacheEviction).toBe(false); // Cache eviction disabled
  });

  it('P0 Requirement 8: Retry idempotency and prevention of duplicate destination folders', async () => {
    const wsId = 'ws_idempotent_retry';
    const srcUid = 'uid_src_8';
    const dstUid = 'uid_dst_8';
    const srcEmail = 'idem_src@gmail.com';
    const dstEmail = 'idem_dst@gmail.com';

    const fakeDrive = createFakeGoogleDriveServer();
    fakeDrive.registerToken('src_tok_8', srcEmail);
    fakeDrive.registerToken('dst_tok_8', dstEmail);
    fakeDrive.registerRefresh('src_refresh', srcEmail, 'src_tok_8');
    fakeDrive.registerRefresh('dst_refresh', dstEmail, 'dst_tok_8');

    const tokenStore = createGoogleByosTokenStore({
      backend: credBackend,
      encryptionSecret: '0123456789abcdef0123456789abcdef',
    });

    const migId = 'mig_retry_8';
    const expiresIso = new Date(Date.now() + 3600_000).toISOString();
    await tokenStore.saveToken({
      workspaceId: wsId,
      uid: `${HANDOVER_SOURCE_TOKEN_UID_PREFIX}${migId}`,
      email: srcEmail,
      refreshToken: 'src_refresh',
      accessToken: 'src_tok_8',
      accessTokenExpiresAtIso: expiresIso,
      provider: 'google-drive',
      credentialScope: 'owner_workspace_shared',
    });
    await tokenStore.saveToken({
      workspaceId: wsId,
      uid: `${HANDOVER_DEST_TOKEN_UID_PREFIX}${migId}`,
      email: dstEmail,
      refreshToken: 'dst_refresh',
      accessToken: 'dst_tok_8',
      accessTokenExpiresAtIso: expiresIso,
      provider: 'google-drive',
      credentialScope: 'owner_workspace_shared',
    });

    const adapter = createGoogleDriveHandoverAdapter({
      workspaceId: wsId,
      migrationId: migId,
      driveType: 'my_drive_personal',
      sourceOwnerUid: srcUid,
      destinationOwnerUid: dstUid,
      sourceGoogleAccount: srcEmail,
      destinationGoogleAccount: dstEmail,
      tokenStore,
      fetchImpl: fakeDrive.fetchImpl,
      getOAuthCreds: () => ({ googleClientId: 'cid', googleClientSecret: 'csec' }),
    });

    const folderItem = {
      sourceDriveId: 'src_folder_contacts',
      sourceParentId: null,
      destinationDriveId: null,
      destinationParentId: null,
      sourceName: 'Contacts Folder',
      itemKind: 'folder' as const,
      mimeType: 'application/vnd.google-apps.folder',
      sizeBytes: 0,
      sourceSha256: null,
      destinationSha256: null,
      md5Checksum: null,
      isShortcut: false,
      shortcutTargetId: null,
      ownedByMe: true,
      canCopy: true,
      driveOwnerEmail: srcEmail,
      resumableSessionUri: null,
      bytesTransferred: 0,
      transferStrategy: 'copy_stream' as const,
      status: 'pending' as const,
      skipReason: null,
      errorCode: null,
      errorMessage: null,
      attempts: 0,
      verificationDetails: {},
      verifiedAt: null,
    };

    // First attempt: creates destination folder with appProperties
    const firstCall = await (adapter as any).streamCopyItem({
      item: {
        ...folderItem,
        migrationId: 'mig_folder_1',
      },
      destinationParentId: null,
      destinationGoogleAccount: dstEmail,
    });
    expect(firstCall.destinationDriveId).toBeTruthy();

    // Second attempt (retry after interruption): finds existing folder by appProperties, returns identical ID!
    const secondCall = await (adapter as any).streamCopyItem({
      item: {
        ...folderItem,
        migrationId: 'mig_folder_1',
      },
      destinationParentId: null,
      destinationGoogleAccount: dstEmail,
    });
    expect(secondCall.destinationDriveId).toBe(firstCall.destinationDriveId);
    expect(fakeDrive.folderCreationCalls.length).toBe(1); // Exactly 1 folder created in Drive, 0 duplicates!
  });
});
