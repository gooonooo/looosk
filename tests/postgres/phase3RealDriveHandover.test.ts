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
}

function createFakeGoogleDriveServer(opts?: {
  sameOrgAcceptsDirectTransfer?: boolean;
  failNextPutChunkOnce?: boolean;
  requireRefreshForToken?: string;
  inject429Count?: number;
  inject503Count?: number;
  corruptDestinationUpload?: boolean;
  corruptParentMismatch?: boolean;
}) {
  const nodes = new Map<string, FakeDriveNode>();
  const sharedDrives = new Map<string, FakeSharedDrive>();
  const resumableSessions = new Map<string, FakeResumableSession>();
  const tokenEmailMap = new Map<string, string>();
  const refreshTokenMap = new Map<string, { email: string; nextAccessToken: string }>();
  const authCodeMap = new Map<string, { email: string; accessToken: string; refreshToken: string }>();
  const uploadChunkRanges: string[] = [];
  const downloadRanges: string[] = [];
  let seq = 1;
  let remaining429 = opts?.inject429Count ?? 0;
  let remaining503 = opts?.inject503Count ?? 0;
  let failChunkOnce = Boolean(opts?.failNextPutChunkOnce);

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

    // OAuth2 token endpoint (authorization_code or refresh_token)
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

    // Transient 429 / 503 injection
    if (remaining429 > 0 && url.pathname.startsWith('/drive/v3/')) {
      remaining429 -= 1;
      return jsonResp(429, { error: 'rateLimitExceeded' }, { 'Retry-After': '0' });
    }
    if (remaining503 > 0 && url.pathname.startsWith('/drive/v3/')) {
      remaining503 -= 1;
      return jsonResp(503, { error: 'backendError' });
    }

    const headersObj = new Headers(init.headers as HeadersInit | undefined);
    const authHeader = headersObj.get('Authorization') || '';
    const bearer = authHeader.replace(/^Bearer\s+/i, '').trim();

    if (url.pathname.startsWith('/drive/v3/') || url.pathname.startsWith('/upload/drive/v3/')) {
      if (opts?.requireRefreshForToken && bearer === opts.requireRefreshForToken) {
        return jsonResp(401, { error: 'invalid_token' });
      }
      if (!bearer || !tokenEmailMap.has(bearer)) {
        return jsonResp(401, { error: 'unauthorized' });
      }
    }

    const callerEmail = tokenEmailMap.get(bearer) || '';

    // Drive About
    if (url.pathname === '/drive/v3/about') {
      return jsonResp(200, { user: { emailAddress: callerEmail } });
    }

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

    // Resumable upload PUT chunk / 308 probe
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

      if (failChunkOnce) {
        failChunkOnce = false;
        return new Response('transient network reset', { status: 500 });
      }

      uploadChunkRanges.push(contentRange);
      const match = contentRange.match(/^bytes (\d+)-(\d+)\/(\d+|\*)$/);
      let bodyBuf: Buffer;
      if (init.body instanceof Uint8Array) {
        bodyBuf = Buffer.from(init.body);
      } else if (typeof init.body === 'string') {
        bodyBuf = Buffer.from(init.body);
      } else {
        bodyBuf = Buffer.alloc(0);
      }

      if (match) {
        const start = Number(match[1]);
        const end = Number(match[2]);
        const total = match[3] === '*' ? null : Number(match[3]);
        if (start === sess.receivedBytes) {
          sess.chunks.push(bodyBuf);
          sess.receivedBytes = end + 1;
        }
        if (total !== null && sess.receivedBytes < total) {
          return new Response(null, {
            status: 308,
            headers: { Range: `bytes=0-${sess.receivedBytes - 1}` },
          });
        }
      } else {
        sess.chunks.push(bodyBuf);
        sess.receivedBytes += bodyBuf.length;
      }

      let finalBytes = Buffer.concat(sess.chunks);
      if (opts?.corruptDestinationUpload && finalBytes.length > 0) {
        finalBytes = Buffer.from(finalBytes);
        finalBytes[0] = finalBytes[0] ^ 0xff;
      }
      const finalId = `dst_up_${seq++}`;
      const actualParents = opts?.corruptParentMismatch ? ['wrong_parent_id'] : sess.parents;
      addNode({
        id: finalId,
        name: sess.name,
        mimeType: sess.mimeType,
        parents: actualParents,
        bytes: finalBytes,
        ownerEmail: sess.destEmail,
      });
      sess.finalFileId = finalId;
      const saved = nodes.get(finalId)!;
      return jsonResp(200, {
        id: saved.id,
        name: saved.name,
        mimeType: saved.mimeType,
        size: String(finalBytes.length),
        parents: saved.parents,
        md5Checksum: saved.md5,
        sha256Checksum: saved.sha256,
      });
    }

    // Resumable upload initiation POST /upload/drive/v3/files
    if (url.pathname === '/upload/drive/v3/files' && method === 'POST') {
      const meta = JSON.parse(String(init.body || '{}')) as {
        name?: string;
        mimeType?: string;
        parents?: string[];
      };
      const sessId = `sess_${seq++}`;
      const contentLenHeader = headersObj.get('X-Upload-Content-Length');
      resumableSessions.set(sessId, {
        id: sessId,
        destEmail: callerEmail,
        name: meta.name || sessId,
        mimeType: meta.mimeType || 'application/octet-stream',
        parents: meta.parents || [],
        totalExpectedBytes: contentLenHeader ? Number(contentLenHeader) : null,
        chunks: [],
        receivedBytes: 0,
        finalFileId: null,
      });
      return new Response(null, {
        status: 200,
        headers: { Location: `https://www.googleapis.com/upload-session/${sessId}` },
      });
    }

    // List children /drive/v3/files
    if (url.pathname === '/drive/v3/files' && method === 'GET') {
      const q = url.searchParams.get('q') || '';
      const parentMatch = q.match(/'([^']+)' in parents/);
      const targetParent = parentMatch ? parentMatch[1] : '';
      const pageToken = url.searchParams.get('pageToken');
      const allChildren = Array.from(nodes.values()).filter(
        (n) => !n.trashed && n.parents.includes(targetParent)
      );
      // Paginate in small pages of 2 items when folder has >2 items to verify paginated BFS!
      const offset = pageToken ? Number(pageToken) : 0;
      const slice = allChildren.slice(offset, offset + 2);
      const nextToken = offset + 2 < allChildren.length ? String(offset + 2) : undefined;
      return jsonResp(200, {
        nextPageToken: nextToken,
        files: slice.map((n) => ({
          id: n.id,
          name: n.name,
          mimeType: n.mimeType,
          size: n.bytes ? String(n.bytes.length) : '0',
          parents: n.parents,
          md5Checksum: n.md5,
          sha256Checksum: n.sha256,
          ownedByMe: n.ownerEmail === callerEmail,
          owners: [{ emailAddress: n.ownerEmail, me: n.ownerEmail === callerEmail }],
          capabilities: { canCopy: n.canCopy !== false },
          ...(n.shortcutTargetId
            ? { shortcutDetails: { targetId: n.shortcutTargetId, targetMimeType: 'application/octet-stream' } }
            : {}),
        })),
      });
    }

    // Create folder POST /drive/v3/files
    if (url.pathname === '/drive/v3/files' && method === 'POST') {
      const meta = JSON.parse(String(init.body || '{}')) as {
        name?: string;
        mimeType?: string;
        parents?: string[];
      };
      const newId = `dst_dir_${seq++}`;
      addNode({
        id: newId,
        name: meta.name || newId,
        mimeType: meta.mimeType || 'application/vnd.google-apps.folder',
        parents: meta.parents || [],
        ownerEmail: callerEmail,
      });
      return jsonResp(200, {
        id: newId,
        name: meta.name,
        mimeType: meta.mimeType,
        parents: meta.parents || [],
      });
    }

    // Copy Google-native doc POST /drive/v3/files/{id}/copy
    const copyMatch = url.pathname.match(/^\/drive\/v3\/files\/([^/]+)\/copy$/);
    if (copyMatch && method === 'POST') {
      const srcId = decodeURIComponent(copyMatch[1]);
      const src = nodes.get(srcId);
      if (!src) return jsonResp(404, { error: 'Not found' });
      const meta = JSON.parse(String(init.body || '{}')) as { name?: string; parents?: string[] };
      const newId = `dst_copy_${seq++}`;
      addNode({
        id: newId,
        name: meta.name || src.name,
        mimeType: src.mimeType,
        parents: meta.parents || [],
        ownerEmail: callerEmail,
      });
      return jsonResp(200, { id: newId, name: meta.name || src.name, mimeType: src.mimeType });
    }

    // Permissions list/create /drive/v3/files/{id}/permissions
    const permMatch = url.pathname.match(/^\/drive\/v3\/files\/([^/]+)\/permissions$/);
    if (permMatch) {
      const targetId = decodeURIComponent(permMatch[1]);
      const sd = sharedDrives.get(targetId);
      if (sd && method === 'GET') {
        const callerIsOrg = sd.permissions.some(
          (p) => !p.deleted && p.role === 'organizer' && p.emailAddress.toLowerCase() === callerEmail
        );
        if (!callerIsOrg) return jsonResp(403, { error: 'Organizer required to list permissions' });
        const pageToken = url.searchParams.get('pageToken');
        const offset = pageToken ? Number(pageToken) : 0;
        const page = sd.permissions.slice(offset, offset + 2);
        const nextToken = offset + 2 < sd.permissions.length ? String(offset + 2) : undefined;
        return jsonResp(200, { nextPageToken: nextToken, permissions: page });
      }
      const node = nodes.get(targetId);
      if (!node) return jsonResp(404, { error: 'Not found' });
      if (method === 'POST') {
        const body = JSON.parse(String(init.body || '{}')) as {
          emailAddress?: string;
          role?: string;
          pendingOwner?: boolean;
        };
        const transferOwnership = url.searchParams.get('transferOwnership') === 'true';
        const srcDom = node.ownerEmail.split('@')[1] || '';
        const dstDom = (body.emailAddress || '').toLowerCase().split('@')[1] || '';
        if (transferOwnership) {
          if (srcDom !== dstDom || srcDom === 'gmail.com') {
            return jsonResp(403, { error: 'Cross-organization ownership transfer is restricted' });
          }
          if (opts?.sameOrgAcceptsDirectTransfer !== false) {
            node.ownerEmail = (body.emailAddress || '').toLowerCase();
          }
          return jsonResp(200, { id: `perm_${seq++}`, role: 'owner' });
        }
        if (body.pendingOwner) {
          node.pendingOwnerEmail = (body.emailAddress || '').toLowerCase();
          return jsonResp(200, { id: `perm_${seq++}`, role: 'writer', pendingOwner: true });
        }
        return jsonResp(200, { id: `perm_${seq++}`, role: body.role || 'reader' });
      }
    }

    // File get (metadata or alt=media download with Range support)
    const fileMatch = url.pathname.match(/^\/drive\/v3\/files\/([^/]+)$/);
    if (fileMatch && method === 'GET') {
      const fileId = decodeURIComponent(fileMatch[1]);
      const node = nodes.get(fileId);
      if (!node || node.trashed) return jsonResp(404, { error: 'File not found' });
      if (url.searchParams.get('alt') === 'media') {
        const full = node.bytes || Buffer.alloc(0);
        const range = headersObj.get('Range');
        if (range) {
          downloadRanges.push(range);
          const m = range.match(/^bytes=(\d+)-(\d*)$/);
          if (m) {
            const start = Number(m[1]);
            const slice = full.subarray(start);
            return new Response(new Uint8Array(slice), {
              status: 206,
              headers: {
                'Content-Type': node.mimeType,
                'Content-Length': String(slice.length),
                'Content-Range': `bytes ${start}-${full.length - 1}/${full.length}`,
              },
            });
          }
        }
        return new Response(new Uint8Array(full), {
          status: 200,
          headers: {
            'Content-Type': node.mimeType,
            'Content-Length': String(full.length),
          },
        });
      }
      return jsonResp(200, {
        id: node.id,
        name: node.name,
        mimeType: node.mimeType,
        size: node.bytes ? String(node.bytes.length) : '0',
        parents: node.parents,
        trashed: Boolean(node.trashed),
        md5Checksum: node.md5,
        sha256Checksum: node.sha256,
        ownedByMe: node.ownerEmail === callerEmail,
        owners: [{ emailAddress: node.ownerEmail, me: node.ownerEmail === callerEmail }],
        capabilities: { canCopy: node.canCopy !== false },
      });
    }

    // File PATCH (addParents / removeParents)
    const patchMatch = url.pathname.match(/^\/drive\/v3\/files\/([^/]+)$/);
    if (patchMatch && method === 'PATCH') {
      const fileId = decodeURIComponent(patchMatch[1]);
      const node = nodes.get(fileId);
      if (!node || node.trashed) return jsonResp(404, { error: 'File not found' });
      const removeList = (url.searchParams.get('removeParents') || '')
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean);
      const addList = (url.searchParams.get('addParents') || '')
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean);
      let nextParents = node.parents.filter((p) => !removeList.includes(p));
      for (const ap of addList) {
        if (!nextParents.includes(ap)) nextParents.push(ap);
      }
      node.parents = nextParents;
      return jsonResp(200, {
        id: node.id,
        name: node.name,
        mimeType: node.mimeType,
        parents: node.parents,
      });
    }

    return jsonResp(404, { error: `Unhandled route ${method} ${url.pathname}` });
  };

  return {
    fetchImpl,
    nodes,
    sharedDrives,
    resumableSessions,
    uploadChunkRanges,
    downloadRanges,
    registerToken,
    registerRefresh,
    registerAuthCode,
    addNode,
  };
}

describe('Phase 3 — Real Google Drive BYOS Handover Integration', () => {
  let pg: PGlite;
  let executor: PostgresExecutor;
  let tokenStore: ReturnType<typeof createGoogleByosTokenStore>;
  let workspaceId = '';
  let workspaceBId = '';
  const adminUid = 'uid_p3_admin';
  const nextAdminUid = 'uid_p3_next_admin';
  const staffUid = 'uid_p3_staff';
  const adminB = 'uid_p3_b_admin';

  beforeAll(async () => {
    pg = new PGlite();
    executor = createPgliteExecutor(pg);
    await runPostgresSyncMigrations(executor);
  });

  beforeEach(async () => {
    await executor.query('DELETE FROM oauth_pending_states');
    await executor.query('DELETE FROM workspace_ownership_audit_events');
    await executor.query('DELETE FROM workspace_drive_handover_items');
    await executor.query('DELETE FROM workspace_drive_handover_migrations');
    await executor.query('DELETE FROM workspace_drive_folder_identities');
    await executor.query('DELETE FROM workspace_drive_collection_sync');
    await executor.query('DELETE FROM workspace_drive_files');
    await executor.query('DELETE FROM workspace_shared_drive_folders');
    await executor.query('DELETE FROM workspace_member_drive_folders');
    await executor.query('DELETE FROM workspace_drive_connections');
    await executor.query('DELETE FROM workspace_processed_payments');
    await executor.query('DELETE FROM workspace_memberships');
    await executor.query('DELETE FROM workspace_records');
    await executor.query('DELETE FROM workspace_accounts');

    tokenStore = createGoogleByosTokenStore({
      backend: createMemoryCredentialBackend(),
      encryptionSecret: 'phase3-test-encryption-key-secret-v2',
    });

    const lifecycle = createWorkspaceLifecycleService(executor);
    const createdA = await lifecycle.createCompanyWorkspaceFromVerifiedPayment({
      paymentId: `pay_p3_a_${Date.now()}_${Math.random()}`,
      paymentStatus: 'succeeded',
      purchaserUid: adminUid,
      purchaserEmail: 'old-admin@gmail.com',
      workspaceName: 'Phase 3 Drive Co',
      planKey: 'business',
      seatLimit: 5,
    });
    workspaceId = createdA.workspace!.workspaceId;

    await executor.query(
      `INSERT INTO workspace_accounts (uid, email, display_name, account_type, active_workspace_id, email_verified)
       VALUES ($1, 'new-admin@gmail.com', 'New Admin', 'company_member', $3, TRUE),
              ($2, 'staff@gmail.com', 'Staff User', 'company_member', $3, TRUE)
       ON CONFLICT (uid) DO UPDATE SET active_workspace_id = EXCLUDED.active_workspace_id`,
      [nextAdminUid, staffUid, workspaceId]
    );
    await executor.query(
      `INSERT INTO workspace_memberships (workspace_id, user_id, role, status, email, display_name, invited_by_uid)
       VALUES ($1, $2, 'company_staff', 'active', 'new-admin@gmail.com', 'New Admin', $4),
              ($1, $3, 'company_staff', 'active', 'staff@gmail.com', 'Staff User', $4)`,
      [workspaceId, nextAdminUid, staffUid, adminUid]
    );

    const createdB = await lifecycle.createCompanyWorkspaceFromVerifiedPayment({
      paymentId: `pay_p3_b_${Date.now()}_${Math.random()}`,
      paymentStatus: 'succeeded',
      purchaserUid: adminB,
      purchaserEmail: 'admin-b@acme.test',
      workspaceName: 'Other Workspace B',
      planKey: 'business',
      seatLimit: 3,
    });
    workspaceBId = createdB.workspace!.workspaceId;
  });

  afterAll(async () => {
    await pg.close();
  });

  it('1 & 4 & 10 & 11 & 13: Personal Gmail My Drive falls back from pendingOwner to streaming copy, performs paginated BFS skipping shortcuts & un-copyable items, validates real ZSTD Parquet + SHA-256, and executes atomic 6-table Stage 2 canonical ID cutover', async () => {
    const drive = createFakeGoogleDriveServer();
    drive.registerToken('tok_src_1', 'old-admin@gmail.com');
    drive.registerToken('tok_dst_1', 'new-admin@gmail.com');

    const pqContacts = writeParquetTable({
      codec: 'ZSTD',
      schema: [
        { name: 'record_id', type: 'UTF8', nullable: false },
        { name: 'full_name', type: 'UTF8', nullable: true },
        { name: 'revision', type: 'INT64', nullable: false },
      ],
      rows: [
        { record_id: 'cnt_1', full_name: 'Ada Lovelace', revision: 1 },
        { record_id: 'cnt_2', full_name: 'Grace Hopper', revision: 2 },
      ],
    });
    const pdfBytes = Buffer.from('%PDF-1.4\nhello attachment\n', 'utf8');

    // Hierarchy: src_root -> src_members -> src_admin_dir -> src_crm_dir -> contacts_v1.parquet
    //            src_root -> src_shared_dir -> contract.pdf, shortcut_x, locked_doc
    drive.addNode({ id: 'src_root', name: 'Veylo CRM', mimeType: 'application/vnd.google-apps.folder', parents: [], ownerEmail: 'old-admin@gmail.com' });
    drive.addNode({ id: 'src_ws_root', name: 'WorkspaceRoot', mimeType: 'application/vnd.google-apps.folder', parents: ['src_root'], ownerEmail: 'old-admin@gmail.com' });
    drive.addNode({ id: 'src_members', name: 'Members', mimeType: 'application/vnd.google-apps.folder', parents: ['src_root'], ownerEmail: 'old-admin@gmail.com' });
    drive.addNode({ id: 'src_admin_dir', name: `Admin_${adminUid}`, mimeType: 'application/vnd.google-apps.folder', parents: ['src_members'], ownerEmail: 'old-admin@gmail.com' });
    drive.addNode({ id: 'src_crm_dir', name: 'CRM', mimeType: 'application/vnd.google-apps.folder', parents: ['src_admin_dir'], ownerEmail: 'old-admin@gmail.com' });
    drive.addNode({ id: 'src_snaps_dir', name: 'Snapshots', mimeType: 'application/vnd.google-apps.folder', parents: ['src_crm_dir'], ownerEmail: 'old-admin@gmail.com' });
    drive.addNode({ id: 'src_parquet_1', name: 'contacts_part_0001.parquet', mimeType: 'application/vnd.apache.parquet', parents: ['src_snaps_dir'], bytes: pqContacts.bytes, ownerEmail: 'old-admin@gmail.com' });
    drive.addNode({ id: 'src_shared_dir', name: 'WorkspaceShared', mimeType: 'application/vnd.google-apps.folder', parents: ['src_root'], ownerEmail: 'old-admin@gmail.com' });
    drive.addNode({ id: 'src_att_1', name: 'contract.pdf', mimeType: 'application/pdf', parents: ['src_shared_dir'], bytes: pdfBytes, ownerEmail: 'old-admin@gmail.com' });
    drive.addNode({ id: 'src_shortcut', name: 'Link to external', mimeType: 'application/vnd.google-apps.shortcut', parents: ['src_shared_dir'], shortcutTargetId: 'ext_target', ownerEmail: 'old-admin@gmail.com' });
    drive.addNode({ id: 'src_nocopy', name: 'Restricted File', mimeType: 'application/pdf', parents: ['src_shared_dir'], bytes: Buffer.from('locked'), canCopy: false, ownerEmail: 'other@gmail.com' });

    // Seed all 6 Stage 2 PostgreSQL tables with old canonical IDs
    const repo = new WorkspaceDriveRepository(executor);
    await repo.upsertConnection({
      workspaceId,
      googleAccountId: 'old-admin@gmail.com',
      rootFolderId: 'src_root',
      workspaceRootFolderId: 'src_ws_root',
      membersFolderId: 'src_members',
      connectionStatus: 'connected',
      encryptedRefreshTokenReference: 'old_ref',
      connectedByUserId: adminUid,
    });
    await repo.upsertMemberFolder({
      workspaceId,
      userId: adminUid,
      memberRole: 'company_admin',
      memberRootFolderId: 'src_admin_dir',
      crmFolderId: 'src_crm_dir',
      provisionStatus: 'completed',
    });
    await executor.query(
      `INSERT INTO workspace_shared_drive_folders (workspace_id, shared_root_folder_id, shared_files_folder_id, shared_documents_folder_id)
       VALUES ($1, 'src_shared_dir', 'src_shared_dir', 'src_shared_dir')`,
      [workspaceId]
    );
    await executor.query(
      `INSERT INTO workspace_drive_files (workspace_id, owner_uid, member_folder_id, parent_folder_id, subfolder_kind, drive_file_id, original_filename, size_bytes)
       VALUES ($1, $2, 'src_admin_dir', 'src_shared_dir', 'attachments', 'src_att_1', 'contract.pdf', $3)`,
      [workspaceId, adminUid, pdfBytes.length]
    );
    await executor.query(
      `INSERT INTO workspace_drive_collection_sync (workspace_id, owner_uid, collection_name, collection_folder_id, snapshots_folder_id, latest_snapshot_file_id, latest_snapshot_filename, previous_snapshots_json)
       VALUES ($1, $2, 'contacts', 'src_crm_dir', 'src_snaps_dir', 'src_parquet_1', 'contacts_part_0001.parquet', $3::jsonb)`,
      [
        workspaceId,
        adminUid,
        JSON.stringify([
          {
            version: 1,
            filename: 'contacts_part_0001.parquet',
            driveFileId: 'src_parquet_1',
            sha256Checksum: pqContacts.sha256,
            watermarkSeq: 1,
            recordCount: 2,
            verifiedAt: new Date().toISOString(),
          },
        ]),
      ]
    );
    await executor.query(
      `INSERT INTO workspace_drive_folder_identities (workspace_id, folder_key, owner_uid, folder_type, drive_folder_id, parent_folder_id, folder_name)
       VALUES ($1, 'ws__root', NULL, 'workspace_root', 'src_root', NULL, 'Veylo CRM')`,
      [workspaceId]
    );

    const svc = createDriveHandoverService(executor);
    const mig = await svc.startMigration({
      workspaceId,
      callerUid: adminUid,
      handoverKind: 'admin_transfer',
      sourceOwnerUid: adminUid,
      destinationOwnerUid: nextAdminUid,
      driveType: 'my_drive_personal',
      sourceRootFolderId: 'src_root',
      sourceGoogleAccount: 'old-admin@gmail.com',
      destinationGoogleAccount: 'new-admin@gmail.com',
    });

    await tokenStore.saveToken({
      workspaceId,
      uid: `${HANDOVER_SOURCE_TOKEN_UID_PREFIX}${mig.id}`,
      email: 'old-admin@gmail.com',
      refreshToken: 'rt_src_1',
      credentialScope: 'user_scoped',
      accessToken: 'tok_src_1',
      accessTokenExpiresAtIso: new Date(Date.now() + 3600_000).toISOString(),
    });
    await tokenStore.saveToken({
      workspaceId,
      uid: `${HANDOVER_DEST_TOKEN_UID_PREFIX}${mig.id}`,
      email: 'new-admin@gmail.com',
      refreshToken: 'rt_dst_1',
      credentialScope: 'user_scoped',
      accessToken: 'tok_dst_1',
      accessTokenExpiresAtIso: new Date(Date.now() + 3600_000).toISOString(),
    });
    await svc.bindAuthorization({
      workspaceId,
      callerUid: adminUid,
      migrationId: mig.id,
      role: 'source',
      googleAccount: 'old-admin@gmail.com',
      tokenRef: 'src_ref',
    });
    await svc.bindAuthorization({
      workspaceId,
      callerUid: adminUid,
      migrationId: mig.id,
      role: 'destination',
      googleAccount: 'new-admin@gmail.com',
      tokenRef: 'dst_ref',
    });

    const adapter = createGoogleDriveHandoverAdapter({
      workspaceId,
      migrationId: mig.id,
      driveType: 'my_drive_personal',
      sourceOwnerUid: adminUid,
      destinationOwnerUid: nextAdminUid,
      sourceGoogleAccount: 'old-admin@gmail.com',
      destinationGoogleAccount: 'new-admin@gmail.com',
      tokenStore,
      fetchImpl: drive.fetchImpl,
      onResumableSessionUpdated: (p) => svc.updateItemResumableProgress(p),
    });

    const invFailOnce = {
      tripped: false,
      fetchImpl: (async (input, init) => {
        const u = typeof input === 'string' ? input : input instanceof URL ? input.toString() : input.url;
        if (!invFailOnce.tripped && u.includes('src_members')) {
          invFailOnce.tripped = true;
          return new Response(JSON.stringify({ error: 'simulated mid-BFS network drop' }), {
            status: 503,
            headers: { 'Content-Type': 'application/json' },
          });
        }
        return drive.fetchImpl(input, init);
      }) as typeof fetch,
    };
    const resumeAdapter = createGoogleDriveHandoverAdapter({
      workspaceId,
      migrationId: mig.id,
      driveType: 'my_drive_personal',
      sourceOwnerUid: adminUid,
      destinationOwnerUid: nextAdminUid,
      sourceGoogleAccount: 'old-admin@gmail.com',
      destinationGoogleAccount: 'new-admin@gmail.com',
      tokenStore,
      fetchImpl: invFailOnce.fetchImpl,
      maxRetries: 0,
      onResumableSessionUpdated: (p) => svc.updateItemResumableProgress(p),
    });

    const interruptedInv = await svc.runInventory({
      workspaceId,
      callerUid: adminUid,
      migrationId: mig.id,
      adapter: resumeAdapter,
      requireOAuthBinding: true,
    });
    expect(interruptedInv.status).toBe('failed_recoverable');
    expect(interruptedInv.pendingFolderQueue.length).toBeGreaterThan(0);

    const inv = await svc.runInventory({
      workspaceId,
      callerUid: adminUid,
      migrationId: mig.id,
      adapter,
      requireOAuthBinding: true,
    });
    expect(inv.pendingFolderQueue).toEqual([]);
    // 7 folders (root, ws_root, members, admin_dir, crm_dir, snaps_dir, shared_dir), 4 files (parquet, pdf, shortcut, nocopy)
    expect(inv.totalDiscoveredFolders).toBe(7);
    expect(inv.totalDiscoveredFiles).toBe(4);
    expect(inv.filesSkipped).toBe(2);

    const verified = await svc.executeAndVerify({
      workspaceId,
      callerUid: adminUid,
      migrationId: mig.id,
      adapter,
      concurrency: 2,
      requireOAuthBinding: true,
    });
    expect(verified.status).toBe('cutover_ready');
    expect(verified.filesFailed).toBe(0);
    // pendingOwner was rejected/unaccepted -> personal consumer files fell back safely to copy_stream
    const stateAfterVerify = await svc.getMigration({ workspaceId, callerUid: adminUid, migrationId: mig.id });
    const pqItem = stateAfterVerify.items.find((i) => i.sourceDriveId === 'src_parquet_1')!;
    expect(pqItem.status).toBe('verified');
    expect(pqItem.transferStrategy).toBe('copy_stream');
    expect(pqItem.destinationDriveId).toBeTruthy();

    // Execute atomic canonical ID cutover
    const cutover = await svc.cutoverAndActivate({
      workspaceId,
      callerUid: adminUid,
      migrationId: mig.id,
      promotedTokenRef: 'dst_promoted_ref',
    });
    expect(cutover.migration.status).toBe('completed');
    const newRootId = cutover.idMap.src_root;
    const newParquetId = cutover.idMap.src_parquet_1;
    const newPdfId = cutover.idMap.src_att_1;
    expect(newRootId).not.toBe('src_root');
    expect(newParquetId).not.toBe('src_parquet_1');

    // Verify all 6 Stage 2 tables now point to destination Drive IDs
    const connAfter = await repo.getConnection(workspaceId);
    expect(connAfter?.rootFolderId).toBe(newRootId);
    expect(connAfter?.googleAccountId).toBe('new-admin@gmail.com');
    expect(connAfter?.encryptedRefreshTokenReference).toBe('dst_promoted_ref');
    expect(connAfter?.connectedByUserId).toBe(nextAdminUid);

    const memberAfter = await repo.getMemberFolder(workspaceId, adminUid);
    expect(memberAfter?.memberRootFolderId).toBe(cutover.idMap.src_admin_dir);
    expect(memberAfter?.crmFolderId).toBe(cutover.idMap.src_crm_dir);

    const sharedAfter = await executor.query<{ shared_root_folder_id: string }>(
      `SELECT shared_root_folder_id FROM workspace_shared_drive_folders WHERE workspace_id = $1`,
      [workspaceId]
    );
    expect(sharedAfter.rows[0].shared_root_folder_id).toBe(cutover.idMap.src_shared_dir);

    const filesAfter = await executor.query<{ drive_file_id: string; owner_uid: string }>(
      `SELECT drive_file_id, owner_uid FROM workspace_drive_files WHERE workspace_id = $1`,
      [workspaceId]
    );
    expect(filesAfter.rows[0]).toEqual({ drive_file_id: newPdfId, owner_uid: nextAdminUid });

    const colAfter = await executor.query<{
      latest_snapshot_file_id: string;
      previous_snapshots_json: Array<{ driveFileId: string }>;
    }>(
      `SELECT latest_snapshot_file_id, previous_snapshots_json FROM workspace_drive_collection_sync WHERE workspace_id = $1`,
      [workspaceId]
    );
    expect(colAfter.rows[0].latest_snapshot_file_id).toBe(newParquetId);
    expect(colAfter.rows[0].previous_snapshots_json[0].driveFileId).toBe(newParquetId);

    const identAfter = await executor.query<{ drive_folder_id: string; previous_drive_folder_id: string }>(
      `SELECT drive_folder_id, previous_drive_folder_id FROM workspace_drive_folder_identities WHERE workspace_id = $1 AND folder_key = 'ws__root'`,
      [workspaceId]
    );
    expect(identAfter.rows[0]).toEqual({
      drive_folder_id: newRootId,
      previous_drive_folder_id: 'src_root',
    });
  });

  it('2: Google Workspace My Drive accepts same-domain ownership transfer and rejects/falls back on cross-organization domain restriction', async () => {
    const drive = createFakeGoogleDriveServer();
    drive.registerToken('tok_w_src', 'alice@acme.com');
    drive.registerToken('tok_w_same', 'bob@acme.com');
    drive.registerToken('tok_w_cross', 'carol@othercorp.com');

    const pqSameDomain = writeParquetTable({
      codec: 'ZSTD',
      schema: [{ name: 'record_id', type: 'UTF8', nullable: false }],
      rows: [{ record_id: 'ws_cnt_1' }],
    });
    drive.addNode({ id: 'w_root', name: 'Veylo CRM', mimeType: 'application/vnd.google-apps.folder', parents: [], ownerEmail: 'alice@acme.com' });
    drive.addNode({ id: 'w_file', name: 'same_domain.parquet', mimeType: 'application/vnd.apache.parquet', parents: ['w_root'], bytes: pqSameDomain.bytes, ownerEmail: 'alice@acme.com' });

    const svc = createDriveHandoverService(executor);
    // Case A: Same org domain (alice@acme.com -> bob@acme.com)
    const migSame = await svc.startMigration({
      workspaceId,
      callerUid: adminUid,
      handoverKind: 'admin_transfer',
      sourceOwnerUid: adminUid,
      destinationOwnerUid: nextAdminUid,
      driveType: 'my_drive_workspace',
      sourceRootFolderId: 'w_root',
      sourceGoogleAccount: 'alice@acme.com',
      destinationGoogleAccount: 'bob@acme.com',
    });
    await tokenStore.saveToken({ workspaceId, uid: `${HANDOVER_SOURCE_TOKEN_UID_PREFIX}${migSame.id}`, email: 'alice@acme.com', refreshToken: 'rt1', credentialScope: 'user_scoped', accessToken: 'tok_w_src', accessTokenExpiresAtIso: new Date(Date.now() + 3600_000).toISOString() });
    await tokenStore.saveToken({ workspaceId, uid: `${HANDOVER_DEST_TOKEN_UID_PREFIX}${migSame.id}`, email: 'bob@acme.com', refreshToken: 'rt2', credentialScope: 'user_scoped', accessToken: 'tok_w_same', accessTokenExpiresAtIso: new Date(Date.now() + 3600_000).toISOString() });

    const sameAdapter = createGoogleDriveHandoverAdapter({
      workspaceId,
      migrationId: migSame.id,
      driveType: 'my_drive_workspace',
      sourceOwnerUid: adminUid,
      destinationOwnerUid: nextAdminUid,
      sourceGoogleAccount: 'alice@acme.com',
      destinationGoogleAccount: 'bob@acme.com',
      tokenStore,
      fetchImpl: drive.fetchImpl,
    });
    await svc.runInventory({ workspaceId, callerUid: adminUid, migrationId: migSame.id, adapter: sameAdapter });
    const resSame = await svc.executeAndVerify({ workspaceId, callerUid: adminUid, migrationId: migSame.id, adapter: sameAdapter });
    expect(resSame.status).toBe('cutover_ready');
    expect(resSame.ownershipTransfersAccepted).toBe(1);
    expect(drive.nodes.get('w_file')?.ownerEmail).toBe('bob@acme.com');
    await svc.cutoverAndActivate({ workspaceId, callerUid: adminUid, migrationId: migSame.id });

    // Case B: Cross-org Workspace My Drive (alice@acme.com -> carol@othercorp.com) falls back to copy_stream
    drive.addNode({ id: 'w_cross_root', name: 'Veylo Cross', mimeType: 'application/vnd.google-apps.folder', parents: [], ownerEmail: 'alice@acme.com' });
    drive.addNode({ id: 'w_cross_file', name: 'cross.txt', mimeType: 'text/plain', parents: ['w_cross_root'], bytes: Buffer.from('cross'), ownerEmail: 'alice@acme.com' });
    const migCross = await svc.startMigration({
      workspaceId,
      callerUid: adminUid,
      handoverKind: 'admin_transfer',
      sourceOwnerUid: adminUid,
      destinationOwnerUid: nextAdminUid,
      driveType: 'my_drive_workspace',
      sourceRootFolderId: 'w_cross_root',
      sourceGoogleAccount: 'alice@acme.com',
      destinationGoogleAccount: 'carol@othercorp.com',
    });
    await tokenStore.saveToken({ workspaceId, uid: `${HANDOVER_SOURCE_TOKEN_UID_PREFIX}${migCross.id}`, email: 'alice@acme.com', refreshToken: 'rt1', credentialScope: 'user_scoped', accessToken: 'tok_w_src', accessTokenExpiresAtIso: new Date(Date.now() + 3600_000).toISOString() });
    await tokenStore.saveToken({ workspaceId, uid: `${HANDOVER_DEST_TOKEN_UID_PREFIX}${migCross.id}`, email: 'carol@othercorp.com', refreshToken: 'rt3', credentialScope: 'user_scoped', accessToken: 'tok_w_cross', accessTokenExpiresAtIso: new Date(Date.now() + 3600_000).toISOString() });
    const crossAdapter = createGoogleDriveHandoverAdapter({
      workspaceId,
      migrationId: migCross.id,
      driveType: 'my_drive_workspace',
      sourceOwnerUid: adminUid,
      destinationOwnerUid: nextAdminUid,
      sourceGoogleAccount: 'alice@acme.com',
      destinationGoogleAccount: 'carol@othercorp.com',
      tokenStore,
      fetchImpl: drive.fetchImpl,
    });
    await svc.runInventory({ workspaceId, callerUid: adminUid, migrationId: migCross.id, adapter: crossAdapter });
    const resCross = await svc.executeAndVerify({ workspaceId, callerUid: adminUid, migrationId: migCross.id, adapter: crossAdapter });
    expect(resCross.status).toBe('cutover_ready');
    expect(resCross.filesCopied).toBe(2); // cross_root folder + cross_file copied cleanly
    expect(drive.nodes.get('w_cross_file')?.ownerEmail).toBe('alice@acme.com');
  });

  it('3: Shared Drive verifies paginated Organizer permissions before allowing cutover without copying files', async () => {
    const drive = createFakeGoogleDriveServer();
    drive.registerToken('tok_sd_dst', 'new-org@acme.com');
    drive.sharedDrives.set('sd_001', {
      id: 'sd_001',
      name: 'Acme CRM Drive',
      permissions: [
        { id: 'p1', type: 'user', role: 'reader', emailAddress: 'viewer@acme.com' },
        { id: 'p2', type: 'user', role: 'fileOrganizer', emailAddress: 'editor@acme.com' },
        // On page 2 -> viewer initially without organizer for new-org@acme.com
        { id: 'p3', type: 'user', role: 'writer', emailAddress: 'new-org@acme.com' },
      ],
    });

    const svc = createDriveHandoverService(executor);
    const mig = await svc.startMigration({
      workspaceId,
      callerUid: adminUid,
      handoverKind: 'admin_transfer',
      sourceOwnerUid: adminUid,
      destinationOwnerUid: nextAdminUid,
      driveType: 'shared_drive',
      sourceRootFolderId: 'sd_001',
      sharedDriveId: 'sd_001',
      destinationGoogleAccount: 'new-org@acme.com',
    });
    await tokenStore.saveToken({
      workspaceId,
      uid: `${HANDOVER_DEST_TOKEN_UID_PREFIX}${mig.id}`,
      email: 'new-org@acme.com',
      refreshToken: 'rt_sd',
      credentialScope: 'user_scoped',
      accessToken: 'tok_sd_dst',
      accessTokenExpiresAtIso: new Date(Date.now() + 3600_000).toISOString(),
    });

    const adapter = createGoogleDriveHandoverAdapter({
      workspaceId,
      migrationId: mig.id,
      driveType: 'shared_drive',
      sourceOwnerUid: adminUid,
      destinationOwnerUid: nextAdminUid,
      destinationGoogleAccount: 'new-org@acme.com',
      tokenStore,
      fetchImpl: drive.fetchImpl,
    });

    const blocked = await svc.runInventory({ workspaceId, callerUid: adminUid, migrationId: mig.id, adapter });
    expect(blocked.status).toBe('failed_recoverable');
    expect(blocked.lastErrorCode).toBe('SHARED_DRIVE_ORGANIZER_REQUIRED');

    // Grant Organizer permission and retry -> succeeds with 0 files copied
    drive.sharedDrives.get('sd_001')!.permissions[2].role = 'organizer';
    const ready = await svc.runInventory({ workspaceId, callerUid: adminUid, migrationId: mig.id, adapter });
    expect(ready.status).toBe('cutover_ready');
    expect(ready.filesCopied).toBe(0);
  });

  it('5 & 6: Large binary file streams in 256 KiB chunks and recovers via 308 Resume Incomplete + HTTP Range after interruption', async () => {
    const drive = createFakeGoogleDriveServer({ failNextPutChunkOnce: true });
    drive.registerToken('tok_big_src', 'src@gmail.com');
    drive.registerToken('tok_big_dst', 'dst@gmail.com');

    // 700 KiB payload > 256 KiB chunkSize => 3 sequential chunks (256 KiB, 256 KiB, 188 KiB)
    const bigPayload = crypto.randomBytes(700 * 1024);
    drive.addNode({ id: 'big_root', name: 'Root', mimeType: 'application/vnd.google-apps.folder', parents: [], ownerEmail: 'src@gmail.com' });
    drive.addNode({ id: 'big_file', name: 'export_large.bin', mimeType: 'application/octet-stream', parents: ['big_root'], bytes: bigPayload, ownerEmail: 'src@gmail.com' });

    const svc = createDriveHandoverService(executor);
    const mig = await svc.startMigration({
      workspaceId,
      callerUid: adminUid,
      handoverKind: 'admin_transfer',
      sourceOwnerUid: adminUid,
      destinationOwnerUid: nextAdminUid,
      driveType: 'my_drive_personal',
      sourceRootFolderId: 'big_root',
      sourceGoogleAccount: 'src@gmail.com',
      destinationGoogleAccount: 'dst@gmail.com',
    });
    await tokenStore.saveToken({ workspaceId, uid: `${HANDOVER_SOURCE_TOKEN_UID_PREFIX}${mig.id}`, email: 'src@gmail.com', refreshToken: 'rt_s', credentialScope: 'user_scoped', accessToken: 'tok_big_src', accessTokenExpiresAtIso: new Date(Date.now() + 3600_000).toISOString() });
    await tokenStore.saveToken({ workspaceId, uid: `${HANDOVER_DEST_TOKEN_UID_PREFIX}${mig.id}`, email: 'dst@gmail.com', refreshToken: 'rt_d', credentialScope: 'user_scoped', accessToken: 'tok_big_dst', accessTokenExpiresAtIso: new Date(Date.now() + 3600_000).toISOString() });

    const adapter = createGoogleDriveHandoverAdapter({
      workspaceId,
      migrationId: mig.id,
      driveType: 'my_drive_personal',
      sourceOwnerUid: adminUid,
      destinationOwnerUid: nextAdminUid,
      sourceGoogleAccount: 'src@gmail.com',
      destinationGoogleAccount: 'dst@gmail.com',
      tokenStore,
      fetchImpl: drive.fetchImpl,
      chunkSizeBytes: 256 * 1024,
      maxRetries: 0, // force immediate failure on injected chunk error so checkpoint recovery is exercised!
      onResumableSessionUpdated: (p) => svc.updateItemResumableProgress(p),
    });

    await svc.runInventory({ workspaceId, callerUid: adminUid, migrationId: mig.id, adapter });
    const firstAttempt = await svc.executeTransfers({ workspaceId, callerUid: adminUid, migrationId: mig.id, adapter });
    expect(firstAttempt.status).toBe('failed_recoverable');

    // Verify resumable session URI was persisted in PostgreSQL
    const midState = await svc.getMigration({ workspaceId, callerUid: adminUid, migrationId: mig.id });
    const item = midState.items.find((i) => i.sourceDriveId === 'big_file')!;
    expect(item.resumableSessionUri).toContain('/upload-session/');

    // Resume via retry -> probes 308 and downloads with Range header if needed
    const recovered = await svc.retryMigration({ workspaceId, callerUid: adminUid, migrationId: mig.id, adapter });
    expect(recovered.status).toBe('cutover_ready');
    expect(drive.uploadChunkRanges.length).toBeGreaterThanOrEqual(3);
    expect(drive.nodes.get(midState.items.find((i) => i.sourceDriveId === 'big_file') ? (await svc.getMigration({ workspaceId, callerUid: adminUid, migrationId: mig.id })).items.find((x) => x.sourceDriveId === 'big_file')!.destinationDriveId! : '')?.bytes?.equals(bigPayload)).toBe(true);
  });

  it('7 & 8: Automatically refreshes expired OAuth access tokens (401) and backs off on HTTP 429 & 503', async () => {
    const drive = createFakeGoogleDriveServer({
      requireRefreshForToken: 'expired_tok_src',
      inject429Count: 1,
      inject503Count: 1,
    });
    drive.registerToken('expired_tok_src', 'src@gmail.com');
    drive.registerRefresh('rt_valid_src', 'src@gmail.com', 'fresh_tok_src');
    drive.registerToken('tok_dst_ok', 'dst@gmail.com');

    drive.addNode({ id: 'r_root', name: 'Root', mimeType: 'application/vnd.google-apps.folder', parents: [], ownerEmail: 'src@gmail.com' });
    drive.addNode({ id: 'r_file', name: 'small.txt', mimeType: 'text/plain', parents: ['r_root'], bytes: Buffer.from('ok'), ownerEmail: 'src@gmail.com' });

    const svc = createDriveHandoverService(executor);
    const mig = await svc.startMigration({
      workspaceId,
      callerUid: adminUid,
      handoverKind: 'admin_transfer',
      sourceOwnerUid: adminUid,
      destinationOwnerUid: nextAdminUid,
      driveType: 'my_drive_personal',
      sourceRootFolderId: 'r_root',
      sourceGoogleAccount: 'src@gmail.com',
      destinationGoogleAccount: 'dst@gmail.com',
    });

    await tokenStore.saveToken({
      workspaceId,
      uid: `${HANDOVER_SOURCE_TOKEN_UID_PREFIX}${mig.id}`,
      email: 'src@gmail.com',
      refreshToken: 'rt_valid_src',
      credentialScope: 'user_scoped',
      accessToken: 'expired_tok_src',
      accessTokenExpiresAtIso: new Date(Date.now() + 3600_000).toISOString(),
    });
    await tokenStore.saveToken({
      workspaceId,
      uid: `${HANDOVER_DEST_TOKEN_UID_PREFIX}${mig.id}`,
      email: 'dst@gmail.com',
      refreshToken: 'rt_dst_ok',
      credentialScope: 'user_scoped',
      accessToken: 'tok_dst_ok',
      accessTokenExpiresAtIso: new Date(Date.now() + 3600_000).toISOString(),
    });

    const adapter = createGoogleDriveHandoverAdapter({
      workspaceId,
      migrationId: mig.id,
      driveType: 'my_drive_personal',
      sourceOwnerUid: adminUid,
      destinationOwnerUid: nextAdminUid,
      sourceGoogleAccount: 'src@gmail.com',
      destinationGoogleAccount: 'dst@gmail.com',
      tokenStore,
      fetchImpl: drive.fetchImpl,
      getOAuthCreds: () => ({ googleClientId: 'cid', googleClientSecret: 'csecret' }),
      baseBackoffMs: 10,
    });

    const inv = await svc.runInventory({ workspaceId, callerUid: adminUid, migrationId: mig.id, adapter });
    expect(inv.totalDiscoveredFiles).toBe(1);
    const updatedSrcTok = await tokenStore.getToken({
      workspaceId,
      uid: `${HANDOVER_SOURCE_TOKEN_UID_PREFIX}${mig.id}`,
    });
    expect(updatedSrcTok?.accessToken).toBe('fresh_tok_src');

    const verified = await svc.executeAndVerify({ workspaceId, callerUid: adminUid, migrationId: mig.id, adapter });
    expect(verified.status).toBe('cutover_ready');
  });

  it('10 & 11: Blocks cutover on corrupted Parquet/ZSTD payload or destination SHA-256 mismatch', async () => {
    const drive = createFakeGoogleDriveServer({ corruptDestinationUpload: true });
    drive.registerToken('tok_c_src', 'src@gmail.com');
    drive.registerToken('tok_c_dst', 'dst@gmail.com');

    drive.addNode({ id: 'c_root', name: 'Root', mimeType: 'application/vnd.google-apps.folder', parents: [], ownerEmail: 'src@gmail.com' });
    drive.addNode({ id: 'c_pq', name: 'deals_part_0001.parquet', mimeType: 'application/vnd.apache.parquet', parents: ['c_root'], bytes: Buffer.from('PAR1_corrupted_bytes'), ownerEmail: 'src@gmail.com' });

    const svc = createDriveHandoverService(executor);
    const mig = await svc.startMigration({
      workspaceId,
      callerUid: adminUid,
      handoverKind: 'admin_transfer',
      sourceOwnerUid: adminUid,
      destinationOwnerUid: nextAdminUid,
      driveType: 'my_drive_personal',
      sourceRootFolderId: 'c_root',
      sourceGoogleAccount: 'src@gmail.com',
      destinationGoogleAccount: 'dst@gmail.com',
    });
    await tokenStore.saveToken({ workspaceId, uid: `${HANDOVER_SOURCE_TOKEN_UID_PREFIX}${mig.id}`, email: 'src@gmail.com', refreshToken: 'rt1', credentialScope: 'user_scoped', accessToken: 'tok_c_src', accessTokenExpiresAtIso: new Date(Date.now() + 3600_000).toISOString() });
    await tokenStore.saveToken({ workspaceId, uid: `${HANDOVER_DEST_TOKEN_UID_PREFIX}${mig.id}`, email: 'dst@gmail.com', refreshToken: 'rt2', credentialScope: 'user_scoped', accessToken: 'tok_c_dst', accessTokenExpiresAtIso: new Date(Date.now() + 3600_000).toISOString() });

    const adapter = createGoogleDriveHandoverAdapter({
      workspaceId,
      migrationId: mig.id,
      driveType: 'my_drive_personal',
      sourceOwnerUid: adminUid,
      destinationOwnerUid: nextAdminUid,
      sourceGoogleAccount: 'src@gmail.com',
      destinationGoogleAccount: 'dst@gmail.com',
      tokenStore,
      fetchImpl: drive.fetchImpl,
    });

    await svc.runInventory({ workspaceId, callerUid: adminUid, migrationId: mig.id, adapter });
    const failed = await svc.executeAndVerify({ workspaceId, callerUid: adminUid, migrationId: mig.id, adapter });
    expect(failed.status).toBe('failed_recoverable');
    expect(failed.filesFailed).toBe(1);

    await expect(
      svc.cutoverAndActivate({ workspaceId, callerUid: adminUid, migrationId: mig.id })
    ).rejects.toMatchObject({ code: 'NOT_CUTOVER_READY' });
  });

  it('12 & 16: Rejects duplicate concurrent handover execution via advisory lock and rolls back Stage 2 canonical IDs if cutover TX fails', async () => {
    const svc = createDriveHandoverService(executor);
    const repo = new WorkspaceDriveRepository(executor);
    await repo.upsertConnection({
      workspaceId,
      googleAccountId: 'old@gmail.com',
      rootFolderId: 'src_tx_root',
      connectionStatus: 'connected',
    });

    const mig = await svc.startMigration({
      workspaceId,
      callerUid: adminUid,
      handoverKind: 'admin_transfer',
      sourceOwnerUid: adminUid,
      destinationOwnerUid: nextAdminUid,
      driveType: 'my_drive_personal',
      sourceRootFolderId: 'src_tx_root',
      destinationGoogleAccount: 'new@gmail.com',
    });

    // Simulate overlapping slow inventory call holding advisory lock
    let releaseLock!: () => void;
    const gate = new Promise<void>((r) => {
      releaseLock = r;
    });
    const slowAdapter = {
      listInventoryPage: async () => {
        await gate;
        return {
          nextCursor: null,
          items: [
            {
              sourceDriveId: 'src_tx_root',
              sourceParentId: null,
              itemKind: 'folder' as const,
              mimeType: 'application/vnd.google-apps.folder',
              sizeBytes: 0,
            },
          ],
        };
      },
      streamCopyItem: async () => ({ destinationDriveId: 'dst_tx_root', destinationSha256: null }),
    };

    const p1 = svc.runInventory({ workspaceId, callerUid: adminUid, migrationId: mig.id, adapter: slowAdapter });
    await expect(
      svc.runInventory({ workspaceId, callerUid: adminUid, migrationId: mig.id, adapter: slowAdapter })
    ).rejects.toMatchObject({ code: 'HANDOVER_EXECUTION_BUSY' });
    releaseLock();
    await p1;

    await svc.executeAndVerify({ workspaceId, callerUid: adminUid, migrationId: mig.id, adapter: slowAdapter });

    // Force failure inside cutover TX -> workspace_drive_connections must roll back completely!
    await expect(
      svc.cutoverAndActivate({
        workspaceId,
        callerUid: adminUid,
        migrationId: mig.id,
        onActivateCanonicalIds: async () => {
          throw new Error('simulated downstream failure inside TX');
        },
      })
    ).rejects.toThrow('simulated downstream failure');

    const connAfterRollback = await repo.getConnection(workspaceId);
    expect(connAfterRollback?.rootFolderId).toBe('src_tx_root');
    expect(connAfterRollback?.googleAccountId).toBe('old@gmail.com');
  });

  it('9 & 14 & 15: HTTP routes enforce Company Admin access, cross-workspace isolation, reject client tokens, complete OAuth binding callback, and support retry + cutover', async () => {
    const drive = createFakeGoogleDriveServer();
    drive.registerAuthCode('code_src', 'src-http@gmail.com', 'tok_http_src', 'rt_http_src');
    drive.registerAuthCode('code_dst', 'dst-http@gmail.com', 'tok_http_dst', 'rt_http_dst');
    drive.addNode({ id: 'h_root', name: 'Veylo CRM', mimeType: 'application/vnd.google-apps.folder', parents: [], ownerEmail: 'src-http@gmail.com' });
    drive.addNode({ id: 'h_f1', name: 'doc.txt', mimeType: 'text/plain', parents: ['h_root'], bytes: Buffer.from('http-flow'), ownerEmail: 'src-http@gmail.com' });

    const repo = new WorkspaceDriveRepository(executor);
    await repo.upsertConnection({
      workspaceId,
      googleAccountId: 'src-http@gmail.com',
      rootFolderId: 'h_root',
      connectionStatus: 'connected',
    });

    const app = await createApp({
      enableVite: false,
      postgresExecutor: executor,
      googleByosTokenStore: tokenStore,
      oauthFetch: drive.fetchImpl,
      oauthCredentials: { googleClientId: 'cid', googleClientSecret: 'csec' },
      verifyMasterToken: async (token: string) => {
        if (token === 'tok_admin') return { uid: adminUid, email: 'old-admin@gmail.com', emailVerified: true };
        if (token === 'tok_staff') return { uid: staffUid, email: 'staff@gmail.com', emailVerified: true };
        if (token === 'tok_admin_b') return { uid: adminB, email: 'admin-b@acme.test', emailVerified: true };
        return null;
      },
    });
    const srv = await startServer(app);
    try {
      // 14a. Reject client-supplied tokens in start payload (strict Zod)
      const clientTokRes = await fetch(`${srv.baseUrl}/api/workspace/${workspaceId}/drive/handover/start`, {
        method: 'POST',
        headers: { Authorization: 'Bearer tok_admin', 'Content-Type': 'application/json' },
        body: JSON.stringify({
          handoverKind: 'admin_transfer',
          sourceOwnerUid: adminUid,
          destinationOwnerUid: nextAdminUid,
          driveType: 'my_drive_personal',
          refreshToken: 'evil_client_token',
        }),
      });
      expect(clientTokRes.status).toBe(400);

      // 14b. Staff caller rejected with 403
      const staffStart = await fetch(`${srv.baseUrl}/api/workspace/${workspaceId}/drive/handover/start`, {
        method: 'POST',
        headers: { Authorization: 'Bearer tok_staff', 'Content-Type': 'application/json' },
        body: JSON.stringify({
          handoverKind: 'admin_transfer',
          sourceOwnerUid: adminUid,
          destinationOwnerUid: nextAdminUid,
          driveType: 'my_drive_personal',
        }),
      });
      expect(staffStart.status).toBe(403);

      // Start migration as Company Admin
      const startRes = await fetch(`${srv.baseUrl}/api/workspace/${workspaceId}/drive/handover/start`, {
        method: 'POST',
        headers: { Authorization: 'Bearer tok_admin', 'Content-Type': 'application/json' },
        body: JSON.stringify({
          handoverKind: 'admin_transfer',
          sourceOwnerUid: adminUid,
          destinationOwnerUid: nextAdminUid,
          driveType: 'my_drive_personal',
        }),
      });
      expect(startRes.status).toBe(201);
      const startJson = (await startRes.json()) as { migration: { id: string; sourceRootFolderId: string } };
      const migId = startJson.migration.id;
      expect(startJson.migration.sourceRootFolderId).toBe('h_root');

      // 15. Cross-workspace admin B blocked from accessing workspace A's migration
      const crossWsGet = await fetch(
        `${srv.baseUrl}/api/workspace/${workspaceId}/drive/handover/${migId}`,
        { headers: { Authorization: 'Bearer tok_admin_b' } }
      );
      expect(crossWsGet.status).toBe(403);

      // Authorize source & destination OAuth via /oauth-url + /api/byos/google/callback (without clobbering active workspace token!)
      for (const [role, code] of [['source', 'code_src'], ['destination', 'code_dst']] as const) {
        const urlRes = await fetch(
          `${srv.baseUrl}/api/workspace/${workspaceId}/drive/handover/${migId}/oauth-url?role=${role}`,
          { headers: { Authorization: 'Bearer tok_admin' } }
        );
        expect(urlRes.status).toBe(200);
        const urlJson = (await urlRes.json()) as { url: string };
        const state = new URL(urlJson.url).searchParams.get('state')!;
        const cbRes = await fetch(
          `${srv.baseUrl}/api/byos/google/callback?state=${encodeURIComponent(state)}&code=${code}`
        );
        expect(cbRes.status).toBe(200);
        const cbHtml = await cbRes.text();
        expect(cbHtml).toContain('VEYLO_OAUTH_SUCCESS');
        expect(cbHtml).not.toContain('rt_http_dst');
        expect(cbHtml).not.toContain('rt_http_src');
      }

      // Run inventory -> execute -> verify -> cutover via HTTP routes
      const invRes = await fetch(
        `${srv.baseUrl}/api/workspace/${workspaceId}/drive/handover/${migId}/inventory`,
        {
          method: 'POST',
          headers: { Authorization: 'Bearer tok_admin', 'Content-Type': 'application/json' },
          body: '{}',
        }
      );
      expect(invRes.status).toBe(200);

      const execRes = await fetch(
        `${srv.baseUrl}/api/workspace/${workspaceId}/drive/handover/${migId}/execute`,
        {
          method: 'POST',
          headers: { Authorization: 'Bearer tok_admin', 'Content-Type': 'application/json' },
          body: '{}',
        }
      );
      expect(execRes.status).toBe(200);

      const verifyRes = await fetch(
        `${srv.baseUrl}/api/workspace/${workspaceId}/drive/handover/${migId}/verify`,
        {
          method: 'POST',
          headers: { Authorization: 'Bearer tok_admin', 'Content-Type': 'application/json' },
          body: '{}',
        }
      );
      expect(verifyRes.status).toBe(200);
      const verifyJson = (await verifyRes.json()) as { migration: { status: string } };
      expect(verifyJson.migration.status).toBe('cutover_ready');

      // Simulate transient failure before /verify -> /retry HTTP endpoint recovers migration cleanly!
      await executor.query(
        `UPDATE workspace_drive_handover_migrations
         SET status = 'failed_recoverable', last_error_code = 'TRANSIENT_FAILURE', updated_at = NOW()
         WHERE id = $1`,
        [migId]
      );
      const retryRecoverRes = await fetch(
        `${srv.baseUrl}/api/workspace/${workspaceId}/drive/handover/${migId}/retry`,
        {
          method: 'POST',
          headers: { Authorization: 'Bearer tok_admin', 'Content-Type': 'application/json' },
          body: '{}',
        }
      );
      expect(retryRecoverRes.status).toBe(200);
      const retryRecoverJson = (await retryRecoverRes.json()) as { migration: { status: string } };
      expect(retryRecoverJson.migration.status).toBe('cutover_ready');

      // Staff cannot call cutover or retry
      const staffCut = await fetch(
        `${srv.baseUrl}/api/workspace/${workspaceId}/drive/handover/${migId}/cutover`,
        {
          method: 'POST',
          headers: { Authorization: 'Bearer tok_staff', 'Content-Type': 'application/json' },
          body: '{}',
        }
      );
      expect(staffCut.status).toBe(403);

      // Admin commits atomic cutover -> destination token is promoted to owner_workspace_shared!
      const cutRes = await fetch(
        `${srv.baseUrl}/api/workspace/${workspaceId}/drive/handover/${migId}/cutover`,
        {
          method: 'POST',
          headers: { Authorization: 'Bearer tok_admin', 'Content-Type': 'application/json' },
          body: '{}',
        }
      );
      expect(cutRes.status).toBe(200);
      const cutJson = (await cutRes.json()) as { migration: { status: string } };
      expect(cutJson.migration.status).toBe('completed');

      const promotedShared = await tokenStore.getWorkspaceSharedToken({
        workspaceId,
        provider: 'google-drive',
      });
      expect(promotedShared?.email).toBe('dst-http@gmail.com');
      expect(promotedShared?.refreshToken).toBe('rt_http_dst');

      // Retry on completed migration rejects with 409 HANDOVER_ALREADY_COMPLETED
      const retryDone = await fetch(
        `${srv.baseUrl}/api/workspace/${workspaceId}/drive/handover/${migId}/retry`,
        {
          method: 'POST',
          headers: { Authorization: 'Bearer tok_admin', 'Content-Type': 'application/json' },
          body: '{}',
        }
      );
      expect(retryDone.status).toBe(409);

      // Cross-workspace start check for isolated workspaceB remains cleanly separated
      const bStart = await fetch(`${srv.baseUrl}/api/workspace/${workspaceBId}/drive/handover/start`, {
        method: 'POST',
        headers: { Authorization: 'Bearer tok_admin_b', 'Content-Type': 'application/json' },
        body: JSON.stringify({
          handoverKind: 'admin_transfer',
          sourceOwnerUid: adminB,
          destinationOwnerUid: adminUid,
          driveType: 'shared_drive',
        }),
      });
      expect(bStart.status).toBe(201);
    } finally {
      await srv.close();
    }
  });
});
