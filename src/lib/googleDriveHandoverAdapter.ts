import crypto from 'node:crypto';
import type { GoogleByosTokenStore, StoredGoogleByosToken } from './googleByosTokens.ts';
import { readParquetTable } from './parquetCodec.ts';
import { redactSecretsForLog } from './sanitization.ts';
import type {
  DriveHandoverAdapter,
  DriveHandoverDriveType,
  DriveHandoverItem,
  DriveInventoryEntry,
} from './driveHandoverService.ts';
import { DRIVE_FOLDER_MIME } from './driveFolderRegistry.ts';

export const HANDOVER_SOURCE_TOKEN_UID_PREFIX = 'handover_src_';
export const HANDOVER_DEST_TOKEN_UID_PREFIX = 'handover_dst_';
export const GOOGLE_DRIVE_BYOS_OAUTH_SCOPE = 'https://www.googleapis.com/auth/drive.file';

export interface DriveFileScopeCompatibilitySummary {
  oauthScope: typeof GOOGLE_DRIVE_BYOS_OAUTH_SCOPE;
  supportedOperations: string[];
  exportConversionFallbackTypes: string[];
  operationsRequiringManualConsentOrBroaderScope: string[];
}

const GOOGLE_NATIVE_EXPORT_FALLBACK: Record<string, { exportMimeType: string; label: string }> = {
  'application/vnd.google-apps.document': {
    exportMimeType: 'application/vnd.openxmlformats-officedocument.wordprocessingml.document',
    label: 'Google Docs (.docx)',
  },
  'application/vnd.google-apps.spreadsheet': {
    exportMimeType: 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',
    label: 'Google Sheets (.xlsx)',
  },
  'application/vnd.google-apps.presentation': {
    exportMimeType: 'application/vnd.openxmlformats-officedocument.presentationml.presentation',
    label: 'Google Slides (.pptx)',
  },
  'application/vnd.google-apps.drawing': {
    exportMimeType: 'image/svg+xml',
    label: 'Google Drawing (.svg)',
  },
};

export function describeDriveFileScopeCompatibility(): DriveFileScopeCompatibilitySummary {
  return {
    oauthScope: GOOGLE_DRIVE_BYOS_OAUTH_SCOPE,
    supportedOperations: [
      'App-created workspace folders, Parquet/ZSTD snapshots, JSONL journals, manifests, and attachments uploaded through Veylo',
      'Streaming binary file copy (source download -> destination resumable upload) preserving folder hierarchy and SHA-256 checksums',
      'Same-app-created Workspace My Drive files when ownership transfers and destination OAuth holds app-file visibility',
    ],
    exportConversionFallbackTypes: Object.keys(GOOGLE_NATIVE_EXPORT_FALLBACK),
    operationsRequiringManualConsentOrBroaderScope: [
      'Pre-existing Drive files/folders created outside Veylo (not opened via Google Picker/Drive UI for this client ID)',
      'Non-exportable native Google items (Forms, Sites, Maps, Apps Script) when destination files.copy returns 403/404 under drive.file',
      'Consumer @gmail.com ownership transfer acceptance (Google requires recipient pendingOwner email consent unless copied)',
      'Shared Drive organizer /drives/{id} and /permissions inspection when destination OAuth lacks drive.file visibility on that Shared Drive',
    ],
  };
}

// Google Drive resumable upload chunks must be a multiple of 256 KiB (except the final chunk).
export const DEFAULT_RESUMABLE_CHUNK_BYTES = 5 * 1024 * 1024; // 5 MiB (20 * 256 KiB)
const PARQUET_VERIFY_MAX_BYTES = 128 * 1024 * 1024; // Guard against unbounded buffer allocation

export interface HandoverOAuthTokenRef {
  uid: string;
  email: string | null;
  accessToken: string;
  tokenRef: string;
}

export class GoogleDriveAdapterHttpError extends Error {
  readonly status: number;
  readonly retryAfterMs: number | null;
  constructor(status: number, message: string, retryAfterMs: number | null = null) {
    super(message);
    this.name = 'GoogleDriveAdapterHttpError';
    this.status = status;
    this.retryAfterMs = retryAfterMs;
  }
}

function extractEmailDomain(email: string | null | undefined): string {
  const clean = String(email || '').trim().toLowerCase();
  const atIdx = clean.lastIndexOf('@');
  return atIdx > 0 ? clean.slice(atIdx + 1) : '';
}

function isConsumerGoogleDomain(domain: string): boolean {
  return domain === 'gmail.com' || domain === 'googlemail.com';
}

export function parseDriveRetryAfterMs(
  headerVal: string | null,
  attempt: number,
  baseBackoffMs = 300,
  maxBackoffMs = 15_000
): number {
  if (headerVal) {
    const secs = Number(headerVal.trim());
    if (Number.isFinite(secs) && secs >= 0) {
      return Math.min(maxBackoffMs, Math.max(20, Math.round(secs * 1000)));
    }
    const parsedDate = Date.parse(headerVal);
    if (!Number.isNaN(parsedDate)) {
      return Math.min(maxBackoffMs, Math.max(20, parsedDate - Date.now()));
    }
  }
  const exp = Math.min(maxBackoffMs, baseBackoffMs * Math.pow(2, attempt));
  const jitter = Math.floor(Math.random() * Math.max(10, Math.round(exp * 0.25)));
  return Math.min(maxBackoffMs, Math.max(20, exp + jitter));
}

function parseUploadedRangeEnd(rangeHeader: string | null): number | null {
  if (!rangeHeader) return null;
  const match = rangeHeader.match(/bytes=(\d+)-(\d+)/i);
  if (!match) return null;
  const end = Number(match[2]);
  return Number.isFinite(end) && end >= 0 ? end : null;
}

export interface CreateGoogleDriveHandoverAdapterOptions {
  workspaceId: string;
  migrationId: string;
  driveType: DriveHandoverDriveType;
  sourceOwnerUid: string;
  destinationOwnerUid: string;
  sourceGoogleAccount?: string | null;
  destinationGoogleAccount?: string | null;
  tokenStore: GoogleByosTokenStore;
  fetchImpl?: typeof fetch;
  getOAuthCreds?: () => {
    googleClientId?: string;
    googleClientSecret?: string;
  };
  chunkSizeBytes?: number;
  maxRetries?: number;
  baseBackoffMs?: number;
  maxBackoffMs?: number;
  nowMs?: () => number;
  onResumableSessionUpdated?: (params: {
    migrationId: string;
    sourceDriveId: string;
    resumableSessionUri: string | null;
    bytesTransferred: number;
    sourceSha256?: string | null;
  }) => Promise<void>;
}

interface DriveFileApiRecord {
  id: string;
  name?: string;
  mimeType?: string;
  size?: string;
  parents?: string[];
  trashed?: boolean;
  md5Checksum?: string;
  sha256Checksum?: string;
  ownedByMe?: boolean;
  driveId?: string;
  owners?: Array<{ emailAddress?: string; me?: boolean }>;
  capabilities?: {
    canCopy?: boolean;
    canShare?: boolean;
    canEdit?: boolean;
  };
  shortcutDetails?: {
    targetId?: string;
    targetMimeType?: string;
  };
}

export function createGoogleDriveHandoverAdapter(
  options: CreateGoogleDriveHandoverAdapterOptions
): DriveHandoverAdapter {
  const fetchImpl = options.fetchImpl ?? fetch;
  const chunkSizeBytes = Math.max(
    256 * 1024,
    Math.floor((options.chunkSizeBytes ?? DEFAULT_RESUMABLE_CHUNK_BYTES) / (256 * 1024)) *
      (256 * 1024)
  );
  const maxRetries = Math.max(0, Math.min(8, options.maxRetries ?? 4));
  const baseBackoffMs = Math.max(10, options.baseBackoffMs ?? 250);
  const maxBackoffMs = Math.max(baseBackoffMs, options.maxBackoffMs ?? 15_000);
  const nowMs = options.nowMs ?? (() => Date.now());

  const getOAuthCreds = () =>
    options.getOAuthCreds?.() ?? {
      googleClientId: (process.env.GOOGLE_OAUTH_CLIENT_ID || '').trim(),
      googleClientSecret: (process.env.GOOGLE_OAUTH_CLIENT_SECRET || '').trim(),
    };

  const resolveBoundStoredToken = async (
    role: 'source' | 'destination'
  ): Promise<{ stored: StoredGoogleByosToken; storageUid: string }> => {
    const dedicatedUid =
      role === 'source'
        ? `${HANDOVER_SOURCE_TOKEN_UID_PREFIX}${options.migrationId}`
        : `${HANDOVER_DEST_TOKEN_UID_PREFIX}${options.migrationId}`;

    const dedicated = await options.tokenStore.getToken({
      workspaceId: options.workspaceId,
      uid: dedicatedUid,
      provider: 'google-drive',
    });
    if (dedicated) {
      return { stored: dedicated, storageUid: dedicatedUid };
    }

    if (role === 'source') {
      const ownerSpecific = await options.tokenStore.getToken({
        workspaceId: options.workspaceId,
        uid: options.sourceOwnerUid,
        provider: 'google-drive',
      });
      if (ownerSpecific) {
        return { stored: ownerSpecific, storageUid: options.sourceOwnerUid };
      }
      const shared = await options.tokenStore.getWorkspaceSharedToken({
        workspaceId: options.workspaceId,
        provider: 'google-drive',
      });
      if (shared) {
        if (
          options.sourceGoogleAccount &&
          shared.email &&
          shared.email.toLowerCase() !== options.sourceGoogleAccount.toLowerCase()
        ) {
          throw new GoogleDriveAdapterHttpError(
            403,
            `Workspace Drive connection belongs to ${shared.email}, not bound source account ${options.sourceGoogleAccount}.`
          );
        }
        return { stored: shared, storageUid: shared.uid || options.workspaceId };
      }
    } else {
      const destSpecific = await options.tokenStore.getToken({
        workspaceId: options.workspaceId,
        uid: options.destinationOwnerUid,
        provider: 'google-drive',
      });
      if (destSpecific) {
        return { stored: destSpecific, storageUid: options.destinationOwnerUid };
      }
    }

    throw new GoogleDriveAdapterHttpError(
      401,
      role === 'source'
        ? 'Source Google Drive OAuth credential is not bound to this handover migration.'
        : 'Destination Google Drive OAuth credential is not bound to this handover migration.'
    );
  };

  const getAccessToken = async (
    role: 'source' | 'destination',
    forceRefresh = false
  ): Promise<{ accessToken: string; email: string | null }> => {
    const { stored, storageUid } = await resolveBoundStoredToken(role);
    const expiresAtMs = stored.accessTokenExpiresAtIso
      ? Date.parse(stored.accessTokenExpiresAtIso)
      : 0;
    const stillValid =
      !forceRefresh &&
      Boolean(stored.accessToken) &&
      Number.isFinite(expiresAtMs) &&
      expiresAtMs > nowMs() + 60_000;
    if (stillValid && stored.accessToken) {
      return { accessToken: stored.accessToken, email: stored.email };
    }

    const creds = getOAuthCreds();
    if (!creds.googleClientId || !creds.googleClientSecret || !stored.refreshToken) {
      if (stored.accessToken && !forceRefresh) {
        return { accessToken: stored.accessToken, email: stored.email };
      }
      throw new GoogleDriveAdapterHttpError(
        401,
        `Google OAuth credentials for ${role} cannot be refreshed. Re-authorize ${role} Google Drive.`
      );
    }

    const refreshBody = new URLSearchParams({
      client_id: creds.googleClientId,
      client_secret: creds.googleClientSecret,
      refresh_token: stored.refreshToken,
      grant_type: 'refresh_token',
    });

    const resp = await fetchImpl('https://oauth2.googleapis.com/token', {
      method: 'POST',
      headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
      body: refreshBody.toString(),
    });
    const data = (await resp.json().catch(() => ({}))) as {
      access_token?: string;
      expires_in?: number;
      error?: string;
    };
    if (!resp.ok || !data.access_token) {
      throw new GoogleDriveAdapterHttpError(
        401,
        `Google OAuth token refresh failed for ${role} (${data.error || resp.status}). Re-authorize Google Drive.`
      );
    }

    const nextExpiresIso = new Date(
      nowMs() + Math.max(300, Number(data.expires_in) || 3500) * 1000
    ).toISOString();
    await options.tokenStore.saveToken({
      workspaceId: options.workspaceId,
      uid: storageUid,
      email: stored.email,
      refreshToken: stored.refreshToken,
      provider: 'google-drive',
      credentialScope: stored.credentialScope,
      accessToken: data.access_token,
      accessTokenExpiresAtIso: nextExpiresIso,
    });

    return { accessToken: data.access_token, email: stored.email };
  };

  const driveFetch = async (
    role: 'source' | 'destination',
    url: string,
    init: RequestInit & { duplex?: 'half' } = {},
    opts: { allowStatuses?: number[]; includeAuth?: boolean } = {}
  ): Promise<Response> => {
    const includeAuth = opts.includeAuth !== false;
    let refreshedAfter401 = false;
    let attempt = 0;

    while (true) {
      let tokenHeader: Record<string, string> = {};
      if (includeAuth) {
        const tok = await getAccessToken(role, refreshedAfter401);
        tokenHeader = { Authorization: `Bearer ${tok.accessToken}` };
      }

      const headers = new Headers(init.headers || {});
      for (const [k, v] of Object.entries(tokenHeader)) {
        headers.set(k, v);
      }

      let resp: Response;
      try {
        resp = await fetchImpl(url, { ...init, headers });
      } catch (netErr) {
        if (attempt < maxRetries) {
          const wait = parseDriveRetryAfterMs(null, attempt, baseBackoffMs, maxBackoffMs);
          attempt += 1;
          await new Promise((r) => setTimeout(r, wait));
          continue;
        }
        throw new GoogleDriveAdapterHttpError(
          503,
          `Google Drive network error: ${redactSecretsForLog(
            netErr instanceof Error ? netErr.message : String(netErr)
          )}`
        );
      }

      if (opts.allowStatuses?.includes(resp.status)) {
        return resp;
      }

      if (resp.status === 401 && includeAuth && !refreshedAfter401) {
        refreshedAfter401 = true;
        await resp.body?.cancel?.().catch(() => undefined);
        continue;
      }

      if ((resp.status === 429 || resp.status >= 500) && attempt < maxRetries) {
        const retryAfterMs = parseDriveRetryAfterMs(
          resp.headers.get('Retry-After'),
          attempt,
          baseBackoffMs,
          maxBackoffMs
        );
        await resp.body?.cancel?.().catch(() => undefined);
        attempt += 1;
        await new Promise((r) => setTimeout(r, retryAfterMs));
        continue;
      }

      if (!resp.ok) {
        const errText = await resp.text().catch(() => '');
        throw new GoogleDriveAdapterHttpError(
          resp.status,
          `Google Drive API request failed (${resp.status}): ${redactSecretsForLog(errText).slice(0, 200)}`
        );
      }

      return resp;
    }
  };

  const fetchNodeMeta = async (
    role: 'source' | 'destination',
    fileId: string,
    extraFields = ''
  ): Promise<DriveFileApiRecord | null> => {
    const baseFields =
      'id,name,mimeType,size,parents,trashed,md5Checksum,sha256Checksum,ownedByMe,driveId,owners(emailAddress,me),capabilities(canCopy,canShare,canEdit),shortcutDetails(targetId,targetMimeType)';
    const fields = extraFields ? `${baseFields},${extraFields}` : baseFields;
    const resp = await driveFetch(
      role,
      `https://www.googleapis.com/drive/v3/files/${encodeURIComponent(fileId)}?supportsAllDrives=true&fields=${encodeURIComponent(fields)}`,
      { method: 'GET' },
      { allowStatuses: [404] }
    );
    if (resp.status === 404) return null;
    return (await resp.json()) as DriveFileApiRecord;
  };

  return {
    supportsFolderQueueTraversal: true,

    async verifySharedDriveOrganizer({ sharedDriveId, destinationGoogleAccount }) {
      const cleanDriveId = String(sharedDriveId || '').trim();
      const targetEmail = String(destinationGoogleAccount || '').trim().toLowerCase();
      if (!cleanDriveId) {
        return { isOrganizer: false, reason: 'Shared Drive ID is required for Shared Drive handover verification.' };
      }

      // Strictly require DESTINATION credentials for Shared Drive organizer verification.
      // NEVER fall back to source credentials to satisfy destination authorization.
      try {
        await getAccessToken('destination');
      } catch (authErr) {
        const msg =
          authErr instanceof Error
            ? authErr.message
            : 'Destination Google Drive OAuth authorization is required.';
        return {
          isOrganizer: false,
          errorCode: 'DESTINATION_OAUTH_REQUIRED',
          reason: `${msg} Source credentials cannot satisfy destination Shared Drive verification.`,
        };
      }

      const driveResp = await driveFetch(
        'destination',
        `https://www.googleapis.com/drive/v3/drives/${encodeURIComponent(cleanDriveId)}?fields=${encodeURIComponent('id,name,capabilities')}`,
        { method: 'GET' },
        { allowStatuses: [403, 404] }
      );
      if (driveResp.status === 404) {
        return {
          isOrganizer: false,
          errorCode: 'SHARED_DRIVE_ORGANIZER_REQUIRED',
          reason:
            'Shared Drive was not found or is not visible to the destination account under drive.file OAuth scope. Grant Organizer access and authorize the Shared Drive for Veylo.',
        };
      }
      if (driveResp.status === 403) {
        return {
          isOrganizer: false,
          errorCode: 'SHARED_DRIVE_ORGANIZER_REQUIRED',
          reason:
            'Destination Google account lacks permission on this Shared Drive (or drive.file scope cannot inspect it yet).',
        };
      }

      let pageToken: string | null = null;
      const seenPages = new Set<string>();
      do {
        const qp = new URLSearchParams({
          supportsAllDrives: 'true',
          pageSize: '100',
          fields: 'nextPageToken,permissions(id,type,role,emailAddress,deleted)',
        });
        if (pageToken) qp.set('pageToken', pageToken);

        const permResp = await driveFetch(
          'destination',
          `https://www.googleapis.com/drive/v3/files/${encodeURIComponent(cleanDriveId)}/permissions?${qp.toString()}`,
          { method: 'GET' },
          { allowStatuses: [403] }
        );
        if (permResp.status === 403) {
          return {
            isOrganizer: false,
            errorCode: 'SHARED_DRIVE_ORGANIZER_REQUIRED',
            reason:
              'Destination Google account lacks Organizer permission to inspect Shared Drive members (or requires broader Drive scope / Organizer assignment).',
          };
        }
        const permJson = (await permResp.json()) as {
          nextPageToken?: string;
          permissions?: Array<{
            id?: string;
            type?: string;
            role?: string;
            emailAddress?: string;
            deleted?: boolean;
          }>;
        };
        const match = (permJson.permissions || []).find(
          (p) =>
            !p.deleted &&
            p.role === 'organizer' &&
            Boolean(p.emailAddress) &&
            (!targetEmail || p.emailAddress!.toLowerCase() === targetEmail)
        );
        if (match) {
          return { isOrganizer: true };
        }
        pageToken = permJson.nextPageToken || null;
        if (pageToken) {
          if (seenPages.has(pageToken)) break;
          seenPages.add(pageToken);
        }
      } while (pageToken);

      return {
        isOrganizer: false,
        reason: targetEmail
          ? `Account ${targetEmail} does not hold Organizer role on Shared Drive ${cleanDriveId}.`
          : `No active Organizer permission found for destination account on Shared Drive ${cleanDriveId}.`,
      };
    },

    async listInventoryPage({ sourceRootFolderId, folderId, cursor }) {
      const targetFolderId = String(folderId || sourceRootFolderId || '').trim();
      const discovered: DriveInventoryEntry[] = [];

      // On the very first page of the workspace root folder, record the root node itself if not yet inventoried
      if (targetFolderId === sourceRootFolderId && !cursor) {
        const rootMeta = await fetchNodeMeta('source', sourceRootFolderId);
        if (rootMeta && !rootMeta.trashed) {
          const rootOwnerEmail =
            rootMeta.owners?.find((o) => Boolean(o.emailAddress))?.emailAddress ?? null;
          discovered.push({
            sourceDriveId: rootMeta.id,
            sourceParentId: null,
            sourceName: rootMeta.name || 'Veylo CRM',
            itemKind: 'folder',
            mimeType: rootMeta.mimeType || DRIVE_FOLDER_MIME,
            sizeBytes: 0,
            ownedByMe: Boolean(rootMeta.ownedByMe),
            canCopy: true,
            driveOwnerEmail: rootOwnerEmail,
            ownershipTransferEligible: false,
          });
        }
      }

      const qp = new URLSearchParams({
        q: `'${targetFolderId.replace(/\\/g, '\\\\').replace(/'/g, "\\'")}' in parents and trashed = false`,
        supportsAllDrives: 'true',
        includeItemsFromAllDrives: 'true',
        pageSize: '100',
        fields:
          'nextPageToken,files(id,name,mimeType,size,parents,md5Checksum,sha256Checksum,ownedByMe,driveId,owners(emailAddress,me),capabilities(canCopy,canShare,canEdit),shortcutDetails(targetId,targetMimeType))',
      });
      if (cursor) qp.set('pageToken', cursor);

      const listResp = await driveFetch(
        'source',
        `https://www.googleapis.com/drive/v3/files?${qp.toString()}`,
        { method: 'GET' },
        { allowStatuses: [403, 404] }
      );
      if (listResp.status === 403 || listResp.status === 404) {
        discovered.push({
          sourceDriveId: targetFolderId,
          sourceParentId: null,
          sourceName: targetFolderId,
          itemKind: 'folder',
          mimeType: DRIVE_FOLDER_MIME,
          sizeBytes: 0,
          canCopy: false,
          skipReason:
            listResp.status === 403
              ? 'SOURCE_FOLDER_PERMISSION_DENIED'
              : 'SOURCE_FOLDER_NOT_FOUND',
        });
        return { items: discovered, nextCursor: null };
      }

      const data = (await listResp.json()) as {
        nextPageToken?: string;
        files?: DriveFileApiRecord[];
      };

      const sourceDomain = extractEmailDomain(options.sourceGoogleAccount);
      const destDomain = extractEmailDomain(options.destinationGoogleAccount);

      for (const node of data.files || []) {
        if (!node || !node.id || node.trashed) continue;
        const mime = node.mimeType || 'application/octet-stream';
        const isShortcut = mime === 'application/vnd.google-apps.shortcut';
        const isFolder = mime === DRIVE_FOLDER_MIME;
        const ownerEmail =
          node.owners?.find((o) => o.emailAddress)?.emailAddress ?? null;
        const ownedByMe = Boolean(node.ownedByMe);
        const canCopy = node.capabilities?.canCopy !== false;
        const parentId =
          Array.isArray(node.parents) && node.parents.includes(targetFolderId)
            ? targetFolderId
            : node.parents?.[0] ?? targetFolderId;

        let skipReason: string | null = null;
        if (isShortcut) {
          skipReason = 'SHORTCUT_NOT_COPIED_TARGET_PRESERVED';
        } else if (!isFolder && !canCopy) {
          skipReason = 'DRIVE_CAPABILITY_CAN_COPY_FALSE';
        }

        // Determine ownership-transfer vs streaming-copy semantics by Drive type & domain rules
        let ownershipTransferEligible = false;
        if (!isFolder && !isShortcut && !skipReason && ownedByMe) {
          if (options.driveType === 'shared_drive') {
            ownershipTransferEligible = false;
          } else if (options.driveType === 'my_drive_workspace') {
            // Google Workspace My Drive only supports direct ownership transfer within the same organization domain
            ownershipTransferEligible =
              Boolean(sourceDomain && destDomain) &&
              sourceDomain === destDomain &&
              !isConsumerGoogleDomain(sourceDomain);
          } else if (options.driveType === 'my_drive_personal') {
            // Consumer Gmail accounts require explicit pendingOwner consent or fall back to copy_stream
            ownershipTransferEligible = true;
          }
        }

        discovered.push({
          sourceDriveId: node.id,
          sourceParentId: parentId,
          sourceName: node.name || node.id,
          itemKind: isFolder ? 'folder' : 'file',
          mimeType: mime,
          sizeBytes: Math.max(0, Number(node.size || 0) || 0),
          sourceSha256: node.sha256Checksum ?? null,
          md5Checksum: node.md5Checksum ?? null,
          isShortcut,
          shortcutTargetId: node.shortcutDetails?.targetId ?? null,
          ownedByMe,
          canCopy,
          driveOwnerEmail: ownerEmail,
          ownershipTransferEligible,
          skipReason,
        });
      }

      return {
        items: discovered,
        nextCursor: data.nextPageToken || null,
      };
    },

    async requestAndVerifyOwnershipTransfer({ item, destinationGoogleAccount, destinationParentId }) {
      const targetEmail = String(destinationGoogleAccount || '').trim().toLowerCase();
      if (!targetEmail) {
        return {
          requested: false,
          accepted: false,
          reason: 'Destination Google email address is required for ownership transfer.',
        };
      }
      if (item.itemKind === 'folder') {
        return {
          requested: false,
          accepted: false,
          reason: 'Folder hierarchies cannot rely on direct consumer ownership transfer; recreate on destination.',
        };
      }
      if (options.driveType === 'shared_drive') {
        return {
          requested: false,
          accepted: false,
          reason: 'Shared Drive files are organization-owned; individual file owner transfer is invalid.',
        };
      }

      const sourceDomain = extractEmailDomain(options.sourceGoogleAccount);
      const destDomain = extractEmailDomain(targetEmail);
      const sameWorkspaceDomain =
        options.driveType === 'my_drive_workspace' &&
        Boolean(sourceDomain && destDomain && sourceDomain === destDomain && !isConsumerGoogleDomain(sourceDomain));

      // Attempt ownership grant or consumer pendingOwner proposal using source credential
      const qp = new URLSearchParams({ supportsAllDrives: 'true' });
      const permBody: Record<string, unknown> = {
        type: 'user',
        emailAddress: targetEmail,
        role: sameWorkspaceDomain ? 'owner' : 'writer',
      };
      if (sameWorkspaceDomain) {
        qp.set('transferOwnership', 'true');
      } else {
        qp.set('transferOwnership', 'false');
        permBody.pendingOwner = true;
      }

      const createPermResp = await driveFetch(
        'source',
        `https://www.googleapis.com/drive/v3/files/${encodeURIComponent(item.sourceDriveId)}/permissions?${qp.toString()}`,
        {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(permBody),
        },
        { allowStatuses: [400, 403, 404] }
      );

      if (createPermResp.status === 400 || createPermResp.status === 403) {
        const msg = await createPermResp.text().catch(() => '');
        return {
          requested: true,
          accepted: false,
          reason: `Google Drive ownership transfer restricted (${createPermResp.status}): ${redactSecretsForLog(msg).slice(0, 140)}`,
        };
      }
      if (createPermResp.status === 404) {
        throw new GoogleDriveAdapterHttpError(404, 'Source file was not found during ownership transfer.');
      }

      // Strictly verify actual ownership from DESTINATION credential read-back — never assume requested === accepted!
      let destCheck: DriveFileApiRecord | null = null;
      try {
        destCheck = await fetchNodeMeta('destination', item.sourceDriveId);
      } catch (metaErr) {
        if (metaErr instanceof GoogleDriveAdapterHttpError && (metaErr.status === 403 || metaErr.status === 404)) {
          return {
            requested: true,
            accepted: false,
            reason: `Destination drive.file OAuth scope cannot read ${item.sourceDriveId} (${metaErr.status}); falling back to verified streaming copy.`,
          };
        }
        throw metaErr;
      }

      const isNowOwner = Boolean(
        destCheck &&
          !destCheck.trashed &&
          (destCheck.ownedByMe ||
            destCheck.owners?.some(
              (o) =>
                Boolean(o.emailAddress) && o.emailAddress!.toLowerCase() === targetEmail
            ))
      );

      if (!isNowOwner) {
        return {
          requested: true,
          accepted: false,
          reason: sameWorkspaceDomain
            ? 'Destination account did not confirm ownership yet.'
            : 'Consumer My Drive requires explicit pendingOwner acceptance; falling back to verified stream copy.',
        };
      }

      // Ensure the ownership-transferred file is moved into the exact destination folder
      // so Google Drive parent IDs match PostgreSQL canonical parent IDs before cutover.
      if (destinationParentId) {
        const currentParents = Array.isArray(destCheck?.parents) ? destCheck.parents.filter(Boolean) : [];
        if (!currentParents.includes(destinationParentId)) {
          const removeParents = currentParents.filter((p) => p !== destinationParentId).join(',');
          const moveQp = new URLSearchParams({
            supportsAllDrives: 'true',
            addParents: destinationParentId,
            fields: 'id,parents',
          });
          if (removeParents) {
            moveQp.set('removeParents', removeParents);
          }
          const moveResp = await driveFetch(
            'destination',
            `https://www.googleapis.com/drive/v3/files/${encodeURIComponent(item.sourceDriveId)}?${moveQp.toString()}`,
            {
              method: 'PATCH',
              headers: { 'Content-Type': 'application/json' },
              body: JSON.stringify({}),
            },
            { allowStatuses: [400, 403, 404] }
          );
          if (!moveResp.ok) {
            const moveErr = await moveResp.text().catch(() => '');
            return {
              requested: true,
              accepted: false,
              reason: `Ownership transferred file could not be moved into destination folder (${moveResp.status}: ${redactSecretsForLog(moveErr).slice(0, 120)}); falling back to verified stream copy.`,
            };
          }
          const movedMeta = (await moveResp.json().catch(() => ({}))) as DriveFileApiRecord;
          if (!Array.isArray(movedMeta.parents) || !movedMeta.parents.includes(destinationParentId)) {
            return {
              requested: true,
              accepted: false,
              reason: `Destination folder assignment mismatch after ownership transfer move for ${item.sourceDriveId}.`,
            };
          }
        }
      }

      return { requested: true, accepted: true };
    },

    async streamCopyItem({ item, destinationParentId }) {
      const targetName = (item.sourceName && item.sourceName.trim()) || item.sourceDriveId;

      // 1. Folders: check idempotently for an existing handover folder with matching migration/source tags
      // so crash/retry NEVER creates duplicate destination folders, then create mirror folder if absent.
      if (item.itemKind === 'folder') {
        const qParts = [
          `mimeType = '${DRIVE_FOLDER_MIME}'`,
          'trashed = false',
          `appProperties has { key='veyloHandoverMigrationId' and value='${options.migrationId.replace(/'/g, "\\'")}' }`,
          `appProperties has { key='veyloHandoverSourceId' and value='${item.sourceDriveId.replace(/'/g, "\\'")}' }`,
        ];
        if (destinationParentId) {
          qParts.push(`'${destinationParentId.replace(/\\/g, '\\\\').replace(/'/g, "\\'")}' in parents`);
        }
        const lookupQp = new URLSearchParams({
          q: qParts.join(' and '),
          supportsAllDrives: 'true',
          includeItemsFromAllDrives: 'true',
          pageSize: '10',
          fields: 'files(id,name,mimeType,parents,trashed,appProperties)',
        });
        const lookupResp = await driveFetch(
          'destination',
          `https://www.googleapis.com/drive/v3/files?${lookupQp.toString()}`,
          { method: 'GET' },
          { allowStatuses: [400, 403, 404] }
        );
        if (lookupResp.ok) {
          const lookupData = (await lookupResp.json().catch(() => ({}))) as {
            files?: Array<DriveFileApiRecord & { appProperties?: Record<string, string> }>;
          };
          const existingFolder = (lookupData.files || []).find(
            (f) =>
              !f.trashed &&
              f.mimeType === DRIVE_FOLDER_MIME &&
              f.appProperties?.veyloHandoverMigrationId === options.migrationId &&
              f.appProperties?.veyloHandoverSourceId === item.sourceDriveId &&
              (!destinationParentId || (Array.isArray(f.parents) && f.parents.includes(destinationParentId)))
          );
          if (existingFolder?.id) {
            return { destinationDriveId: existingFolder.id, destinationSha256: null };
          }
        }

        const body: Record<string, unknown> = {
          name: targetName,
          mimeType: DRIVE_FOLDER_MIME,
          appProperties: {
            veyloWorkspaceId: options.workspaceId,
            veyloHandoverSourceId: item.sourceDriveId,
            veyloHandoverMigrationId: options.migrationId,
          },
        };
        if (destinationParentId) {
          body.parents = [destinationParentId];
        }
        const resp = await driveFetch(
          'destination',
          `https://www.googleapis.com/drive/v3/files?supportsAllDrives=true&fields=${encodeURIComponent('id,name,mimeType,parents,appProperties')}`,
          {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(body),
          }
        );
        const created = (await resp.json()) as DriveFileApiRecord;
        if (!created?.id) {
          throw new GoogleDriveAdapterHttpError(502, 'Google Drive folder creation did not return a folder ID.');
        }
        return { destinationDriveId: created.id, destinationSha256: null };
      }

      // 2. Google-native files (Docs, Sheets, Slides, Drawings):
      // Under drive.file OAuth scope, destination may receive 403/404 on direct POST /files/{id}/copy
      // when it did not create/open the source file. Fall back safely to source export -> destination import upload!
      if (item.mimeType.startsWith('application/vnd.google-apps.')) {
        if (options.destinationGoogleAccount) {
          await driveFetch(
            'source',
            `https://www.googleapis.com/drive/v3/files/${encodeURIComponent(item.sourceDriveId)}/permissions?supportsAllDrives=true`,
            {
              method: 'POST',
              headers: { 'Content-Type': 'application/json' },
              body: JSON.stringify({
                type: 'user',
                role: 'reader',
                emailAddress: options.destinationGoogleAccount,
              }),
            },
            { allowStatuses: [400, 403] }
          );
        }

        const copyBody: Record<string, unknown> = {
          name: targetName,
          ...(destinationParentId ? { parents: [destinationParentId] } : {}),
          appProperties: {
            veyloWorkspaceId: options.workspaceId,
            veyloHandoverSourceId: item.sourceDriveId,
            veyloHandoverMigrationId: options.migrationId,
          },
        };
        const copyResp = await driveFetch(
          'destination',
          `https://www.googleapis.com/drive/v3/files/${encodeURIComponent(item.sourceDriveId)}/copy?supportsAllDrives=true&fields=${encodeURIComponent('id,name,mimeType,parents')}`,
          {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(copyBody),
          },
          { allowStatuses: [403, 404] }
        );
        if (copyResp.ok) {
          const copied = (await copyResp.json()) as DriveFileApiRecord;
          if (!copied?.id) {
            throw new GoogleDriveAdapterHttpError(502, 'Google Drive native copy did not return a file ID.');
          }
          return { destinationDriveId: copied.id, destinationSha256: null };
        }

        const exportMapping = GOOGLE_NATIVE_EXPORT_FALLBACK[item.mimeType];
        if (!exportMapping) {
          throw new GoogleDriveAdapterHttpError(
            403,
            `Google-native item "${targetName}" (${item.mimeType}) cannot be copied cross-account with drive.file OAuth scope (${copyResp.status}). Manual user sharing/copy or broader Drive authorization is required.`
          );
        }

        const exportResp = await driveFetch(
          'source',
          `https://www.googleapis.com/drive/v3/files/${encodeURIComponent(item.sourceDriveId)}/export?mimeType=${encodeURIComponent(exportMapping.exportMimeType)}`,
          { method: 'GET' }
        );
        const exportedBuf = Buffer.from(await exportResp.arrayBuffer());

        const initConvertResp = await driveFetch(
          'destination',
          `https://www.googleapis.com/upload/drive/v3/files?uploadType=resumable&supportsAllDrives=true&fields=${encodeURIComponent('id,name,mimeType,parents')}`,
          {
            method: 'POST',
            headers: {
              'Content-Type': 'application/json; charset=UTF-8',
              'X-Upload-Content-Type': exportMapping.exportMimeType,
              'X-Upload-Content-Length': String(exportedBuf.length),
            },
            body: JSON.stringify({
              name: targetName,
              mimeType: item.mimeType,
              ...(destinationParentId ? { parents: [destinationParentId] } : {}),
              appProperties: {
                veyloWorkspaceId: options.workspaceId,
                veyloHandoverSourceId: item.sourceDriveId,
                veyloHandoverMigrationId: options.migrationId,
              },
            }),
          }
        );
        const convertSessionUri = initConvertResp.headers.get('Location');
        if (!convertSessionUri) {
          const directConverted = (await initConvertResp.json().catch(() => ({}))) as DriveFileApiRecord;
          if (directConverted.id) {
            return { destinationDriveId: directConverted.id, destinationSha256: null };
          }
          throw new GoogleDriveAdapterHttpError(
            502,
            `Google Drive native export/import initiation for ${exportMapping.label} did not return a Location URI.`
          );
        }
        const totalBytes = exportedBuf.length;
        const putConvertedResp = await driveFetch(
          'destination',
          convertSessionUri,
          {
            method: 'PUT',
            headers: {
              'Content-Type': exportMapping.exportMimeType,
              'Content-Length': String(totalBytes),
              'Content-Range': totalBytes > 0 ? `bytes 0-${totalBytes - 1}/${totalBytes}` : 'bytes */0',
            },
            body: new Uint8Array(exportedBuf),
          },
          { includeAuth: false }
        );
        const convertedMeta = (await putConvertedResp.json().catch(() => ({}))) as DriveFileApiRecord;
        if (!convertedMeta.id) {
          throw new GoogleDriveAdapterHttpError(
            502,
            `Google Drive native export/import for ${exportMapping.label} finished without a destination file ID.`
          );
        }
        return { destinationDriveId: convertedMeta.id, destinationSha256: null };
      }

      // 3. Binary / Parquet / Attachment files: chunked resumable streaming upload with checkpoint recovery
      let sessionUri = item.resumableSessionUri || null;
      let resumeOffset = 0;

      if (sessionUri) {
        const probeResp = await fetchImpl(sessionUri, {
          method: 'PUT',
          headers: {
            'Content-Range': `bytes */${item.sizeBytes > 0 ? item.sizeBytes : '*'}`,
            'Content-Length': '0',
          },
        });
        if (probeResp.status === 200 || probeResp.status === 201) {
          const doneMeta = (await probeResp.json().catch(() => ({}))) as DriveFileApiRecord;
          if (doneMeta.id) {
            return {
              destinationDriveId: doneMeta.id,
              destinationSha256: doneMeta.sha256Checksum ?? item.destinationSha256 ?? null,
            };
          }
        } else if (probeResp.status === 308) {
          const endByte = parseUploadedRangeEnd(probeResp.headers.get('Range'));
          resumeOffset = endByte !== null ? endByte + 1 : 0;
        } else {
          // 404 / 410 expired or invalid session -> create a new resumable upload URI
          sessionUri = null;
          resumeOffset = 0;
        }
      }

      if (!sessionUri) {
        const initBody: Record<string, unknown> = {
          name: targetName,
          mimeType: item.mimeType || 'application/octet-stream',
          ...(destinationParentId ? { parents: [destinationParentId] } : {}),
          appProperties: {
            veyloWorkspaceId: options.workspaceId,
            veyloHandoverSourceId: item.sourceDriveId,
            veyloHandoverMigrationId: options.migrationId,
          },
        };
        const initResp = await driveFetch(
          'destination',
          `https://www.googleapis.com/upload/drive/v3/files?uploadType=resumable&supportsAllDrives=true&fields=${encodeURIComponent('id,name,mimeType,size,parents,md5Checksum,sha256Checksum')}`,
          {
            method: 'POST',
            headers: {
              'Content-Type': 'application/json; charset=UTF-8',
              'X-Upload-Content-Type': item.mimeType || 'application/octet-stream',
              ...(item.sizeBytes > 0 ? { 'X-Upload-Content-Length': String(item.sizeBytes) } : {}),
            },
            body: JSON.stringify(initBody),
          }
        );
        sessionUri = initResp.headers.get('Location');
        if (!sessionUri) {
          const directJson = (await initResp.json().catch(() => ({}))) as DriveFileApiRecord;
          if (directJson.id) {
            return {
              destinationDriveId: directJson.id,
              destinationSha256: directJson.sha256Checksum ?? null,
            };
          }
          throw new GoogleDriveAdapterHttpError(502, 'Google Drive resumable initiation did not return a Location URI.');
        }
        await options.onResumableSessionUpdated?.({
          migrationId: options.migrationId,
          sourceDriveId: item.sourceDriveId,
          resumableSessionUri: sessionUri,
          bytesTransferred: resumeOffset,
        });
      }

      const srcHeaders: Record<string, string> = {};
      if (resumeOffset > 0) {
        srcHeaders.Range = `bytes=${resumeOffset}-`;
      }
      const srcResp = await driveFetch(
        'source',
        `https://www.googleapis.com/drive/v3/files/${encodeURIComponent(item.sourceDriveId)}?alt=media&supportsAllDrives=true`,
        { method: 'GET', headers: srcHeaders }
      );

      // Zero-byte files finalize immediately with Content-Range: bytes */0
      if (item.sizeBytes === 0 && !srcResp.body) {
        const emptyPut = await driveFetch(
          'destination',
          sessionUri,
          {
            method: 'PUT',
            headers: { 'Content-Range': 'bytes */0', 'Content-Length': '0' },
          },
          { includeAuth: false }
        );
        const done = (await emptyPut.json()) as DriveFileApiRecord;
        return {
          destinationDriveId: done.id,
          destinationSha256: done.sha256Checksum ?? crypto.createHash('sha256').digest('hex'),
        };
      }

      const shaHasher = resumeOffset === 0 ? crypto.createHash('sha256') : null;
      const declaredTotalSize =
        item.sizeBytes > 0
          ? item.sizeBytes
          : Number(srcResp.headers.get('Content-Length') || 0) + resumeOffset;

      let sentOffset = resumeOffset;
      let finalMeta: DriveFileApiRecord | null = null;
      let pendingBuf: Buffer = Buffer.alloc(0);

      const uploadChunk = async (
        chunk: Buffer,
        start: number,
        isFinalUnknownTotal: boolean
      ): Promise<DriveFileApiRecord | null> => {
        const end = start + chunk.length - 1;
        const totalStr =
          declaredTotalSize > 0
            ? String(declaredTotalSize)
            : isFinalUnknownTotal
              ? String(start + chunk.length)
              : '*';
        const contentRange =
          chunk.length === 0 ? `bytes */${totalStr}` : `bytes ${start}-${end}/${totalStr}`;

        const putResp = await driveFetch(
          'destination',
          sessionUri!,
          {
            method: 'PUT',
            headers: {
              'Content-Type': item.mimeType || 'application/octet-stream',
              'Content-Length': String(chunk.length),
              'Content-Range': contentRange,
            },
            body: new Uint8Array(chunk),
          },
          { includeAuth: false, allowStatuses: [308] }
        );

        if (putResp.status === 308) {
          const ackEnd = parseUploadedRangeEnd(putResp.headers.get('Range'));
          const nextOffset = ackEnd !== null ? ackEnd + 1 : end + 1;
          await options.onResumableSessionUpdated?.({
            migrationId: options.migrationId,
            sourceDriveId: item.sourceDriveId,
            resumableSessionUri: sessionUri,
            bytesTransferred: nextOffset,
          });
          return null;
        }
        const meta = (await putResp.json().catch(() => ({}))) as DriveFileApiRecord;
        return meta;
      };

      if (srcResp.body) {
        const reader = srcResp.body.getReader();
        while (true) {
          const { done, value } = await reader.read();
          if (value && value.byteLength > 0) {
            const part = Buffer.from(value.buffer, value.byteOffset, value.byteLength);
            shaHasher?.update(part);
            pendingBuf = pendingBuf.length === 0 ? part : Buffer.concat([pendingBuf, part]);
          }
          while (pendingBuf.length >= chunkSizeBytes) {
            const slice = pendingBuf.subarray(0, chunkSizeBytes);
            pendingBuf = pendingBuf.subarray(chunkSizeBytes);
            const maybeDone = await uploadChunk(slice, sentOffset, false);
            sentOffset += slice.length;
            if (maybeDone?.id) finalMeta = maybeDone;
          }
          if (done) {
            if (pendingBuf.length > 0 || sentOffset === 0) {
              const maybeDone = await uploadChunk(pendingBuf, sentOffset, true);
              sentOffset += pendingBuf.length;
              pendingBuf = Buffer.alloc(0);
              if (maybeDone?.id) finalMeta = maybeDone;
            }
            break;
          }
        }
      } else {
        const fullBuf = Buffer.from(await srcResp.arrayBuffer());
        shaHasher?.update(fullBuf);
        finalMeta = await uploadChunk(fullBuf, sentOffset, true);
        sentOffset += fullBuf.length;
      }

      if (!finalMeta?.id) {
        throw new GoogleDriveAdapterHttpError(502, 'Resumable upload finished without destination file ID.');
      }

      const computedSha = shaHasher ? shaHasher.digest('hex') : null;
      await options.onResumableSessionUpdated?.({
        migrationId: options.migrationId,
        sourceDriveId: item.sourceDriveId,
        resumableSessionUri: null,
        bytesTransferred: sentOffset,
        sourceSha256: item.sourceSha256 ?? computedSha,
      });

      return {
        destinationDriveId: finalMeta.id,
        destinationSha256: finalMeta.sha256Checksum ?? computedSha,
        sourceSha256: item.sourceSha256 ?? computedSha,
      };
    },

    async verifyItemIntegrity({ item }) {
      const destId = item.destinationDriveId;
      if (!destId) {
        return { ok: false, reason: 'Missing destination Drive ID.' };
      }

      const destMeta = await fetchNodeMeta('destination', destId);
      if (!destMeta || destMeta.trashed) {
        return { ok: false, reason: `Destination Drive item ${destId} is missing or trashed.` };
      }

      if (item.sourceParentId !== null && item.sourceDriveId !== options.migrationId && !item.destinationParentId) {
        return {
          ok: false,
          reason: `Destination parent ID is missing for child item ${destId} (source parent: ${item.sourceParentId}).`,
        };
      }

      if (item.destinationParentId) {
        if (!Array.isArray(destMeta.parents) || !destMeta.parents.includes(item.destinationParentId)) {
          return {
            ok: false,
            reason: `Destination parent mismatch for ${destId}: expected ${item.destinationParentId}, got ${Array.isArray(destMeta.parents) ? destMeta.parents.join(',') || 'none' : 'missing'}.`,
          };
        }
      }

      if (item.itemKind === 'folder') {
        if (destMeta.mimeType !== DRIVE_FOLDER_MIME) {
          return { ok: false, reason: `Destination folder ${destId} has unexpected MIME ${destMeta.mimeType}.` };
        }
        return { ok: true };
      }

      if (item.mimeType.startsWith('application/vnd.google-apps.')) {
        if (destMeta.mimeType !== item.mimeType) {
          return {
            ok: false,
            reason: `Google-native MIME mismatch for ${destId}: expected ${item.mimeType}, got ${destMeta.mimeType}.`,
          };
        }
        return { ok: true };
      }

      const destSize = destMeta.size !== undefined ? Number(destMeta.size) : null;
      if (destSize !== null && item.sizeBytes > 0 && destSize !== item.sizeBytes) {
        return {
          ok: false,
          reason: `Size mismatch on ${destId}: source=${item.sizeBytes} bytes, destination=${destSize} bytes.`,
        };
      }

      if (
        item.sourceSha256 &&
        destMeta.sha256Checksum &&
        item.sourceSha256.toLowerCase() !== destMeta.sha256Checksum.toLowerCase()
      ) {
        return {
          ok: false,
          reason: `SHA-256 mismatch on ${destId}: expected ${item.sourceSha256}, got ${destMeta.sha256Checksum}.`,
        };
      }

      if (
        item.md5Checksum &&
        destMeta.md5Checksum &&
        item.md5Checksum.toLowerCase() !== destMeta.md5Checksum.toLowerCase()
      ) {
        return {
          ok: false,
          reason: `MD5 checksum mismatch on ${destId}: expected ${item.md5Checksum}, got ${destMeta.md5Checksum}.`,
        };
      }

      const isParquet =
        item.sourceName.toLowerCase().endsWith('.parquet') ||
        item.mimeType === 'application/vnd.apache.parquet';

      // Stream destination content when SHA-256 needs independent verification or when verifying Parquet/ZSTD
      const needsStreamRead =
        isParquet ||
        (Boolean(item.sourceSha256) && !destMeta.sha256Checksum);

      if (needsStreamRead) {
        if (isParquet && item.sizeBytes > PARQUET_VERIFY_MAX_BYTES) {
          return {
            ok: false,
            reason: `Parquet snapshot ${destId} exceeds max verification buffer (${PARQUET_VERIFY_MAX_BYTES} bytes).`,
          };
        }
        const dlResp = await driveFetch(
          'destination',
          `https://www.googleapis.com/drive/v3/files/${encodeURIComponent(destId)}?alt=media&supportsAllDrives=true`,
          { method: 'GET' }
        );
        const destHash = crypto.createHash('sha256');
        const parquetChunks: Buffer[] = [];
        let streamedBytes = 0;

        if (dlResp.body) {
          const reader = dlResp.body.getReader();
          while (true) {
            const { done, value } = await reader.read();
            if (value && value.byteLength > 0) {
              const buf = Buffer.from(value.buffer, value.byteOffset, value.byteLength);
              destHash.update(buf);
              streamedBytes += buf.length;
              if (isParquet) {
                if (streamedBytes > PARQUET_VERIFY_MAX_BYTES) {
                  return {
                    ok: false,
                    reason: `Parquet stream exceeded ${PARQUET_VERIFY_MAX_BYTES} bytes limit.`,
                  };
                }
                parquetChunks.push(buf);
              }
            }
            if (done) break;
          }
        } else {
          const buf = Buffer.from(await dlResp.arrayBuffer());
          destHash.update(buf);
          streamedBytes = buf.length;
          if (isParquet) parquetChunks.push(buf);
        }

        const actualSha256 = destHash.digest('hex');
        if (item.sourceSha256 && actualSha256 !== item.sourceSha256.toLowerCase()) {
          return {
            ok: false,
            reason: `Streamed destination SHA-256 mismatch on ${destId}: expected ${item.sourceSha256}, got ${actualSha256}.`,
          };
        }

        if (isParquet) {
          const parquetBuf = Buffer.concat(parquetChunks);
          try {
            readParquetTable(parquetBuf);
          } catch (parquetErr) {
            return {
              ok: false,
              reason: `Parquet/ZSTD verification failed on ${destId}: ${
                parquetErr instanceof Error ? parquetErr.message : String(parquetErr)
              }`,
            };
          }
        }
      }

      return { ok: true };
    },
  };
}
